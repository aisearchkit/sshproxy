//! Proxy-side "failed to connect to the destination" logging, shared by the HTTP and
//! SOCKS5 front ends.
//!
//! These are failures *of a destination, or of the path behind the SSH server* -- they
//! have no influence on SSH reconnection -- so they log at `warn`; `error` is kept for
//! problems of the proxy or the SSH session itself.
//!
//! The policy is built around one destination failing for a long time, which is by far
//! the common case (one internal host the SSH server can't route to, retried by a
//! browser every few seconds for hours):
//!
//! - Failures are tracked **per destination**. The first couple of lines for a
//!   destination appear immediately; after that the gap between lines doubles
//!   (`interval`, 2x, 4x, 8x, 16x, then stays there), so a two-hour outage is a dozen
//!   lines instead of one per minute. Each line carries the running failure count.
//! - A success clears only *that* destination's streak and, if it had been failing for
//!   a while, logs one "reachable again" line for it. (A global "everything works
//!   again" line was misleading: one good host would announce recovery while another
//!   was still failing.)
//! - A small global line budget per `interval` bounds the output when many different
//!   destinations fail at once; the overflow is counted and reported on the next line.

use std::collections::HashMap;
use std::io;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::connector::ConnectError;
use crate::inet_addr::InetAddr;
use crate::log_throttle::{ALWAYS_LOG_FIRST_N, human_duration};

const TARGET: &str = "sshproxy::proxy";

/// At most this many lines (failures and recoveries) per `interval`, across all
/// destinations.
const MAX_LINES_PER_WINDOW: u32 = 5;
/// Only announce "reachable again" for a destination that failed at least this often,
/// so a lone blip followed by a success doesn't produce a pair of lines for nothing.
const RECOVERY_MIN_FAILURES: u32 = 3;
/// The gap between repeat lines for one destination stops doubling after this many
/// doublings (16x the base interval).
const MAX_BACKOFF_DOUBLINGS: u32 = 4;
/// Upper bound on remembered destinations; stale entries are pruned first.
const MAX_TRACKED_DESTINATIONS: usize = 256;

struct DestinationStreak {
  failures: u32,
  first_at: Instant,
  last_failure_at: Instant,
  lines_logged: u32,
  last_logged_at: Option<Instant>,
}

#[derive(Default)]
struct State {
  per_destination: HashMap<InetAddr, DestinationStreak>,
  window_started_at: Option<Instant>,
  lines_in_window: u32,
  /// Lines that were due but didn't fit the global budget, since the last line printed.
  over_budget: u32,
}

#[derive(Debug, PartialEq, Eq)]
struct FailureLine {
  /// How many times this destination has failed in its current streak.
  failures: u32,
  /// How long that streak has been going.
  over: Duration,
  /// Lines suppressed by the global budget since the previous line.
  over_budget: u32,
}

#[derive(Debug, PartialEq, Eq)]
struct Recovery {
  failures: u32,
  over: Duration,
}

/// Gap required between two lines for a destination that has already had
/// `lines_logged` lines: none for the first few, then `interval`, doubling up to a cap.
fn repeat_gap(interval: Duration, lines_logged: u32) -> Duration {
  match lines_logged.checked_sub(ALWAYS_LOG_FIRST_N) {
    None => Duration::ZERO,
    Some(n) => interval.saturating_mul(1 << n.min(MAX_BACKOFF_DOUBLINGS)),
  }
}

/// How long a destination can go without failing before its streak is forgotten.
fn forget_after(interval: Duration) -> Duration {
  interval.saturating_mul(20).max(Duration::from_secs(600))
}

impl State {
  fn on_failure(&mut self, dst: &InetAddr, now: Instant, interval: Duration) -> Option<FailureLine> {
    if self.per_destination.len() >= MAX_TRACKED_DESTINATIONS && !self.per_destination.contains_key(dst) {
      self.prune(now, interval);
    }
    // A destination that hasn't failed for a long while is a new problem, not the
    // continuation of the old streak.
    if let Some(s) = self.per_destination.get(dst)
      && now.duration_since(s.last_failure_at) >= forget_after(interval)
    {
      self.per_destination.remove(dst);
    }
    let streak = self
      .per_destination
      .entry(dst.clone())
      .or_insert_with(|| DestinationStreak {
        failures: 0,
        first_at: now,
        last_failure_at: now,
        lines_logged: 0,
        last_logged_at: None,
      });
    streak.failures = streak.failures.saturating_add(1);
    streak.last_failure_at = now;

    let due = interval.is_zero()
      || streak
        .last_logged_at
        .is_none_or(|t| now.duration_since(t) >= repeat_gap(interval, streak.lines_logged));
    if !due {
      return None;
    }
    let (failures, over) = (streak.failures, now.duration_since(streak.first_at));
    if !self.take_budget(now, interval) {
      self.over_budget = self.over_budget.saturating_add(1);
      return None;
    }
    let streak = self.per_destination.get_mut(dst).expect("just inserted");
    streak.lines_logged = streak.lines_logged.saturating_add(1);
    streak.last_logged_at = Some(now);
    Some(FailureLine {
      failures,
      over,
      over_budget: std::mem::take(&mut self.over_budget),
    })
  }

  fn on_success(&mut self, dst: &InetAddr, now: Instant, interval: Duration) -> Option<Recovery> {
    let streak = self.per_destination.remove(dst)?;
    // Only worth a line if the failure was itself visible, and sustained.
    if streak.lines_logged == 0 || streak.failures < RECOVERY_MIN_FAILURES {
      return None;
    }
    if !self.take_budget(now, interval) {
      return None;
    }
    Some(Recovery {
      failures: streak.failures,
      over: now.duration_since(streak.first_at),
    })
  }

  /// Claims one line from the global per-window budget.
  fn take_budget(&mut self, now: Instant, interval: Duration) -> bool {
    if interval.is_zero() {
      return true;
    }
    if self.window_started_at.is_none_or(|t| now.duration_since(t) >= interval) {
      self.window_started_at = Some(now);
      self.lines_in_window = 0;
    }
    if self.lines_in_window >= MAX_LINES_PER_WINDOW {
      return false;
    }
    self.lines_in_window += 1;
    true
  }

  fn prune(&mut self, now: Instant, interval: Duration) {
    let keep_for = forget_after(interval);
    self
      .per_destination
      .retain(|_, s| now.duration_since(s.last_failure_at) < keep_for);
    if self.per_destination.len() >= MAX_TRACKED_DESTINATIONS {
      // Everything is recent (a scan, or a very busy outage): start over rather than
      // grow without bound. Worst case a few lines are repeated.
      self.per_destination.clear();
    }
  }
}

pub struct ConnectReporter {
  interval: Duration,
  state: Mutex<State>,
  /// Same per-destination policy, for connections that were established but then
  /// closed without a single byte coming back (kept apart so the two kinds of problem
  /// don't reset or crowd out each other).
  empty_closes: Mutex<State>,
  /// Errors after a tunnel was established (kept separate from open failures).
  tunnel_errors: Mutex<State>,
}

fn append_repeat_details(
  msg: &mut String,
  failures: u32,
  over: Duration,
  over_budget: u32,
  label: &str,
  qualifier: &str,
  overflow_label: &str,
) {
  if failures > 1 {
    msg.push_str(&format!(" [{label} #{failures}"));
    if over >= Duration::from_secs(1) {
      msg.push_str(&format!(", {qualifier} {}", human_duration(over)));
    }
    msg.push(']');
  }
  if over_budget > 0 {
    msg.push_str(&format!(" [+{over_budget} {overflow_label}: log rate limit]"));
  }
}

impl ConnectReporter {
  /// `interval` is `ssh.log_repeat_interval`; zero logs every failure.
  pub fn new(interval: Duration) -> ConnectReporter {
    ConnectReporter {
      interval,
      state: Mutex::new(State::default()),
      empty_closes: Mutex::new(State::default()),
      tunnel_errors: Mutex::new(State::default()),
    }
  }

  /// A connection to `dst` was established through the tunnel.
  pub fn success(&self, dst: &InetAddr) {
    let recovery = self
      .state
      .lock()
      .unwrap()
      .on_success(dst, Instant::now(), self.interval);
    if let Some(Recovery { failures, over }) = recovery {
      log::info!(
        target: TARGET,
        "{dst}: reachable again after {failures} failed attempts over {}",
        human_duration(over)
      );
    }
  }

  /// Opening a connection to `dst` failed. `proto` is `"socks5"` or `"http"`.
  pub fn failure(&self, proto: &str, conn_nr: u64, trace_id: u64, dst: &InetAddr, err: &ConnectError) {
    let line = self
      .state
      .lock()
      .unwrap()
      .on_failure(dst, Instant::now(), self.interval);
    match line {
      Some(FailureLine {
        failures,
        over,
        over_budget,
      }) => {
        let mut msg = format!("trace={trace_id} #{conn_nr} {proto} {dst}: {err}");
        append_repeat_details(
          &mut msg,
          failures,
          over,
          over_budget,
          "failure",
          "failing for",
          "more failures not shown",
        );
        log::warn!(target: TARGET, "{msg}");
      }
      None => log::debug!(target: TARGET, "trace={trace_id} #{conn_nr} {proto} {dst}: {err}"),
    }
  }
}

impl ConnectReporter {
  /// A tunnelled connection ended having carried data in one direction only: the
  /// client sent `sent` bytes and the destination sent nothing back before the
  /// connection closed. For HTTPS this is exactly what a client reports as "TLS
  /// unexpected EOF": the connection was established, then dropped during (or right
  /// after) the handshake, by the destination or something in front of it.
  pub fn closed_without_reply(
    &self,
    proto: &str,
    conn_nr: u64,
    trace_id: u64,
    dst: &InetAddr,
    sent: u64,
    after: Duration,
  ) {
    let line = self
      .empty_closes
      .lock()
      .unwrap()
      .on_failure(dst, Instant::now(), self.interval);
    let base = format!(
      "trace={trace_id} #{conn_nr} {proto} {dst}: closed after {} with no reply (client sent {sent} bytes)",
      human_duration(after)
    );
    match line {
      Some(FailureLine {
        failures,
        over,
        over_budget,
      }) => {
        let mut msg = base;
        if failures == 1 {
          msg.push_str(
            ": the destination, or something between it and the SSH server, dropped it before answering \
             (an HTTPS client reports this as a TLS \"unexpected EOF\")",
          );
          if over_budget > 0 {
            msg.push_str(&format!(" [+{over_budget} more not shown: log rate limit]"));
          }
        } else {
          append_repeat_details(
            &mut msg,
            failures,
            over,
            over_budget,
            "occurrence",
            "over",
            "more not shown",
          );
        }
        log::warn!(target: TARGET, "{msg}");
      }
      None => log::debug!(target: TARGET, "{base}"),
    }
  }

  /// A clean half-close ended one direction before the other. If the upstream
  /// closed its write side first, preserve byte counts and make short replies visible:
  /// this is a useful clue when an HTTPS client reports an unexpected TLS EOF.
  pub fn tunnel_completed(
    &self,
    proto: &str,
    conn_nr: u64,
    trace_id: u64,
    dst: &InetAddr,
    stats: crate::tunnel::Stats,
    after: Duration,
  ) {
    if stats.upstream_to_client > 0 {
      self.got_any_reply(dst);
    }
    if stats.first_eof == crate::tunnel::Direction::UpstreamToClient && stats.client_to_upstream > 0 {
      if stats.upstream_to_client == 0 {
        self.closed_without_reply(proto, conn_nr, trace_id, dst, stats.client_to_upstream, after);
        return;
      }
      let line = self
        .tunnel_errors
        .lock()
        .unwrap()
        .on_failure(dst, Instant::now(), self.interval);
      let msg = format!(
        "trace={trace_id} #{conn_nr} {proto} {dst}: upstream half-closed first after {}; client->upstream {} bytes, upstream->client {} bytes. A short upstream response can cause TLS clients to report UNEXPECTED_EOF; CONNECT traffic is encrypted, so sshproxy cannot inspect the TLS alert or identify which network hop closed it",
        human_duration(after),
        stats.client_to_upstream,
        stats.upstream_to_client
      );
      if let Some(FailureLine {
        failures,
        over,
        over_budget,
      }) = line
      {
        let mut msg = msg;
        append_repeat_details(
          &mut msg,
          failures,
          over,
          over_budget,
          "occurrence",
          "over",
          "more not shown",
        );
        if stats.upstream_to_client < 4096 && after < Duration::from_secs(5) {
          log::warn!(target: TARGET, "{msg}");
        } else {
          log::info!(target: TARGET, "{msg}");
        }
      } else {
        log::debug!(target: TARGET, "{msg} (repeated early upstream close suppressed)");
      }
    } else {
      if stats.upstream_to_client > 0 {
        self.got_reply(dst);
      }
      if stats.first_eof == crate::tunnel::Direction::UpstreamToClient {
        log::info!(
          target: TARGET,
          "trace={trace_id} #{conn_nr} {proto} {dst}: tunnel completed; upstream half-closed first after {}; client->upstream {} bytes, upstream->client {} bytes",
          human_duration(after), stats.client_to_upstream, stats.upstream_to_client
        );
      } else {
        log::debug!(
          target: TARGET,
          "trace={trace_id} #{conn_nr} {proto} {dst}: tunnel finished after {}; client->upstream {} bytes, upstream->client {} bytes; half-close order: {} first",
          human_duration(after), stats.client_to_upstream, stats.upstream_to_client, stats.first_eof
        );
      }
    }
  }

  /// An established tunnel ended with an I/O error. Keep this distinct from a
  /// destination-open failure: it can be a peer reset, an SSH-session invalidation,
  /// or a local/client-side close, and each has a different operational meaning.
  pub fn tunnel_io_error(
    &self,
    proto: &str,
    conn_nr: u64,
    trace_id: u64,
    dst: &InetAddr,
    after: Duration,
    error: &crate::tunnel::CopyError,
  ) {
    let line = self
      .tunnel_errors
      .lock()
      .unwrap()
      .on_failure(dst, Instant::now(), self.interval);
    let ssh_lost = crate::connector::is_ssh_session_invalidated(&error.source);
    let cause = if ssh_lost {
      "the SSH session was invalidated while this tunnel was active"
    } else {
      match error.source.kind() {
        io::ErrorKind::UnexpectedEof => "the tunnel ended with an unexpected EOF",
        io::ErrorKind::ConnectionReset => "the TCP peer or an intermediate network device reset the connection",
        io::ErrorKind::ConnectionAborted => "the TCP connection was aborted",
        io::ErrorKind::BrokenPipe => "the peer closed the connection while data was being written",
        _ => "the tunnel encountered an I/O error",
      }
    };
    let mut msg = format!(
      "trace={trace_id} #{conn_nr} {proto} {dst}: {cause} after {}; client->upstream {} bytes, upstream->client {} bytes, first EOF observed from: {:?}; copy stage: {} {}; I/O: {error}",
      human_duration(after),
      error.client_to_upstream,
      error.upstream_to_client,
      error.first_eof,
      error
        .direction
        .map_or_else(|| "unknown".to_string(), |direction| direction.to_string()),
      error
        .operation
        .map_or_else(|| "unknown".to_string(), |operation| operation.to_string())
    );
    if let Some(FailureLine {
      failures,
      over,
      over_budget,
    }) = line
    {
      append_repeat_details(
        &mut msg,
        failures,
        over,
        over_budget,
        "occurrence",
        "over",
        "more not shown",
      );
      if ssh_lost {
        log::warn!(target: TARGET, "{msg}; the SSH reconnect loop will establish a replacement session");
      } else if error.source.kind() == io::ErrorKind::BrokenPipe {
        log::debug!(target: TARGET, "{msg}");
      } else {
        log::warn!(target: TARGET, "{msg}");
      }
    } else {
      log::debug!(target: TARGET, "{msg} (repeated tunnel I/O error suppressed)");
    }
  }

  /// A tunnelled connection to `dst` did receive data back: it is not (or no longer)
  /// dropping connections silently.
  fn got_any_reply(&self, dst: &InetAddr) {
    self.empty_closes.lock().unwrap().per_destination.remove(dst);
  }

  pub fn got_reply(&self, dst: &InetAddr) {
    self.got_any_reply(dst);
    self.tunnel_errors.lock().unwrap().per_destination.remove(dst);
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::inet_addr::HostAddr;

  const INTERVAL: Duration = Duration::from_secs(60);

  fn dst(name: &str) -> InetAddr {
    InetAddr {
      host: HostAddr::Name(name.to_owned()),
      port: 443,
    }
  }

  fn fail(state: &mut State, d: &InetAddr, now: Instant) -> Option<FailureLine> {
    state.on_failure(d, now, INTERVAL)
  }

  #[test]
  fn first_lines_are_immediate_then_the_gap_doubles_up_to_a_cap() {
    let mut state = State::default();
    let start = Instant::now();
    let a = dst("a.example");
    for n in 1..=ALWAYS_LOG_FIRST_N {
      assert_eq!(fail(&mut state, &a, start).expect("shown").failures, n);
    }
    // One failure every 10s for a long outage: lines appear after 1, 2, 4, 8, 16, 16
    // minutes -- not once a minute for the whole outage.
    let mut shown_at = vec![];
    for secs in (10..=3 * 3600).step_by(10) {
      if fail(&mut state, &a, start + Duration::from_secs(secs)).is_some() {
        shown_at.push(secs / 60);
      }
    }
    assert_eq!(&shown_at[..6], &[1, 3, 7, 15, 31, 47]);
    assert!(shown_at.len() < 15, "{shown_at:?}");
  }

  #[test]
  fn a_line_reports_the_running_count_and_duration() {
    let mut state = State::default();
    let start = Instant::now();
    let a = dst("a.example");
    for _ in 0..ALWAYS_LOG_FIRST_N {
      fail(&mut state, &a, start);
    }
    for i in 1..INTERVAL.as_secs() {
      assert_eq!(fail(&mut state, &a, start + Duration::from_secs(i)), None);
    }
    let line = fail(&mut state, &a, start + INTERVAL).expect("gap elapsed");
    assert_eq!(line.failures, ALWAYS_LOG_FIRST_N + INTERVAL.as_secs() as u32);
    assert_eq!(line.over, INTERVAL);
    // Failures suppressed by the per-destination gap are visible in the count, not
    // reported as "other" failures.
    assert_eq!(line.over_budget, 0);
  }

  #[test]
  fn a_success_for_one_destination_does_not_reset_another_destinations_streak() {
    let mut state = State::default();
    let now = Instant::now();
    let (bad, good) = (dst("bad.example"), dst("good.example"));
    for _ in 0..ALWAYS_LOG_FIRST_N {
      assert!(fail(&mut state, &bad, now).is_some());
    }
    state.on_success(&good, now, INTERVAL);
    assert_eq!(fail(&mut state, &bad, now), None);
  }

  #[test]
  fn recovery_is_reported_per_destination_and_only_for_a_sustained_failure() {
    let mut state = State::default();
    let now = Instant::now();
    let (bad, other) = (dst("bad.example"), dst("other.example"));
    for _ in 0..RECOVERY_MIN_FAILURES {
      fail(&mut state, &bad, now);
    }
    fail(&mut state, &other, now);
    // `other` only blipped once; `bad` is still failing, so nothing is announced for it.
    assert_eq!(state.on_success(&other, now, INTERVAL), None);
    let recovery = state
      .on_success(&bad, now + Duration::from_secs(90), INTERVAL)
      .expect("sustained failure recovered");
    assert_eq!(recovery.failures, RECOVERY_MIN_FAILURES);
    assert_eq!(recovery.over, Duration::from_secs(90));
    assert_eq!(state.on_success(&bad, now, INTERVAL), None, "only once");
  }

  #[test]
  fn success_while_another_destination_still_fails_does_not_announce_global_recovery() {
    // Regression: the old global streak printed "Connections are succeeding again"
    // while one destination kept failing.
    let mut state = State::default();
    let now = Instant::now();
    let (bad, good) = (dst("bad.example"), dst("good.example"));
    for _ in 0..10 {
      fail(&mut state, &bad, now);
    }
    assert_eq!(state.on_success(&good, now, INTERVAL), None);
  }

  #[test]
  fn global_budget_bounds_lines_and_the_overflow_is_reported_later() {
    let mut state = State::default();
    let now = Instant::now();
    let mut shown = 0;
    for i in 0..20 {
      if fail(&mut state, &dst(&format!("host{i}.example")), now).is_some() {
        shown += 1;
      }
    }
    assert_eq!(shown, MAX_LINES_PER_WINDOW);
    let line = fail(&mut state, &dst("another.example"), now + INTERVAL).expect("new window has budget");
    assert_eq!(line.over_budget, 20 - MAX_LINES_PER_WINDOW);
  }

  #[test]
  fn an_old_streak_is_forgotten_so_a_new_problem_is_reported_afresh() {
    let mut state = State::default();
    let start = Instant::now();
    let a = dst("a.example");
    for _ in 0..10 {
      fail(&mut state, &a, start);
    }
    let line = fail(&mut state, &a, start + forget_after(INTERVAL)).expect("fresh streak");
    assert_eq!(line.failures, 1);
  }

  #[test]
  fn zero_interval_logs_everything() {
    let mut state = State::default();
    let now = Instant::now();
    let a = dst("a.example");
    for _ in 0..50 {
      assert!(state.on_failure(&a, now, Duration::ZERO).is_some());
    }
  }

  #[test]
  fn tracked_destinations_stay_bounded() {
    let mut state = State::default();
    let now = Instant::now();
    for i in 0..(MAX_TRACKED_DESTINATIONS * 3) {
      fail(&mut state, &dst(&format!("host{i}.example")), now);
    }
    assert!(state.per_destination.len() <= MAX_TRACKED_DESTINATIONS);
  }
}
