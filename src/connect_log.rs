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

/// A small, fast upstream response after the client has begun sending is suspicious
/// for TLS CONNECT traffic. Keep this heuristic explicit and independently testable.
fn is_suspicious_short_upstream_response(stats: crate::tunnel::Stats, after: Duration) -> bool {
  stats.upstream_to_client < 4096 && after < Duration::from_secs(5)
}

fn tunnel_timeline_fields(timeline: crate::tunnel::Timeline) -> String {
  let elapsed = |value: Option<Duration>| value.map_or_else(|| "-".to_string(), human_duration);
  format!(
    "close_timeline={{client_eof_read:{} client_eof_forwarded:{} upstream_eof_read:{} upstream_eof_forwarded:{} io_error:{}}}",
    elapsed(timeline.client_eof_observed_after),
    elapsed(timeline.client_eof_forwarded_after),
    elapsed(timeline.upstream_eof_observed_after),
    elapsed(timeline.upstream_eof_forwarded_after),
    elapsed(timeline.io_error_observed_after),
  )
}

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

/// Independent per-destination failure history. Separate trackers intentionally
/// prevent one failure class from resetting or rate-limiting another.
struct FailureTracker(Mutex<State>);

impl FailureTracker {
  fn new() -> Self {
    Self(Mutex::new(State::default()))
  }

  fn failure(&self, dst: &InetAddr, now: Instant, interval: Duration) -> Option<FailureLine> {
    self.0.lock().unwrap().on_failure(dst, now, interval)
  }

  fn success(&self, dst: &InetAddr, now: Instant, interval: Duration) -> Option<Recovery> {
    self.0.lock().unwrap().on_success(dst, now, interval)
  }

  fn clear(&self, dst: &InetAddr) {
    self.0.lock().unwrap().per_destination.remove(dst);
  }
}

pub struct ConnectReporter {
  interval: Duration,
  state: FailureTracker,
  /// Kept separate so no-reply closes do not reset or rate-limit open failures.
  empty_closes: FailureTracker,
  /// Errors after a tunnel was established are tracked independently as well.
  tunnel_errors: FailureTracker,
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
      state: FailureTracker::new(),
      empty_closes: FailureTracker::new(),
      tunnel_errors: FailureTracker::new(),
    }
  }

  /// A connection to `dst` was established through the tunnel.
  pub fn success(&self, dst: &InetAddr) {
    let recovery = self.state.success(dst, Instant::now(), self.interval);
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
    let line = self.state.failure(dst, Instant::now(), self.interval);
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

#[derive(Clone, Copy, Debug)]
pub struct TunnelCompletion {
  pub stats: crate::tunnel::Stats,
  pub peer_eof_kind: Option<crate::async_close::PeerEofKind>,
}

#[derive(Debug)]
pub struct TunnelIoFailure {
  pub error: crate::tunnel::CopyError,
  pub peer_eof_kind: Option<crate::async_close::PeerEofKind>,
}

/// Describe where an I/O error was observed, rather than attributing every reset to
/// the destination. The copy direction is the direction of data, not the socket end
/// that necessarily initiated the close.
fn tunnel_io_cause(
  kind: io::ErrorKind,
  direction: Option<crate::tunnel::Direction>,
  operation: Option<crate::tunnel::IoOperation>,
) -> &'static str {
  use crate::tunnel::{Direction, IoOperation};

  match (kind, direction, operation) {
    (io::ErrorKind::ConnectionReset, Some(Direction::ClientToUpstream), Some(IoOperation::Read)) => {
      "the local client connection was reset while reading client data"
    }
    (io::ErrorKind::ConnectionReset, Some(Direction::ClientToUpstream), Some(IoOperation::Write)) => {
      "the SSH channel write was reset while forwarding client data"
    }
    (io::ErrorKind::ConnectionReset, Some(Direction::UpstreamToClient), Some(IoOperation::Read)) => {
      "the SSH channel read was reset while receiving upstream data"
    }
    (io::ErrorKind::ConnectionReset, Some(Direction::UpstreamToClient), Some(IoOperation::Write)) => {
      "the local client connection was reset while writing upstream data"
    }
    (io::ErrorKind::UnexpectedEof, _, _) => "the tunnel ended with an unexpected EOF",
    (io::ErrorKind::ConnectionAborted, _, _) => "the TCP connection was aborted",
    (io::ErrorKind::BrokenPipe, _, _) => "the peer closed the connection while data was being written",
    (io::ErrorKind::ConnectionReset, _, _) => "a connection reset was observed during tunnel I/O",
    _ => "the tunnel encountered an I/O error",
  }
}

fn tunnel_io_context(error: &crate::tunnel::CopyError) -> Option<&'static str> {
  use crate::tunnel::Direction;

  match (error.first_eof, error.direction) {
    (Some(Direction::UpstreamToClient), Some(Direction::ClientToUpstream)) => {
      Some("upstream had already finished sending; the subsequent client->upstream operation failed")
    }
    (Some(Direction::ClientToUpstream), Some(Direction::UpstreamToClient)) => {
      Some("client had already finished sending; the subsequent upstream->client operation failed")
    }
    _ => None,
  }
}

impl ConnectReporter {
  fn peer_eof_label(kind: Option<crate::async_close::PeerEofKind>) -> &'static str {
    match kind {
      Some(crate::async_close::PeerEofKind::SshChannelEof) => "SSH channel EOF",
      Some(crate::async_close::PeerEofKind::SshChannelClose) => "SSH channel close",
      None => "SSH close reason unavailable",
    }
  }

  fn first_eof_label(
    direction: crate::tunnel::Direction,
    peer_eof_kind: Option<crate::async_close::PeerEofKind>,
  ) -> &'static str {
    match direction {
      crate::tunnel::Direction::ClientToUpstream => "client finished sending (TCP half-close)",
      crate::tunnel::Direction::UpstreamToClient => match peer_eof_kind {
        Some(crate::async_close::PeerEofKind::SshChannelEof) => "upstream finished sending (SSH channel EOF)",
        Some(crate::async_close::PeerEofKind::SshChannelClose) => "upstream finished sending (SSH channel close)",
        None => "upstream finished sending (SSH close reason unavailable)",
      },
    }
  }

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
    completion: TunnelCompletion,
    after: Duration,
  ) {
    let line = self.empty_closes.failure(dst, Instant::now(), self.interval);
    let base = format!(
      "trace={trace_id} #{conn_nr} {proto} {dst}: closed after {} with no reply (client sent {} bytes; upstream closed its send side: {}); {}",
      human_duration(after),
      completion.stats.client_to_upstream,
      Self::peer_eof_label(completion.peer_eof_kind),
      tunnel_timeline_fields(completion.stats.timeline)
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
    completion: TunnelCompletion,
    after: Duration,
  ) {
    let stats = completion.stats;
    let peer_eof_kind = completion.peer_eof_kind;
    if stats.upstream_to_client > 0 {
      self.got_any_reply(dst);
    }
    if stats.first_eof == crate::tunnel::Direction::UpstreamToClient && stats.client_to_upstream > 0 {
      if stats.upstream_to_client == 0 {
        self.closed_without_reply(proto, conn_nr, trace_id, dst, completion, after);
        return;
      }
      let line = self.tunnel_errors.failure(dst, Instant::now(), self.interval);
      let eof_source = Self::peer_eof_label(peer_eof_kind);
      let msg = format!(
        "trace={trace_id} #{conn_nr} {proto} {dst}: upstream finished sending before the client ({eof_source}) after {}; client->upstream {} bytes, upstream->client {} bytes. A short upstream response can cause TLS clients to report UNEXPECTED_EOF; CONNECT traffic is encrypted, so sshproxy cannot inspect the TLS alert or identify which network hop closed it; {}",
        human_duration(after),
        stats.client_to_upstream,
        stats.upstream_to_client,
        tunnel_timeline_fields(stats.timeline)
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
        if is_suspicious_short_upstream_response(stats, after) {
          log::warn!(target: TARGET, "{msg}");
        } else {
          log::trace!(target: TARGET, "{msg}");
        }
      } else {
        log::debug!(target: TARGET, "{msg} (repeated early upstream close suppressed)");
      }
    } else {
      if stats.upstream_to_client > 0 {
        self.got_reply(dst);
      }
      if stats.first_eof == crate::tunnel::Direction::UpstreamToClient {
        log::trace!(
          target: TARGET,
          "trace={trace_id} #{conn_nr} {proto} {dst}: tunnel completed; upstream finished sending first ({}) after {}; client->upstream {} bytes, upstream->client {} bytes; {}",
          Self::peer_eof_label(peer_eof_kind),
          human_duration(after), stats.client_to_upstream, stats.upstream_to_client,
          tunnel_timeline_fields(stats.timeline)
        );
      } else {
        log::trace!(
          target: TARGET,
          "trace={trace_id} #{conn_nr} {proto} {dst}: tunnel completed after {}; client->upstream {} bytes, upstream->client {} bytes; {}; {}",
          human_duration(after),
          stats.client_to_upstream,
          stats.upstream_to_client,
          Self::first_eof_label(stats.first_eof, peer_eof_kind),
          tunnel_timeline_fields(stats.timeline)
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
    failure: &TunnelIoFailure,
  ) {
    let error = &failure.error;
    let line = self.tunnel_errors.failure(dst, Instant::now(), self.interval);
    let ssh_lost = crate::connector::is_ssh_session_invalidated(&error.source);
    let cause = if ssh_lost {
      "the SSH session was invalidated while this tunnel was active"
    } else {
      tunnel_io_cause(error.source.kind(), error.direction, error.operation)
    };
    let context = tunnel_io_context(error);
    let first_eof = error.first_eof.map_or("not observed", |direction| {
      Self::first_eof_label(direction, failure.peer_eof_kind)
    });
    let mut msg = format!(
      "trace={trace_id} #{conn_nr} {proto} {dst}: {cause} after {}; client->upstream {} bytes, upstream->client {} bytes, first side to finish sending: {first_eof}; copy stage: {} {}; I/O: {error}; {}",
      human_duration(after),
      error.client_to_upstream,
      error.upstream_to_client,
      error
        .direction
        .map_or_else(|| "unknown".to_string(), |direction| direction.to_string()),
      error
        .operation
        .map_or_else(|| "unknown".to_string(), |operation| operation.to_string()),
      tunnel_timeline_fields(error.timeline)
    );
    if let Some(context) = context {
      msg.push_str("; ");
      msg.push_str(context);
    }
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
    self.empty_closes.clear(dst);
  }

  pub fn got_reply(&self, dst: &InetAddr) {
    self.got_any_reply(dst);
    self.tunnel_errors.clear(dst);
  }
}

#[cfg(test)]
#[path = "tests/connect_log.rs"]
mod tests;
