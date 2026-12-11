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

#[test]
fn peer_eof_diagnostics_keep_ssh_eof_and_close_distinct() {
  assert_eq!(
    ConnectReporter::peer_eof_label(Some(crate::async_close::PeerEofKind::SshChannelEof)),
    "SSH channel EOF"
  );
  assert_eq!(
    ConnectReporter::peer_eof_label(Some(crate::async_close::PeerEofKind::SshChannelClose)),
    "SSH channel close"
  );
  assert_eq!(ConnectReporter::peer_eof_label(None), "SSH close reason unavailable");
}

#[test]
fn first_eof_diagnostics_identify_the_observed_read_side_and_ssh_message() {
  assert_eq!(
    ConnectReporter::first_eof_label(crate::tunnel::Direction::ClientToUpstream, None),
    "client finished sending (TCP half-close)"
  );
  assert_eq!(
    ConnectReporter::first_eof_label(
      crate::tunnel::Direction::UpstreamToClient,
      Some(crate::async_close::PeerEofKind::SshChannelEof),
    ),
    "upstream finished sending (SSH channel EOF)"
  );
  assert_eq!(
    ConnectReporter::first_eof_label(
      crate::tunnel::Direction::UpstreamToClient,
      Some(crate::async_close::PeerEofKind::SshChannelClose),
    ),
    "upstream finished sending (SSH channel close)"
  );
}

#[test]
fn short_upstream_response_warning_heuristic_has_explicit_boundaries() {
  let stats = crate::tunnel::Stats {
    client_to_upstream: 2744,
    upstream_to_client: 4095,
    first_eof: crate::tunnel::Direction::UpstreamToClient,
    timeline: crate::tunnel::Timeline::default(),
  };
  assert!(is_suspicious_short_upstream_response(
    stats,
    Duration::from_millis(4999)
  ));
  assert!(!is_suspicious_short_upstream_response(
    crate::tunnel::Stats {
      upstream_to_client: 4096,
      ..stats
    },
    Duration::from_millis(100),
  ));
  assert!(!is_suspicious_short_upstream_response(stats, Duration::from_secs(5)));
}

#[test]
fn tunnel_reset_diagnostics_identify_the_observed_io_endpoint_and_operation() {
  use crate::tunnel::{Direction, IoOperation};
  use std::io::ErrorKind;

  assert_eq!(
    tunnel_io_cause(
      ErrorKind::ConnectionReset,
      Some(Direction::ClientToUpstream),
      Some(IoOperation::Read)
    ),
    "the local client connection was reset while reading client data"
  );
  assert_eq!(
    tunnel_io_cause(
      ErrorKind::ConnectionReset,
      Some(Direction::ClientToUpstream),
      Some(IoOperation::Write)
    ),
    "the SSH channel write was reset while forwarding client data"
  );
  assert_eq!(
    tunnel_io_cause(
      ErrorKind::ConnectionReset,
      Some(Direction::UpstreamToClient),
      Some(IoOperation::Read)
    ),
    "the SSH channel read was reset while receiving upstream data"
  );
  assert_eq!(
    tunnel_io_cause(
      ErrorKind::ConnectionReset,
      Some(Direction::UpstreamToClient),
      Some(IoOperation::Write)
    ),
    "the local client connection was reset while writing upstream data"
  );
}

#[test]
fn tunnel_io_diagnostics_explain_an_error_after_upstream_eof() {
  let error = crate::tunnel::CopyError {
    source: std::io::Error::from(std::io::ErrorKind::ConnectionReset),
    client_to_upstream: 14627,
    upstream_to_client: 9067,
    first_eof: Some(crate::tunnel::Direction::UpstreamToClient),
    direction: Some(crate::tunnel::Direction::ClientToUpstream),
    operation: Some(crate::tunnel::IoOperation::Read),
    timeline: crate::tunnel::Timeline::default(),
  };
  assert_eq!(
    tunnel_io_context(&error),
    Some("upstream had already finished sending; the subsequent client->upstream operation failed")
  );
}

#[test]
#[ignore = "standalone release-mode ConnectReporter mutex contention benchmark"]
fn benchmark_connect_reporter_lock_contention() {
  const THREADS: usize = 8;
  const ITERATIONS: usize = 250_000;
  let tracker = std::sync::Arc::new(FailureTracker::new());
  let destination = dst("benchmark.example");
  let started = std::time::Instant::now();
  std::thread::scope(|scope| {
    for _ in 0..THREADS {
      let tracker = tracker.clone();
      let destination = destination.clone();
      scope.spawn(move || {
        for _ in 0..ITERATIONS {
          let now = Instant::now();
          let _ = tracker.failure(&destination, now, INTERVAL);
        }
      });
    }
  });
  let elapsed = started.elapsed();
  let operations = (THREADS * ITERATIONS) as f64;
  eprintln!(
    "ConnectReporter tracker benchmark: threads={THREADS} updates={} elapsed={elapsed:?} ns/update={:.1} Mupdates/s={:.2}",
    operations as u64,
    elapsed.as_nanos() as f64 / operations,
    operations / elapsed.as_secs_f64() / 1_000_000.0,
  );
}
