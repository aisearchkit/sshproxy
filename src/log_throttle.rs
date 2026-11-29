//! Small log helpers.
//!
//! `LogThrottle` throttles "the same kind of thing keeps happening" lines -- repeated
//! SSH reconnect failures, a string of quick disconnects -- to one line per
//! `interval` instead of one per occurrence, while still always showing the first
//! couple right away and never losing the running count. (Proxy-side connection
//! failures have their own, per-destination policy in `connect_log`.)
//!
//! `human_duration` renders durations the way a person reads a log: `250ms`, `7.4s`,
//! `2m05s`, `3h12m`.

use std::time::Duration;

use tokio::time::Instant;

/// Always show the first couple of occurrences immediately -- most problems are
/// transient blips that resolve within a couple of attempts, and it should still be
/// obvious right away when something *is* going on, not just once the throttle
/// window has already been eaten into.
pub const ALWAYS_LOG_FIRST_N: u32 = 2;

pub struct LogThrottle {
  interval: Duration,
  count: u32,
  first_at: Option<Instant>,
  last_logged_at: Option<Instant>,
}

impl LogThrottle {
  pub fn new(interval: Duration) -> LogThrottle {
    LogThrottle {
      interval,
      count: 0,
      first_at: None,
      last_logged_at: None,
    }
  }

  pub fn count(&self) -> u32 {
    self.count
  }

  pub fn first_at(&self) -> Option<Instant> {
    self.first_at
  }

  fn should_log(&self, now: Instant) -> bool {
    self.interval.is_zero()
      || self.count <= ALWAYS_LOG_FIRST_N
      || self
        .last_logged_at
        .is_none_or(|last| now.duration_since(last) >= self.interval)
  }

  /// Records one more occurrence. Returns `Some((count, elapsed_since_first))` if
  /// this occurrence should actually be logged now (at whatever level the caller
  /// wants), or `None` if it falls in the suppressed part of the window (log it at
  /// debug, or not at all).
  pub fn record(&mut self) -> Option<(u32, Duration)> {
    let now = Instant::now();
    self.count = self.count.saturating_add(1);
    let first_at = *self.first_at.get_or_insert(now);
    if self.should_log(now) {
      self.last_logged_at = Some(now);
      Some((self.count, now.duration_since(first_at)))
    } else {
      None
    }
  }

  pub fn reset(&mut self) {
    *self = Self {
      interval: self.interval,
      count: 0,
      first_at: None,
      last_logged_at: None,
    };
  }
}

/// Compact human-readable duration for log lines.
pub fn human_duration(d: Duration) -> String {
  let secs = d.as_secs();
  match secs {
    0 if d < Duration::from_secs(1) => format!("{}ms", d.as_millis()),
    0..=9 => format!("{:.1}s", d.as_secs_f32()),
    10..=59 => format!("{secs}s"),
    60..=3599 => format!("{}m{:02}s", secs / 60, secs % 60),
    _ => format!("{}h{:02}m", secs / 3600, (secs % 3600) / 60),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn first_n_occurrences_always_logged() {
    let mut throttle = LogThrottle::new(Duration::from_secs(60));
    for expected_count in 1..=ALWAYS_LOG_FIRST_N {
      let (count, _) = throttle.record().expect("first occurrences must always log");
      assert_eq!(count, expected_count);
    }
  }

  #[test]
  fn later_occurrences_are_suppressed_within_the_interval() {
    let mut throttle = LogThrottle::new(Duration::from_secs(60));
    for _ in 0..ALWAYS_LOG_FIRST_N {
      throttle.record();
    }
    // Immediately after the free first couple, still well within a 60s interval.
    assert_eq!(throttle.record(), None);
    assert_eq!(throttle.record(), None);
    assert_eq!(throttle.count(), ALWAYS_LOG_FIRST_N + 2);
  }

  #[test]
  fn logs_again_once_the_interval_has_elapsed() {
    let mut throttle = LogThrottle::new(Duration::from_millis(20));
    for _ in 0..ALWAYS_LOG_FIRST_N {
      throttle.record();
    }
    assert_eq!(throttle.record(), None, "should still be suppressed immediately after");
    std::thread::sleep(Duration::from_millis(40));
    let (count, elapsed) = throttle.record().expect("interval has elapsed, should log again");
    assert_eq!(count, ALWAYS_LOG_FIRST_N + 2);
    assert!(elapsed >= Duration::from_millis(40));
  }

  #[test]
  fn zero_interval_disables_throttling_entirely() {
    let mut throttle = LogThrottle::new(Duration::ZERO);
    for i in 1..=10 {
      let (count, _) = throttle.record().expect("interval of zero must never suppress");
      assert_eq!(count, i);
    }
  }

  #[test]
  fn reset_restores_the_always_log_first_n_behaviour() {
    let mut throttle = LogThrottle::new(Duration::from_secs(60));
    for _ in 0..(ALWAYS_LOG_FIRST_N + 3) {
      throttle.record();
    }
    assert_eq!(throttle.count(), ALWAYS_LOG_FIRST_N + 3);
    throttle.reset();
    assert_eq!(throttle.count(), 0);
    assert!(throttle.first_at().is_none());
    // Post-reset, behaves exactly like a fresh throttle: first couple always log.
    for expected_count in 1..=ALWAYS_LOG_FIRST_N {
      let (count, _) = throttle.record().expect("post-reset first occurrences must always log");
      assert_eq!(count, expected_count);
    }
  }

  #[test]
  fn human_duration_picks_a_readable_unit() {
    assert_eq!(human_duration(Duration::from_millis(250)), "250ms");
    assert_eq!(human_duration(Duration::from_millis(7400)), "7.4s");
    assert_eq!(human_duration(Duration::from_secs(42)), "42s");
    assert_eq!(human_duration(Duration::from_secs(125)), "2m05s");
    assert_eq!(human_duration(Duration::from_secs(3 * 3600 + 12 * 60 + 5)), "3h12m");
  }
}
