use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::connector::ConnectError;
use crate::inet_addr::InetAddr;

/// A destination's poison-list entry: it's blocked from the tunnel until `until`,
/// and `cooldown` is what that block's duration was (used to compute the *next*
/// one, if it reoffends). See `Connector::poison_destination`.
pub(super) struct PoisonRecord {
  pub(super) until: Instant,
  pub(super) cooldown: Duration,
  pub(super) last_poisoned_at: Instant,
  pub(super) last_probe_at: Option<Instant>,
  /// Identity of the one in-flight recovery probe, if any. An identity (rather
  /// than a bool) lets its cancellation guard avoid clearing a newer probe after
  /// this record has been replaced by a concurrent re-poisoning event.
  pub(super) probe_token: Option<Arc<()>>,
}

/// Owns a poisoned destination's recovery-probe slot across an async connect
/// attempt. If the caller future is cancelled, `Drop` releases the slot so a
/// recovered destination is not stuck until the entire cooldown expires.
pub(super) struct PoisonProbeGuard {
  destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>,
  dst: InetAddr,
  pub(super) token: Arc<()>,
  finished: bool,
}

impl PoisonProbeGuard {
  pub(super) fn new(destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>, dst: InetAddr, token: Arc<()>) -> Self {
    Self {
      destinations,
      dst,
      token,
      finished: false,
    }
  }

  fn finish(&mut self, succeeded: bool) {
    if self.finished {
      return;
    }
    let mut destinations = self.destinations.lock().unwrap();
    let matches_probe = destinations
      .get(&self.dst)
      .and_then(|record| record.probe_token.as_ref())
      .is_some_and(|token| Arc::ptr_eq(token, &self.token));
    if matches_probe {
      if succeeded {
        destinations.remove(&self.dst);
      } else if let Some(record) = destinations.get_mut(&self.dst) {
        record.probe_token = None;
      }
    }
    self.finished = true;
  }

  pub(super) fn complete(mut self, succeeded: bool) {
    self.finish(succeeded);
  }
}

impl Drop for PoisonProbeGuard {
  fn drop(&mut self) {
    // Cancellation is not evidence that the destination is still broken. Release
    // only this probe's slot; never touch a replacement record/probe.
    self.finish(false);
  }
}

/// How often, throughout however long a poisoned destination's (possibly
/// escalated, possibly many-minutes-long) cooldown runs, exactly one real
/// connection attempt is let through instead of rejecting locally. Without this, a
/// destination that recovers partway through a long cooldown (e.g. a VPN that
/// reconnects on its own schedule, unrelated to when this cooldown happens to
/// expire) stays rejected for however much of it is left, with no way to find out
/// sooner that it's fine again -- checking periodically throughout, rather than
/// only right before the cooldown would have expired anyway, is what actually
/// bounds that worst case to `POISON_PROBE_INTERVAL` instead of "however long is
/// left, could be minutes".
pub(super) const POISON_PROBE_INTERVAL: Duration = Duration::from_secs(30);

/// Starting cooldown the first time a destination tears down a session, and the
/// ceiling it's capped at how ever many times it reoffends.
pub(super) const POISON_COOLDOWN_MIN: Duration = Duration::from_secs(30);
pub(super) const POISON_COOLDOWN_MAX: Duration = Duration::from_secs(60 * 60);
/// If a destination reoffends within this long of its last poisoning, that's the
/// same ongoing problem continuing, not a fresh unrelated one -- escalate the
/// cooldown instead of resetting back to `POISON_COOLDOWN_MIN`. Comfortably above
/// `POISON_COOLDOWN_MAX` so even a destination whose recurrence interval has grown
/// to match the current (capped) cooldown still reads as "the same problem".
pub(super) const POISON_QUIET_RESET: Duration = Duration::from_secs(60 * 60);

/// Marks an open attempt as potentially outstanding if its caller stops waiting.
/// If it has not reached russh's local queue yet, the cancellation guard stops it and
/// the slot is released; after enqueue, the slot remains until the server answers or
/// the SSH Session dies. This prevents more opens piling up for the same destination.
pub(super) struct PendingOpenWaitGuard {
  pending: Arc<PendingOpens>,
  dst: InetAddr,
  armed: bool,
}

impl PendingOpenWaitGuard {
  pub(super) fn new(pending: Arc<PendingOpens>, dst: InetAddr) -> Self {
    Self {
      pending,
      dst,
      armed: true,
    }
  }

  pub(super) fn complete(&mut self) {
    self.armed = false;
  }
}

impl Drop for PendingOpenWaitGuard {
  fn drop(&mut self) {
    if self.armed {
      self.pending.mark_timed_out(&self.dst);
    }
  }
}

/// Tracks `direct-tcpip` open attempts that are still in local queue admission or
/// waiting for the SSH server, per destination, so a destination that already failed
/// to answer in time isn't hammered with more requests while an earlier one is stuck.
///
/// Why it matters: an abandoned (timed-out) open is *not* cancelled on the server --
/// sshd keeps resolving/connecting and answers whenever it is done, and name
/// resolution there is synchronous with the rest of the session. Clients retrying a
/// dead name every second therefore stack up work for sshd, and a session whose sshd
/// is busy that way stops answering keepalives and gets (correctly, but pointlessly)
/// torn down. Entries exist only while a request is in flight, so the map cannot grow
/// beyond the number of outstanding attempts.
// Keep enough headroom for the validated 2048-channel burst, while bounding
// outstanding opens if a remote sshd stops answering.
pub(super) const MAX_PENDING_OPEN_REQUESTS: usize = 4096;
const _: () = assert!(MAX_PENDING_OPEN_REQUESTS >= 2048);

#[derive(Default)]
pub(super) struct PendingOpenState {
  pub(super) map: HashMap<InetAddr, OpenState>,
  pub(super) total_in_flight: usize,
}

#[derive(Default)]
pub(super) struct PendingOpens {
  pub(super) state: Mutex<PendingOpenState>,
}

#[derive(Default)]
pub(super) struct OpenState {
  pub(super) in_flight: u32,
  /// An earlier attempt outlived its caller and has not yet completed or been ruled
  /// out as never enqueued into the SSH Session.
  pub(super) timed_out: bool,
}

/// One in-flight open attempt; released when it is cancelled before local enqueue,
/// the server answers after enqueue, or the SSH Session dies -- not merely when the
/// caller stops waiting.
pub(super) struct OpenSlot {
  pub(super) pending: Arc<PendingOpens>,
  pub(super) dst: InetAddr,
}

impl PendingOpens {
  pub(super) fn with_state_mut(&self, dst: &InetAddr, mut f: impl FnMut(&mut OpenState)) {
    let mut state = self.state.lock().unwrap();
    if let Some(open) = state.map.get_mut(dst) {
      f(open);
    }
  }

  pub(super) fn acquire(self: &Arc<Self>, dst: &InetAddr) -> Result<OpenSlot, ConnectError> {
    let mut state = self.state.lock().unwrap();
    if state
      .map
      .get(dst)
      .is_some_and(|open| open.timed_out && open.in_flight > 0)
    {
      return Err(ConnectError::Suspended);
    }
    if state.total_in_flight >= MAX_PENDING_OPEN_REQUESTS {
      return Err(ConnectError::CapacityExceeded {
        max_pending: MAX_PENDING_OPEN_REQUESTS,
      });
    }
    let open = state.map.entry(dst.clone()).or_default();
    open.in_flight += 1;
    state.total_in_flight += 1;
    Ok(OpenSlot {
      pending: self.clone(),
      dst: dst.clone(),
    })
  }

  pub(super) fn in_flight_for(&self, dst: &InetAddr) -> u32 {
    self.state.lock().unwrap().map.get(dst).map_or(0, |open| open.in_flight)
  }

  pub(super) fn mark_timed_out(&self, dst: &InetAddr) {
    self.with_state_mut(dst, |state| state.timed_out = true);
  }

  pub(super) fn mark_answered(&self, dst: &InetAddr) {
    // A destination may have several opens in flight when the first one times
    // out. Do not clear the circuit-breaker flag when just one of those opens
    // answers: the other timed-out requests are still running remotely. The
    // current request is still counted here (its OpenSlot is dropped after this
    // method), so `in_flight == 1` means this answer drains the final outstanding
    // request. OpenSlot::drop then removes the entry before another request can
    // be admitted.
    self.with_state_mut(dst, |state| {
      if state.in_flight <= 1 {
        state.timed_out = false;
      }
    });
  }
}

impl Drop for OpenSlot {
  fn drop(&mut self) {
    let mut state = self.pending.state.lock().unwrap();
    let remove_entry = if let Some(open) = state.map.get_mut(&self.dst) {
      open.in_flight = open.in_flight.saturating_sub(1);
      open.in_flight == 0
    } else {
      false
    };
    if remove_entry {
      state.map.remove(&self.dst);
    }
    state.total_in_flight = state.total_in_flight.saturating_sub(1);
  }
}

/// The pure escalation rule behind `Connector::poison_destination`, pulled out on
/// its own so it's directly unit-testable without spinning up a whole `Connector`
/// (which owns a background task and shared, `Arc`-wrapped state). `previous` is
/// this destination's last `(cooldown, last_poisoned_at)`, if it's been poisoned
/// before; `now` is when it's being poisoned again.
pub(super) fn next_poison_cooldown(previous: Option<(Duration, Instant)>, now: Instant) -> Duration {
  match previous {
    Some((prev_cooldown, last_poisoned_at)) if now.duration_since(last_poisoned_at) < POISON_QUIET_RESET => {
      prev_cooldown.mul_f32(2.0).min(POISON_COOLDOWN_MAX)
    }
    _ => POISON_COOLDOWN_MIN,
  }
}
