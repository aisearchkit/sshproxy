use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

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
  generation_id: u64,
  attempt_id: u64,
  dst: InetAddr,
  armed: bool,
}

impl PendingOpenWaitGuard {
  pub(super) fn new(pending: Arc<PendingOpens>, generation_id: u64, attempt_id: u64, dst: InetAddr) -> Self {
    Self {
      pending,
      generation_id,
      attempt_id,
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
      self
        .pending
        .mark_timed_out(self.generation_id, self.attempt_id, &self.dst);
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
  /// Pending state is scoped to the SSH connection generation. A timed-out open on
  /// a dead session must never suspend the same destination on its replacement.
  pub(super) map: HashMap<(u64, InetAddr), OpenState>,
  pub(super) total_in_flight: usize,
  next_attempt_id: u64,
}

#[derive(Default)]
pub(super) struct PendingOpens {
  pub(super) state: Mutex<PendingOpenState>,
  /// Shared wakeup for the rare path where a caller is waiting on an unanswered
  /// open. Keeping this outside per-destination state avoids an allocation on every
  /// ordinary connection; notifications happen only on late answers or slot release.
  changed: Notify,
}

#[derive(Default)]
pub(super) struct OpenState {
  /// Per-attempt lifecycle. `Answered` is terminal so a caller timeout racing just
  /// after the server response cannot resurrect a suspension marker.
  attempts: HashMap<u64, OpenAttemptState>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenAttemptState {
  Waiting,
  TimedOut,
  Answered,
}

/// One in-flight open attempt; released when it is cancelled before local enqueue,
/// the server answers after enqueue, or the SSH Session dies -- not merely when the
/// caller stops waiting.
pub(super) struct OpenSlot {
  pub(super) pending: Arc<PendingOpens>,
  pub(super) generation_id: u64,
  pub(super) attempt_id: u64,
  pub(super) dst: InetAddr,
}

impl PendingOpens {
  pub(super) fn acquire(self: &Arc<Self>, generation_id: u64, dst: &InetAddr) -> Result<OpenSlot, ConnectError> {
    let mut state = self.state.lock().unwrap();
    let key = (generation_id, dst.clone());
    if state.map.get(&key).is_some_and(|open| {
      open
        .attempts
        .values()
        .any(|attempt| *attempt == OpenAttemptState::TimedOut)
    }) {
      return Err(ConnectError::Suspended);
    }
    if state.total_in_flight >= MAX_PENDING_OPEN_REQUESTS {
      return Err(ConnectError::CapacityExceeded {
        max_pending: MAX_PENDING_OPEN_REQUESTS,
      });
    }

    state.next_attempt_id = state
      .next_attempt_id
      .checked_add(1)
      .expect("channel-open attempt ID exhausted");
    let attempt_id = state.next_attempt_id;
    state
      .map
      .entry(key)
      .or_default()
      .attempts
      .insert(attempt_id, OpenAttemptState::Waiting);
    state.total_in_flight += 1;
    Ok(OpenSlot {
      pending: self.clone(),
      generation_id,
      attempt_id,
      dst: dst.clone(),
    })
  }

  pub(super) fn in_flight_for(&self, generation_id: u64, dst: &InetAddr) -> u32 {
    self
      .state
      .lock()
      .unwrap()
      .map
      .get(&(generation_id, dst.clone()))
      .map_or(0, |open| open.attempts.len() as u32)
  }

  /// Waits for unanswered opens to this destination to receive a response or be
  /// released with their SSH session. A new caller must not enqueue another
  /// direct-tcpip request while the server is still processing an earlier one, but
  /// failing it immediately makes a transiently slow open look like a hard failure
  /// to browsers. Register the notification before checking state so an answer
  /// racing this check cannot be missed.
  pub(super) async fn wait_until_unblocked(&self, generation_id: u64, dst: &InetAddr, deadline: Instant) -> bool {
    loop {
      // Register before checking state, so an answer racing the check cannot be
      // missed. The mutex guard is confined to the block and never crosses await.
      let notified = self.changed.notified();
      tokio::pin!(notified);
      notified.as_mut().enable();
      let blocked = {
        let state = self.state.lock().unwrap();
        state.map.get(&(generation_id, dst.clone())).is_some_and(|open| {
          open
            .attempts
            .values()
            .any(|attempt| *attempt == OpenAttemptState::TimedOut)
        })
      };
      if !blocked {
        return true;
      }

      if timeout_at(deadline, notified).await.is_err() {
        return false;
      }
    }
  }

  pub(super) fn mark_timed_out(&self, generation_id: u64, attempt_id: u64, dst: &InetAddr) {
    let mut state = self.state.lock().unwrap();
    if let Some(attempt) = state
      .map
      .get_mut(&(generation_id, dst.clone()))
      .and_then(|open| open.attempts.get_mut(&attempt_id))
      && *attempt == OpenAttemptState::Waiting
    {
      *attempt = OpenAttemptState::TimedOut;
    }
  }

  pub(super) fn mark_answered(&self, generation_id: u64, attempt_id: u64, dst: &InetAddr) {
    // Clear only this attempt's timeout marker. Other unanswered timed-out opens
    // remain suspended until their own response or Session teardown.
    let mut state = self.state.lock().unwrap();
    if let Some(attempt) = state
      .map
      .get_mut(&(generation_id, dst.clone()))
      .and_then(|open| open.attempts.get_mut(&attempt_id))
    {
      *attempt = OpenAttemptState::Answered;
    }
    drop(state);
    self.changed.notify_waiters();
  }
}

impl Drop for OpenSlot {
  fn drop(&mut self) {
    let mut state = self.pending.state.lock().unwrap();
    let key = (self.generation_id, self.dst.clone());
    let remove_entry = if let Some(open) = state.map.get_mut(&key) {
      open.attempts.remove(&self.attempt_id);
      open.attempts.is_empty()
    } else {
      false
    };
    if remove_entry {
      state.map.remove(&key);
    }
    state.total_in_flight = state.total_in_flight.saturating_sub(1);
    drop(state);
    self.pending.changed.notify_waiters();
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
