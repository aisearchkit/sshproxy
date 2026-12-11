//! The SSH-backed `Connector` implementation.
//!
//! `Connector` owns a background task (`connector_loop`) that holds a single live SSH
//! session, reconnecting with exponential backoff whenever it drops. The current
//! session is published as a "generation" (`HandleGeneration`) through an
//! `ArcSwapOption`; each `ChannelConn` subscribes to that generation's `watch` channel
//! so it can tell, without touching shared state again, the moment its underlying SSH
//! session dies.
//!
//! # What does (and does not) cause a reconnect
//!
//! The SSH session is torn down and re-established **only when the SSH session itself
//! is unhealthy**: keepalive timeout, I/O error, the server disconnecting, or a
//! protocol error inside russh. That is all `connector_loop` waits for.
//!
//! Whether *destinations* are reachable is deliberately never an input to that
//! decision. A `direct-tcpip` channel-open that is refused (`ConnectFailed`) or that
//! never gets an answer (destination blackholes packets, or the network behind the SSH
//! server is down) is reported to the one caller that asked -- as a `ConnectError` --
//! and nothing else. Reconnecting cannot fix it (the same server just fails the same
//! way on the new session) and would only kill every healthy connection sharing the
//! session. A genuinely dead link is the keepalive's job to notice.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use russh::keys::ssh_key::{PrivateKey, PublicKey};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::connector::{self, ConnectError, ConnectTimeouts};
use crate::inet_addr::InetAddr;
use crate::log_throttle::human_duration;

mod admission;
mod channel;
mod health;
mod pending;
mod session;
use admission::TunnelAdmission;
pub use channel::ChannelConn;
use channel::{ChannelOpenKind, OpenContext, OpenError, open_channel};
use health::{enrich_destination_rejection, network_health_loop};
#[cfg(test)]
use pending::{MAX_PENDING_OPEN_REQUESTS, POISON_COOLDOWN_MAX, POISON_COOLDOWN_MIN};
use pending::{POISON_PROBE_INTERVAL, POISON_QUIET_RESET};
use pending::{PendingOpens, PoisonProbeGuard, PoisonRecord, next_poison_cooldown};
use session::MAX_POISONED_DESTINATIONS;
pub(crate) use session::SessionState;
#[cfg(test)]
use session::matches_pinned_host_key;
use session::{HandleGeneration, connector_loop};

#[derive(Clone)]
pub struct Config {
  pub user: String,
  pub client_key: PrivateKey,
  pub server_addr: InetAddr,
  pub server_key: PublicKey,
  /// If set, `server_addr` is reached *through* this host -- see `JumpConfig`.
  pub jump: Option<JumpConfig>,
  pub backoff_min_delay: Duration,
  pub backoff_max_delay: Duration,
  pub backoff_factor: f32,
  pub keepalive_interval: Duration,
  pub keepalive_threshold: u16,
  pub log_repeat_interval: Duration,
  /// Already-validated/negotiation-ready algorithm preferences -- see
  /// `build_preferred` for how these get here from the raw config file.
  pub preferred: russh::Preferred,
  pub window_size: u32,
  pub max_packet_size: u32,
  pub health: Option<crate::config::ResolvedSshHealthConfig>,
  pub metrics: Arc<crate::metrics::Metrics>,
}

/// A jump host, like OpenSSH's `ProxyJump`: we SSH to it first, ask it for a
/// `direct-tcpip` channel to `Config::server_addr` (which it resolves and dials, so the
/// address only has to make sense *from the jump host*), and run the real SSH session
/// inside that channel. Authentication and host-key pinning are independent per hop.
#[derive(Clone)]
pub struct JumpConfig {
  pub user: String,
  pub client_key: PrivateKey,
  pub server_addr: InetAddr,
  pub server_key: PublicKey,
}

/// Turns the raw, human-typed config (a `bool` and two optional lists of OpenSSH
/// algorithm names) into a russh `Preferred` ready to hand to `client::Config`.
/// Validated eagerly at startup (see `main.rs`) rather than left to fail deep inside
/// the first connection attempt, where a typo'd algorithm name would otherwise show
/// up as an opaque negotiation failure instead of a clear config error.
pub fn build_preferred(
  compression: bool,
  ciphers: &Option<Vec<String>>,
  kex: &Option<Vec<String>>,
) -> Result<russh::Preferred, String> {
  fn parse_list<T>(names: &[String], kind: &str) -> Result<Vec<T>, String>
  where
    T: for<'a> TryFrom<&'a str>,
  {
    if names.is_empty() {
      return Err(format!("SSH {kind} algorithm list must not be empty"));
    }
    names
      .iter()
      .map(|name| T::try_from(name.as_str()).map_err(|_| format!("Unknown SSH {kind} algorithm: `{name}`")))
      .collect()
  }

  let mut preferred = russh::Preferred::DEFAULT;
  if let Some(ciphers) = ciphers {
    preferred.cipher = parse_list::<russh::cipher::Name>(ciphers, "cipher")?.into();
  }
  if let Some(kex) = kex {
    preferred.kex = parse_list::<russh::kex::Name>(kex, "key exchange")?.into();
  }
  if compression {
    // `zlib@openssh.com` (the pre-standardisation, OpenSSH-only name) is listed as a
    // fallback after the standard `zlib`, for the sake of older servers that only
    // ever implemented the former; `none` stays as the last resort so a server that
    // supports neither doesn't fail the handshake outright.
    preferred.compression = vec![
      russh::compression::ZLIB,
      russh::compression::ZLIB_LEGACY,
      russh::compression::NONE,
    ]
    .into();
  }
  Ok(preferred)
}

static CHANNEL_OPEN_SEQUENCE: AtomicU64 = AtomicU64::new(1);

pub struct Connector {
  current: Arc<ArcSwapOption<HandleGeneration>>,
  changed: Arc<Notify>,
  join: Mutex<Option<JoinHandle<()>>>,
  health_join: Mutex<Option<JoinHandle<()>>>,
  shutdown_tx: watch::Sender<bool>,
  admission: TunnelAdmission,
  /// Destinations whose channel-open request coincided with russh tearing down the
  /// whole session because it couldn't parse the server's rejection (see
  /// `connector_loop`'s `SshEncoding` handling). Only that case -- a destination that
  /// is *proven* to kill the session -- puts a destination here; a destination that
  /// is merely unreachable or slow never does, because that says nothing about the
  /// SSH link. A poisoned destination is refused locally for a while rather than
  /// risk it happening again. That "a while" escalates (see
  /// `PoisonRecord`/`poison_destination`) because a destination doesn't stop being
  /// a problem just because our cooldown happened to be shorter than however often
  /// something keeps requesting it -- a fixed cooldown a repeat offender always
  /// outlasts (e.g. a health check hitting the same host every 5 minutes, against a
  /// flat 30s block) never actually suppresses it.
  poisoned_destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>,
  metrics: Arc<crate::metrics::Metrics>,
  /// Channel-open requests currently waiting for the SSH server's answer, per
  /// destination (see `PendingOpens`).
  pending_opens: Arc<PendingOpens>,
}

impl Connector {
  pub async fn new(config: Config) -> Connector {
    let current = Arc::new(ArcSwapOption::from(None));
    let changed = Arc::new(Notify::new());
    let metrics = config.metrics.clone();
    let health = config.health.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let join = tokio::spawn(connector_loop(
      config,
      current.clone(),
      changed.clone(),
      shutdown_rx.clone(),
    ));
    let pending_opens = Arc::new(PendingOpens::default());
    let health_join = health.map(|health| {
      metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_UNKNOWN);
      tokio::spawn(network_health_loop(
        current.clone(),
        pending_opens.clone(),
        metrics.clone(),
        health,
        shutdown_rx,
      ))
    });
    let poisoned_destinations = Arc::new(Mutex::new(HashMap::<InetAddr, PoisonRecord>::new()));
    {
      let poisoned_destinations = poisoned_destinations.clone();
      metrics.set_poisoned_destinations_source(move || {
        let now = Instant::now();
        poisoned_destinations
          .lock()
          .unwrap()
          .values()
          .filter(|record| record.until > now)
          .count()
      });
    }
    Connector {
      current,
      changed,
      join: Mutex::new(Some(join)),
      health_join: Mutex::new(health_join),
      shutdown_tx,
      admission: TunnelAdmission::new(),
      poisoned_destinations,
      pending_opens,
      metrics,
    }
  }

  /// Blocks `dst` -- a destination that has just been seen taking the whole session down
  /// -- from the tunnel for a cooldown that escalates each time it
  /// reoffends within `POISON_QUIET_RESET` of the last time (doubling, capped at
  /// `POISON_COOLDOWN_MAX`), or resets to `POISON_COOLDOWN_MIN` if it's been quiet
  /// longer than that. This is what lets a destination that recurs on *any* cadence
  /// -- once, or every few seconds, or (as observed in practice) every 5 minutes
  /// like clockwork -- eventually get a cooldown that outlasts its own recurrence
  /// interval, rather than a fixed cooldown it can just keep outlasting forever.
  fn poison_destination(&self, dst: &InetAddr, probe_token: Option<&Arc<()>>) {
    let mut poisoned = self.poisoned_destinations.lock().unwrap();
    let now = Instant::now();
    // Preserve the token only when this exact probe caused the re-poisoning. That
    // lets its eventual success clear the record, while an older concurrent request
    // cannot accidentally clear a newer failure's poison state.
    let owns_probe = poisoned
      .get(dst)
      .and_then(|record| record.probe_token.as_ref())
      .zip(probe_token)
      .is_some_and(|(current, expected)| Arc::ptr_eq(current, expected));
    let cooldown = next_poison_cooldown(
      poisoned.get(dst).map(|prev| (prev.cooldown, prev.last_poisoned_at)),
      now,
    );
    log::warn!(
      "{dst}: the SSH server's rejection reason for it wasn't valid UTF-8, which brought the whole SSH session down; \
       refusing it locally for {} to keep it from doing that again",
      human_duration(cooldown)
    );
    poisoned.insert(
      dst.clone(),
      PoisonRecord {
        until: now + cooldown,
        cooldown,
        last_poisoned_at: now,
        // The attempt that just failed and led here *was itself a probe* (either
        // the very first, unpoisoned attempt, or a later periodic one) -- record
        // it as such immediately. Leaving this `None` made every request that
        // happened to arrive right after this poisoning look "overdue" for a
        // probe of its own, letting a burst of near-simultaneous requests for a
        // chronically-bad destination each independently make a real attempt
        // (and each independently escalate the cooldown further) instead of the
        // first failure properly covering all of them.
        last_probe_at: Some(now),
        probe_token: if owns_probe { probe_token.cloned() } else { None },
      },
    );
    // The map only ever grows through this method, so pruning here is the only
    // pruning it needs -- without it, a long-running process that happens to see
    // many different one-off bad destinations over weeks/months would accumulate
    // an entry for every single one of them forever, even long after each one's
    // cooldown (and any realistic chance of it mattering again) has passed.
    poisoned.retain(|_, record| now.duration_since(record.last_poisoned_at) < POISON_QUIET_RESET);
    if poisoned.len() > MAX_POISONED_DESTINATIONS
      && let Some(oldest) = poisoned
        .iter()
        .min_by_key(|(_, record)| record.last_poisoned_at)
        .map(|(dst, _)| dst.clone())
    {
      poisoned.remove(&oldest);
    }
  }

  /// Checks whether `dst` is currently poisoned. Three outcomes:
  /// - `Ok(None)`: not poisoned (or the entry has fully expired) -- proceed as normal.
  /// - `Ok(Some(token))`: poisoned, but due for a periodic probe (see
  ///   `POISON_PROBE_INTERVAL`) -- proceed with a real attempt and hold this token
  ///   in a `PoisonProbeGuard` for cancellation-safe cleanup.
  /// - `Err(remaining)`: poisoned, not due for a probe yet (or another request is
  ///   already probing) -- reject locally without touching the tunnel.
  fn check_poison(&self, dst: &InetAddr) -> Result<Option<Arc<()>>, Duration> {
    let now = Instant::now();
    let mut poisoned = self.poisoned_destinations.lock().unwrap();
    let Some(record) = poisoned.get_mut(dst) else {
      return Ok(None);
    };
    if record.until <= now {
      // Expired naturally (e.g. nothing has asked for this destination since);
      // `poison_destination` will re-poison from scratch if it fails again.
      return Ok(None);
    }
    let remaining = record.until - now;
    // The probe window scales with *this cooldown's own length*, not a flat
    // timer: gating purely on "it's been a while since the last probe" turned out
    // to be no gate at all for a destination that's only ever requested every few
    // minutes -- by the time the next real request showed up, "a while" had
    // always passed, so every single request got treated as a fresh probe and the
    // destination kept tearing the session down on essentially every cycle
    // despite being "poisoned" continuously. Scaling to a fraction of the
    // cooldown means a destination that keeps reoffending and escalating still
    // spends most of *any* cooldown, however long it's grown, genuinely blocked.
    let probe_window = (record.cooldown / 10).max(POISON_PROBE_INTERVAL);
    let in_probe_window = remaining <= probe_window;
    let due_for_probe = record
      .last_probe_at
      .is_none_or(|last| now.duration_since(last) >= POISON_PROBE_INTERVAL);
    if in_probe_window && due_for_probe && record.probe_token.is_none() {
      let token = Arc::new(());
      record.probe_token = Some(token.clone());
      record.last_probe_at = Some(now);
      return Ok(Some(token));
    }
    Err(remaining)
  }
}

impl Connector {
  /// Atomically closes tunnel admission and waits for channel-open/recovery operations
  /// that entered before shutdown to finish. Existing established streams are not
  /// affected and remain available for the proxy's drain phase.
  pub fn begin_shutdown(&self) {
    self.admission.begin_close();
  }

  pub async fn wait_for_tunnel_setups(&self) {
    self.admission.wait_for_inflight().await;
  }

  /// Stops reconnecting and gracefully disconnects the current SSH session. Call only
  /// after proxy connection tasks and their established tunnels have drained.
  pub async fn shutdown(&self) {
    if !self.metrics.wait_for_channel_closes().await {
      log::warn!("SSH channel close task tracking did not drain within 4s; continuing bounded session shutdown");
    }
    let _ = self.shutdown_tx.send(true);
    let join = self.join.lock().unwrap().take();
    if let Some(mut join) = join {
      match tokio::time::timeout(Duration::from_secs(5), &mut join).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::error!("SSH connector task failed during shutdown: {error}"),
        Err(_) => {
          log::warn!("SSH connector shutdown timed out; aborting reconnect task");
          join.abort();
        }
      }
    }
    let health_join = self.health_join.lock().unwrap().take();
    if let Some(mut join) = health_join {
      match tokio::time::timeout(Duration::from_secs(5), &mut join).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::error!("SSH network health monitor failed during shutdown: {error}"),
        Err(_) => {
          log::warn!("SSH network health monitor shutdown timed out; aborting task");
          join.abort();
        }
      }
    }
  }
}

impl Drop for Connector {
  fn drop(&mut self) {
    if let Some(join) = self.join.get_mut().unwrap().take() {
      join.abort();
    }
    if let Some(join) = self.health_join.get_mut().unwrap().take() {
      join.abort();
    }
  }
}

/// Waits (up to `deadline`) for a generation satisfying `is_ready` to be published.
/// The `Notified` future is explicitly enabled before the second state check: merely
/// constructing `Notify::notified()` does not register the waiter, so omitting
/// `enable()` leaves a lost-wakeup window with `notify_waiters()`.
fn phase_deadline(started: Instant, phase_timeout: Duration, total_deadline: Instant) -> Instant {
  (started + phase_timeout).min(total_deadline)
}

async fn wait_for_generation<T>(
  current: &ArcSwapOption<T>,
  changed: &Notify,
  deadline: Instant,
  is_ready: impl Fn(&T) -> bool,
) -> Option<Arc<T>>
where
  T: Send + Sync + 'static,
{
  loop {
    // A ready generation does not override the caller's deadline. Check the
    // deadline before the fast path as well as before sleeping, otherwise a
    // replacement published just after expiry could still be returned.
    if Instant::now() >= deadline {
      return None;
    }
    if let Some(generation) = current.load_full()
      && is_ready(&generation)
    {
      return Some(generation);
    }

    let notified = changed.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    if Instant::now() >= deadline {
      return None;
    }
    if let Some(generation) = current.load_full()
      && is_ready(&generation)
    {
      return Some(generation);
    }

    timeout_at(deadline, notified.as_mut()).await.ok()?;
  }
}

impl connector::Connector for Connector {
  type Connection = ChannelConn;

  async fn connect(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeouts: ConnectTimeouts,
  ) -> Result<Self::Connection, ConnectError> {
    let Some((_admission, mut closed_rx)) = self.admission.enter().await else {
      return Err(ConnectError::ShuttingDown);
    };
    tokio::select! {
      biased;
      _ = closed_rx.changed() => Err(ConnectError::ShuttingDown),
      result = async {
        let probe_guard = match self.check_poison(dst) {
          Ok(Some(token)) => Some(PoisonProbeGuard::new(
            self.poisoned_destinations.clone(),
            dst.clone(),
            token,
          )),
          Ok(None) => None,
          Err(remaining) => return Err(ConnectError::Blocked { remaining }),
        };

        let probe_token = probe_guard.as_ref().map(|guard| guard.token.clone());
        let result = self.connect_inner(dst, src, timeouts, probe_token.as_ref()).await;

        // On cancellation, PoisonProbeGuard::drop releases the slot. On ordinary
        // completion, success clears the matching poison record and failure releases
        // the slot for a later probe. A stale guard cannot mutate a newer probe.
        if let Some(guard) = probe_guard {
          guard.complete(result.is_ok());
        }
        result
      } => result,
    }
  }
}

impl Connector {
  async fn connect_inner(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeouts: ConnectTimeouts,
    probe_token: Option<&Arc<()>>,
  ) -> Result<ChannelConn, ConnectError> {
    let started = Instant::now();
    let total_deadline = started + timeouts.total;

    // The only retryable failure is *our own SSH session dying mid-attempt*. The
    // request may be replayed on a replacement generation, but every readiness wait
    // and channel-open attempt remains bounded by its phase timeout and total deadline.
    // Everything else -- the server refusing the destination, or not answering -- is
    // final for this request and is deliberately NOT treated as a sign that the SSH
    // session is unhealthy; see the module docs.
    let mut retried_once = false;
    let mut last_session_id = None;
    loop {
      let previous_session_id = last_session_id;
      let session_wait_started = Instant::now();
      let session_deadline = phase_deadline(session_wait_started, timeouts.session_ready, total_deadline);
      let Some(generation) = wait_for_generation(&self.current, &self.changed, session_deadline, |generation| {
        generation.state() == SessionState::Alive
          && previous_session_id.is_none_or(|previous| generation.id != previous)
      })
      .await
      else {
        if Instant::now() >= total_deadline {
          self.metrics.record_ssh_tunnel_setup_timeout();
          return Err(ConnectError::SetupTimeout {
            waited: started.elapsed(),
          });
        }
        self.metrics.record_ssh_session_ready_timeout();
        log::info!(
          "trace={} no SSH Session became ready for {dst} within {}; tunnel setup is still within its total deadline",
          crate::trace::current().map_or(0, |context| context.id),
          human_duration(session_wait_started.elapsed())
        );
        return Err(ConnectError::NoSession {
          waited: session_wait_started.elapsed(),
        });
      };
      if Instant::now() >= total_deadline {
        self.metrics.record_ssh_tunnel_setup_timeout();
        return Err(ConnectError::SetupTimeout {
          waited: started.elapsed(),
        });
      }
      // Once an open attempt reports that its SSH session is gone, never issue
      // another open against that same generation. Wait for connector_loop to
      // publish a replacement; this bounds recovery traffic instead of repeatedly
      // spawning requests against a dead handle during the teardown window.
      last_session_id = Some(generation.id);

      // If an earlier open to this destination timed out locally but is still
      // outstanding on the SSH server, wait for its answer instead of immediately
      // failing this browser request with 504. We still never enqueue overlapping
      // opens while sshd is processing an unanswered request for the same target.
      let trace_id = crate::trace::current().map_or(0, |trace| trace.id);
      let slot = loop {
        match self.pending_opens.acquire(generation.id, dst) {
          Ok(slot) => break slot,
          Err(ConnectError::Suspended) => {
            let wait_started = Instant::now();
            let wait_deadline = phase_deadline(wait_started, timeouts.channel_open, total_deadline);
            log::debug!(
              "trace={trace_id} waiting for an earlier unanswered SSH channel-open to {dst} on session #{} before retrying",
              generation.id
            );
            if !self
              .pending_opens
              .wait_until_unblocked(generation.id, dst, wait_deadline)
              .await
            {
              if Instant::now() >= total_deadline {
                self.metrics.record_ssh_tunnel_setup_timeout();
                return Err(ConnectError::SetupTimeout {
                  waited: started.elapsed(),
                });
              }
              self.metrics.record_ssh_channel_open_timed_out();
              log::debug!(
                "trace={trace_id} waiting for the earlier SSH channel-open to {dst} timed out after {}; no duplicate request was sent",
                human_duration(wait_started.elapsed())
              );
              return Err(ConnectError::OpenTimeout {
                waited: wait_started.elapsed(),
              });
            }
            log::debug!(
              "trace={trace_id} earlier SSH channel-open to {dst} is no longer pending; retrying on session #{}",
              generation.id
            );
          }
          Err(error) => return Err(error),
        }
        if Instant::now() >= total_deadline {
          self.metrics.record_ssh_tunnel_setup_timeout();
          return Err(ConnectError::SetupTimeout {
            waited: started.elapsed(),
          });
        }
      };
      let admitted_at = Instant::now();
      if admitted_at >= total_deadline {
        self.metrics.record_ssh_tunnel_setup_timeout();
        return Err(ConnectError::SetupTimeout {
          waited: started.elapsed(),
        });
      }
      let open_id = CHANNEL_OPEN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
      let trace = crate::trace::current().unwrap_or_else(crate::trace::TraceContext::new);
      let trace_elapsed = trace.started_at.elapsed();
      let same_destination_in_flight = self.pending_opens.in_flight_for(generation.id, dst);
      let connector_wait = admitted_at.duration_since(started);
      if connector_wait >= Duration::from_millis(500) {
        log::info!(
          "trace={trace_id} SSH channel-open #{open_id} admitted for {dst} on session #{} after connector_wait={}; request_elapsed={}; same-destination in-flight={same_destination_in_flight}",
          generation.id,
          human_duration(connector_wait),
          human_duration(trace_elapsed)
        );
      } else {
        log::debug!(
          "trace={trace_id} SSH channel-open #{open_id} admitted for {dst} on session #{}; connector_wait={}; request_elapsed={}; same-destination in-flight={same_destination_in_flight}",
          generation.id,
          human_duration(connector_wait),
          human_duration(trace_elapsed)
        );
      }
      let channel_open_started = Instant::now();
      let channel_deadline = phase_deadline(channel_open_started, timeouts.channel_open, total_deadline);
      match open_channel(
        &generation,
        slot,
        dst,
        src,
        channel_deadline,
        OpenContext {
          kind: ChannelOpenKind::Proxy,
          proxy_started_at: started,
          admitted_at,
          open_id,
          trace_id,
          trace_started_at: trace.started_at,
          metrics: self.metrics.clone(),
        },
      )
      .await
      {
        Ok(channel) => {
          return Ok(ChannelConn::new(
            generation.subscribe_invalidated(),
            channel,
            Some(self.metrics.clone()),
          ));
        }
        Err(OpenError::Rejected { failure, reason }) => {
          let reason = enrich_destination_rejection(&failure, reason, self.metrics.ssh_network_probe_status());
          return Err(ConnectError::Rejected { reason });
        }
        Err(OpenError::TaskFailed(detail)) => {
          log::error!("trace={trace_id} SSH channel-open #{open_id} background task failed for {dst}: {detail}");
          return Err(ConnectError::ChannelOpenTaskFailed { detail });
        }
        Err(OpenError::Timeout) => {
          if Instant::now() >= total_deadline {
            self.metrics.record_ssh_tunnel_setup_timeout();
            return Err(ConnectError::SetupTimeout {
              waited: started.elapsed(),
            });
          }
          self.metrics.record_ssh_channel_open_timed_out();
          log::debug!(
            "trace={} SSH channel-open #{open_id} to {dst} timed out after {}; SSH session #{} is still up, not reconnecting",
            trace_id,
            human_duration(channel_open_started.elapsed()),
            generation.id
          );
          return Err(ConnectError::OpenTimeout {
            waited: channel_open_started.elapsed(),
          });
        }
        Err(OpenError::SessionGone(detail)) => {
          if generation.state() == SessionState::ChannelRejectParseBug {
            // Confirmed, not guessed: this generation died specifically because a
            // channel-open response couldn't be parsed. It's still not certain *this*
            // request was the one that triggered it, but it's the prime suspect, and
            // the cost of being wrong (skipping the tunnel for one destination for a
            // while) is far smaller than the cost of being right and not poisoning it
            // (another session-wide teardown).
            self.poison_destination(dst, probe_token);
            if retried_once {
              log::warn!("trace={trace_id} {dst} triggered a second SSH session teardown in a row; giving up");
              return Err(ConnectError::SessionLost { detail });
            }
          }
          if Instant::now() >= total_deadline {
            self.metrics.record_ssh_tunnel_setup_timeout();
            return Err(ConnectError::SetupTimeout {
              waited: started.elapsed(),
            });
          }
          retried_once = true;
          log::debug!(
            "trace={trace_id} SSH session #{} died while opening {dst} ({detail}); retrying on the next session",
            generation.id
          );
        }
      }
    }
  }
}

#[cfg(test)]
#[path = "tests/ssh_connector.rs"]
mod tests;
