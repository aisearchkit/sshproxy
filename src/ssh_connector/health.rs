//! Independent health monitoring for the network behind an SSH Session.
//!
//! SSH keepalives establish transport/session liveness. The TCP probe below uses a
//! separate `direct-tcpip` channel to a stable private-network service, so a live SSH
//! Session can be reported independently from the VPN/private route behind sshd.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use tokio::sync::watch;
use tokio::time::{Instant, timeout};

use crate::connector::ConnectError;
use crate::log_throttle::human_duration;

use super::channel::{ChannelOpenKind, OpenContext, OpenError, open_channel};
use super::pending::PendingOpens;
use super::{CHANNEL_OPEN_SEQUENCE, HandleGeneration, SessionState};

/// Adds the independent network-probe context without claiming that the SSH
/// protocol exposed the target's precise OS errno. RFC 4254 ConnectFailed is shared
/// by refused connections, routing failures and DNS failures.
pub(super) fn enrich_destination_rejection(
  failure: &russh::ChannelOpenFailure,
  reason: String,
  probe_status: u8,
) -> String {
  if *failure != russh::ChannelOpenFailure::ConnectFailed {
    return reason;
  }
  match probe_status {
    crate::metrics::SSH_NETWORK_PROBE_REACHABLE => format!(
      "{reason}; SSH-side private-network probe is healthy, so this is a destination-specific failure (service refusal or destination-side routing)"
    ),
    crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE => {
      format!("{reason}; SSH-side private-network probe is also unavailable (VPN / private routing path may be down)")
    }
    _ => reason,
  }
}

/// Hysteresis for probe results: transient failures move the state to unknown,
/// only the configured consecutive-failure threshold marks the path unavailable.
/// One successful TCP connect restores reachability immediately.
pub(super) fn next_probe_state(success: bool, failures: u16, threshold: u16) -> (u16, u8) {
  if success {
    return (0, crate::metrics::SSH_NETWORK_PROBE_REACHABLE);
  }
  let failures = failures.saturating_add(1);
  let status = if failures >= threshold {
    crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE
  } else {
    crate::metrics::SSH_NETWORK_PROBE_UNKNOWN
  };
  (failures, status)
}

enum ProbeResult {
  Reachable,
  PathFailure,
  ServerRejected {
    failure: russh::ChannelOpenFailure,
    reason: String,
  },
  LocalError(String),
  SessionLost,
}

/// Probes a stable private-network TCP endpoint from the SSH server side. This is
/// intentionally independent of business destinations: a single refused service
/// must not be mistaken for a VPN outage or trigger an SSH reconnect.
pub(super) async fn network_health_loop(
  current: Arc<ArcSwapOption<HandleGeneration>>,
  pending_opens: Arc<PendingOpens>,
  metrics: Arc<crate::metrics::Metrics>,
  config: crate::config::ResolvedSshHealthConfig,
  mut shutdown: watch::Receiver<bool>,
) {
  let mut consecutive_failures = 0_u16;
  let mut observed_generation = None;
  // A suspended destination can belong to an ordinary proxy request. Only treat
  // it as an unanswered health probe if this monitor itself previously timed out.
  let mut own_probe_timed_out = false;
  let mut ticker = tokio::time::interval(config.interval);
  ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    tokio::select! {
      biased;
      result = shutdown.changed() => {
        if result.is_err() || *shutdown.borrow() { return; }
      }
      _ = ticker.tick() => {}
    }
    if *shutdown.borrow() {
      return;
    }
    let Some(generation) = current.load_full().filter(|g| g.state() == SessionState::Alive) else {
      consecutive_failures = 0;
      observed_generation = None;
      own_probe_timed_out = false;
      let previous = metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_SSH_DOWN);
      if previous != crate::metrics::SSH_NETWORK_PROBE_SSH_DOWN {
        log::warn!("SSH session is down; private network reachability cannot currently be assessed");
      }
      continue;
    };
    if observed_generation != Some(generation.id) {
      observed_generation = Some(generation.id);
      consecutive_failures = 0;
      own_probe_timed_out = false;
      metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_UNKNOWN);
    }
    let slot = match pending_opens.acquire(generation.id, &config.probe) {
      Ok(slot) => slot,
      Err(ConnectError::Suspended) => {
        // The pending request may belong to a business connection to the same
        // address. It is not a health failure unless this monitor timed out its own
        // earlier probe and is still waiting for that exact destination's answer.
        if generation.state() != SessionState::Alive {
          consecutive_failures = 0;
          observed_generation = None;
          own_probe_timed_out = false;
          let status = if current
            .load()
            .as_ref()
            .is_some_and(|active| active.id != generation.id && active.state() == SessionState::Alive)
          {
            crate::metrics::SSH_NETWORK_PROBE_UNKNOWN
          } else {
            crate::metrics::SSH_NETWORK_PROBE_SSH_DOWN
          };
          metrics.set_ssh_network_probe_status(status);
        } else if own_probe_timed_out {
          // This is another observation of the same unanswered attempt, not a new
          // probe; keep the failure counter tied to actual channel-open attempts.
          let (failures, status) = next_probe_state(false, consecutive_failures, config.failure_threshold);
          consecutive_failures = failures;
          let previous = metrics.set_ssh_network_probe_status(status);
          if status == crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE
            && previous != crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE
          {
            log::error!(
              "SSH session #{} remains alive, but its private-network probe {} is still unanswered after {} observations; check VPN / routing and probe service",
              generation.id,
              config.probe,
              consecutive_failures
            );
          }
        } else {
          log::debug!(
            "Skipping SSH-side network probe to {} because a business channel-open for the same destination is still pending",
            config.probe
          );
        }
        continue;
      }
      Err(error) => {
        log::debug!(
          "Skipping SSH-side network probe to {} because channel-open capacity is unavailable: {error}",
          config.probe
        );
        continue;
      }
    };
    own_probe_timed_out = false;
    let probe_started = Instant::now();
    let trace = crate::trace::TraceContext::new();
    let probe = open_channel(
      &generation,
      slot,
      &config.probe,
      &SocketAddr::from(([127, 0, 0, 1], 0)),
      probe_started + config.timeout,
      OpenContext {
        kind: ChannelOpenKind::HealthProbe,
        proxy_started_at: probe_started,
        admitted_at: probe_started,
        open_id: CHANNEL_OPEN_SEQUENCE.fetch_add(1, Ordering::Relaxed),
        trace_id: trace.id,
        trace_started_at: trace.started_at,
        metrics: metrics.clone(),
      },
    )
    .await;
    let probe_result = match probe {
      Ok(channel) => {
        let _ = timeout(Duration::from_secs(1), channel.close()).await;
        ProbeResult::Reachable
      }
      Err(OpenError::Rejected { failure, reason }) => {
        own_probe_timed_out = false;
        if failure == russh::ChannelOpenFailure::ConnectFailed {
          log::debug!(
            "SSH-side network probe to {} could not connect on session #{}: {reason}",
            config.probe,
            generation.id
          );
          ProbeResult::PathFailure
        } else {
          log::debug!(
            "SSH-side network probe to {} was rejected by the SSH server on session #{} ({failure:?}): {reason}",
            config.probe,
            generation.id
          );
          ProbeResult::ServerRejected { failure, reason }
        }
      }
      Err(OpenError::Timeout) => {
        own_probe_timed_out = true;
        log::debug!(
          "SSH-side network probe to {} timed out after {} on session #{}",
          config.probe,
          human_duration(config.timeout),
          generation.id
        );
        ProbeResult::PathFailure
      }
      Err(OpenError::TaskFailed(detail)) => {
        own_probe_timed_out = false;
        ProbeResult::LocalError(detail)
      }
      Err(OpenError::SessionGone(detail)) => {
        own_probe_timed_out = false;
        log::debug!(
          "SSH-side network probe to {} lost SSH session #{}: {detail}",
          config.probe,
          generation.id
        );
        ProbeResult::SessionLost
      }
    };
    // A probe racing with session invalidation is not evidence about the VPN path.
    let active_generation = current.load_full();
    if generation.state() != SessionState::Alive
      || active_generation
        .as_ref()
        .is_none_or(|active| active.id != generation.id)
    {
      consecutive_failures = 0;
      observed_generation = None;
      own_probe_timed_out = false;
      let status = if active_generation
        .as_ref()
        .is_some_and(|active| active.state() == SessionState::Alive)
      {
        crate::metrics::SSH_NETWORK_PROBE_UNKNOWN
      } else {
        crate::metrics::SSH_NETWORK_PROBE_SSH_DOWN
      };
      metrics.set_ssh_network_probe_status(status);
      continue;
    }
    match probe_result {
      ProbeResult::Reachable => {
        metrics.record_ssh_network_probe(true);
        let previous = metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_REACHABLE);
        consecutive_failures = 0;
        if previous != crate::metrics::SSH_NETWORK_PROBE_REACHABLE {
          log::info!(
            "SSH session #{} can reach private network probe {}",
            generation.id,
            config.probe
          );
        }
      }
      ProbeResult::PathFailure => {
        metrics.record_ssh_network_probe(false);
        let (failures, status) = next_probe_state(false, consecutive_failures, config.failure_threshold);
        consecutive_failures = failures;
        let previous = metrics.set_ssh_network_probe_status(status);
        if status == crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE
          && previous != crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE
        {
          log::error!(
            "SSH session #{} remains alive, but private network path to probe {} is unavailable after {} consecutive failures; check VPN / routing and probe service",
            generation.id,
            config.probe,
            consecutive_failures
          );
        }
      }
      ProbeResult::ServerRejected { failure, reason } => {
        metrics.record_ssh_network_probe(false);
        consecutive_failures = 0;
        let previous = metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_REJECTED);
        if previous != crate::metrics::SSH_NETWORK_PROBE_REJECTED {
          log::error!(
            "SSH health probe is rejected by the SSH server ({failure:?}): {reason}; check AllowTcpForwarding / PermitOpen and SSH server channel limits"
          );
        }
      }
      ProbeResult::LocalError(detail) => {
        metrics.record_ssh_network_probe(false);
        consecutive_failures = 0;
        let previous = metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_ERROR);
        if previous != crate::metrics::SSH_NETWORK_PROBE_ERROR {
          log::error!("SSH health probe failed locally: {detail}");
        }
      }
      ProbeResult::SessionLost => {
        consecutive_failures = 0;
        metrics.set_ssh_network_probe_status(crate::metrics::SSH_NETWORK_PROBE_UNKNOWN);
      }
    }
  }
}

#[cfg(test)]
#[path = "../tests/ssh_connector/health.rs"]
mod tests;
