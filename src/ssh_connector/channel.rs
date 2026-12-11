mod connection;
pub use connection::ChannelConn;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, timeout_at};

#[cfg(feature = "test-fault-injection")]
static PANIC_AFTER_CHANNEL_OPEN_INJECTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

use crate::inet_addr::InetAddr;
use crate::log_throttle::human_duration;
use crate::metrics::ChannelOpenOutcome;

use super::HandleGeneration;
use super::pending::{OpenSlot, PendingOpenWaitGuard};

type ConnResult = Result<PendingChannel<russh::Channel<russh::client::Msg>>, russh::Error>;

/// Owns a newly confirmed channel until the waiting connector future explicitly
/// accepts it. A oneshot send can succeed just before its receiver is dropped; plain
/// `russh::Channel` has no close-on-drop behavior, so this guard closes that otherwise
/// orphaned channel when the buffered result is discarded during cancellation.
struct PendingChannel<T> {
  value: Option<T>,
  cleanup: fn(T, Arc<crate::metrics::Metrics>),
  metrics: Arc<crate::metrics::Metrics>,
}

impl<T> PendingChannel<T> {
  fn with_cleanup(
    value: T,
    metrics: Arc<crate::metrics::Metrics>,
    cleanup: fn(T, Arc<crate::metrics::Metrics>),
  ) -> Self {
    Self {
      value: Some(value),
      cleanup,
      metrics,
    }
  }

  fn take(mut self) -> T {
    self.value.take().expect("pending channel is present until accepted")
  }
}

impl PendingChannel<russh::Channel<russh::client::Msg>> {
  fn new(channel: russh::Channel<russh::client::Msg>, metrics: Arc<crate::metrics::Metrics>) -> Self {
    Self::with_cleanup(channel, metrics, close_channel_on_drop)
  }

  async fn close(mut self) {
    if let Some(channel) = self.value.take() {
      // Even a late-open cleanup belongs to the same shutdown barrier as channels
      // dropped by active tunnels. Do not await it in the detached open task and
      // leave an untracked close future behind if that task is cancelled.
      self
        .metrics
        .spawn_channel_close(async move { channel.close().await.map_err(|_| ()) }, false);
    }
  }
}

impl<T> Drop for PendingChannel<T> {
  fn drop(&mut self) {
    if let Some(value) = self.value.take() {
      (self.cleanup)(value, self.metrics.clone());
    }
  }
}

fn close_channel_on_drop(channel: russh::Channel<russh::client::Msg>, metrics: Arc<crate::metrics::Metrics>) {
  metrics.spawn_channel_close(async move { channel.close().await.map_err(|_| ()) }, false);
}

/// How a single `direct-tcpip` channel-open attempt failed.
pub(super) enum OpenError {
  /// The SSH server answered and refused (human-readable reason).
  Rejected {
    failure: russh::ChannelOpenFailure,
    reason: String,
  },
  /// Local queue admission or the SSH server's response did not complete before the
  /// deadline. The session may be perfectly healthy.
  Timeout,
  /// The detached task ended without delivering its result. This is not proof that
  /// the SSH session itself died, so do not wait for a replacement generation.
  TaskFailed(String),
  /// Our own session went away under the request (retryable on a new session).
  SessionGone(String),
}

/// Signals a detached channel-open task to stop if it has not yet enqueued the
/// request into russh's Session queue. Once enqueued, russh must remain alive to
/// collect and close any late server response.
struct OpenTaskCancelGuard(Option<tokio::sync::oneshot::Sender<()>>);

impl OpenTaskCancelGuard {
  fn new(cancel: tokio::sync::oneshot::Sender<()>) -> Self {
    Self(Some(cancel))
  }

  fn disarm(&mut self) {
    self.0.take();
  }
}

impl Drop for OpenTaskCancelGuard {
  fn drop(&mut self) {
    if let Some(cancel) = self.0.take() {
      let _ = cancel.send(());
    }
  }
}

/// Keeps the channel-open in-flight metric balanced even if the detached task
/// unwinds or is cancelled before russh returns a response.
pub(super) struct ChannelOpenMetricGuard {
  pub(super) metrics: Arc<crate::metrics::Metrics>,
  started_at: Instant,
  finished: bool,
}

impl ChannelOpenMetricGuard {
  pub(super) fn new(metrics: Arc<crate::metrics::Metrics>) -> Self {
    metrics.record_ssh_channel_open_started();
    Self {
      metrics,
      started_at: Instant::now(),
      finished: false,
    }
  }

  pub(super) fn finish(&mut self, elapsed: Duration, outcome: ChannelOpenOutcome) {
    if self.finished {
      return;
    }
    self.metrics.record_ssh_channel_open_finished(elapsed, outcome);
    self.finished = true;
  }
}

impl Drop for ChannelOpenMetricGuard {
  fn drop(&mut self) {
    if !self.finished {
      self
        .metrics
        .record_ssh_channel_open_finished(self.started_at.elapsed(), ChannelOpenOutcome::Error);
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ChannelOpenKind {
  Proxy,
  HealthProbe,
}

impl ChannelOpenKind {
  fn label(self) -> &'static str {
    match self {
      Self::Proxy => "proxy",
      Self::HealthProbe => "health probe",
    }
  }

  fn records_metrics(self) -> bool {
    matches!(self, Self::Proxy)
  }
}

pub(super) struct OpenContext {
  pub(super) kind: ChannelOpenKind,
  pub(super) proxy_started_at: Instant,
  pub(super) admitted_at: Instant,
  pub(super) open_id: u64,
  pub(super) trace_id: u64,
  pub(super) trace_started_at: std::time::Instant,
  pub(super) metrics: Arc<crate::metrics::Metrics>,
}

/// Opens a `direct-tcpip` channel on `generation`'s SSH session. The detached task can
/// be cancelled while waiting for local russh queue admission; once the message is
/// enqueued, it remains alive to collect the server's response and close any late
/// successful channel instead of leaking it.
pub(super) async fn open_channel(
  generation: &Arc<HandleGeneration>,
  slot: OpenSlot,
  dst: &InetAddr,
  src: &SocketAddr,
  deadline: Instant,
  context: OpenContext,
) -> Result<russh::Channel<russh::client::Msg>, OpenError> {
  // Do not even start local queue admission after the caller's hard setup deadline.
  // This can happen if the total deadline expires between session selection and
  // the first poll of this async function.
  if Instant::now() >= deadline {
    return Err(OpenError::Timeout);
  }
  // `Handle` itself isn't `Clone`, so we clone the surrounding `Arc<HandleGeneration>`
  // and call through that instead.
  let wait_guard = PendingOpenWaitGuard::new(
    slot.pending.clone(),
    slot.generation_id,
    slot.attempt_id,
    slot.dst.clone(),
  );
  let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
  let cancel_guard = OpenTaskCancelGuard::new(cancel_tx);
  let generation = generation.clone();
  let dst = dst.clone();
  let src = *src;
  let (tx, rx) = tokio::sync::oneshot::channel::<ConnResult>();
  // If the open task panics, do not let the caller race ahead and retry on the
  // same generation before the fail-closed disconnect has been submitted.
  let (supervision_tx, supervision_rx) = tokio::sync::oneshot::channel::<bool>();
  let panic_generation = generation.clone();
  let open_task = tokio::spawn(async move {
    let slot = slot; // released after pre-enqueue cancellation or a post-enqueue result/session loss
    let attempt_started_at = Instant::now();
    let mut metric_guard = context
      .kind
      .records_metrics()
      .then(|| ChannelOpenMetricGuard::new(context.metrics.clone()));
    log::debug!(
      "trace={} {} SSH channel-open #{} attempt started for {dst} on session #{}; admitted_for={} connector_elapsed={} request_elapsed={}; same-destination in-flight={}",
      context.trace_id,
      context.kind.label(),
      context.open_id,
      generation.id,
      human_duration(attempt_started_at.duration_since(context.admitted_at)),
      human_duration(attempt_started_at.duration_since(context.proxy_started_at)),
      human_duration(context.trace_started_at.elapsed()),
      slot.pending.in_flight_for(slot.generation_id, &slot.dst)
    );
    let result = generation
      .handle
      .channel_open_direct_tcpip_with_diagnostics_cancellable(
        dst.host.to_string(),
        dst.port.into(),
        src.ip().to_string(),
        src.port().into(),
        format!("trace-{}-open-{}", context.trace_id, context.open_id),
        cancel_rx,
      )
      .await;
    let open_elapsed = attempt_started_at.elapsed();
    let result = match result {
      Ok(Some(channel)) => Ok(PendingChannel::new(channel, context.metrics.clone())),
      Ok(None) => {
        if let Some(metric_guard) = metric_guard.as_mut() {
          metric_guard.finish(open_elapsed, ChannelOpenOutcome::Error);
        }
        log::debug!(
          "trace={} {} SSH channel-open #{} cancelled before local russh queue admission for {dst}; no SSH request was sent",
          context.trace_id,
          context.kind.label(),
          context.open_id
        );
        return;
      }
      Err(error) => Err(error),
    };
    #[cfg(feature = "test-fault-injection")]
    if result.is_ok()
      && std::env::var_os("SSH_PROXY_TEST_PANIC_AFTER_CHANNEL_OPEN").is_some()
      && !PANIC_AFTER_CHANNEL_OPEN_INJECTED.swap(true, std::sync::atomic::Ordering::SeqCst)
    {
      panic!("injected panic after successful SSH channel-open confirmation");
    }
    let (result_label, outcome) = match &result {
      Ok(_) => ("confirmed", ChannelOpenOutcome::Confirmed),
      Err(russh::Error::ChannelOpenFailure(_)) => ("rejected", ChannelOpenOutcome::Rejected),
      Err(_) => ("transport-error", ChannelOpenOutcome::Error),
    };
    if let Some(metric_guard) = metric_guard.as_mut() {
      metric_guard.finish(open_elapsed, outcome);
    }
    let log_slow_open = open_elapsed >= Duration::from_millis(500) || !matches!(outcome, ChannelOpenOutcome::Confirmed);
    if log_slow_open && context.kind.records_metrics() {
      log::info!(
        "trace={} {} SSH channel-open #{} {result_label} for {dst} on session #{}; channel_open_elapsed={} connector_total={} request_total={}",
        context.trace_id,
        context.kind.label(),
        context.open_id,
        generation.id,
        human_duration(open_elapsed),
        human_duration(context.proxy_started_at.elapsed()),
        human_duration(context.trace_started_at.elapsed())
      );
    } else {
      log::debug!(
        "trace={} {} SSH channel-open #{} {result_label} for {dst} on session #{} in {}",
        context.trace_id,
        context.kind.label(),
        context.open_id,
        generation.id,
        human_duration(open_elapsed)
      );
    }
    if matches!(&result, Ok(_) | Err(russh::Error::ChannelOpenFailure(_))) {
      // The server did answer (open or refusal), however late: the destination is
      // not stuck any more.
      slot
        .pending
        .mark_answered(slot.generation_id, slot.attempt_id, &slot.dst);
    }
    if let Err(result) = tx.send(result) {
      if context.kind.records_metrics() {
        context.metrics.record_ssh_channel_open_late_response();
      }
      if let Ok(channel) = result {
        log::info!(
          "trace={} {} SSH channel-open #{} for {} was confirmed late after {}; nobody was waiting any more; closing orphan channel",
          context.trace_id,
          context.kind.label(),
          context.open_id,
          slot.dst,
          human_duration(attempt_started_at.elapsed())
        );
        channel.close().await;
      } else {
        log::info!(
          "trace={} {} SSH channel-open #{} for {} received a late rejection/error after caller cancellation/timeout ({})",
          context.trace_id,
          context.kind.label(),
          context.open_id,
          slot.dst,
          human_duration(attempt_started_at.elapsed())
        );
      }
    }
  });

  // Keep ownership of the JoinHandle in a tiny watcher. A panic after russh has
  // accepted CHANNEL_OPEN is not recoverable by merely returning an error: the
  // server may have created a channel whose confirmation can no longer be consumed.
  // Fail closed by disconnecting this exact SSH generation so russh tears down all
  // channels and pending confirmations belonging to it. Ordinary completion and
  // cancellation are deliberately no-ops.
  tokio::spawn(async move {
    let panicked = supervise_open_task(open_task, || async move {
      log::error!(
        "SSH channel-open background task panicked on session #{}; disconnecting session to prevent an orphaned remote channel",
        panic_generation.id
      );
      if let Err(error) = panic_generation
        .handle
        .disconnect(
          russh::Disconnect::ByApplication,
          "sshproxy channel-open task panicked",
          "",
        )
        .await
      {
        log::debug!(
          "could not send fail-closed disconnect for SSH session #{} after channel-open task panic: {error}",
          panic_generation.id
        );
      }
    })
    .await;
    // Publish supervision completion only after the fail-closed action finishes.
    let _ = supervision_tx.send(panicked);
  });

  let mut wait_guard = wait_guard;
  let mut cancel_guard = cancel_guard;
  match timeout_at(deadline, rx).await {
    Err(_) => Err(OpenError::Timeout),
    Ok(Err(_)) => match timeout_at(deadline, supervision_rx).await {
      Ok(Ok(true)) => Err(OpenError::SessionGone(
        "background channel-open task panicked; fail-closed disconnect was requested".to_owned(),
      )),
      Ok(Ok(false)) | Ok(Err(_)) => Err(OpenError::TaskFailed(
        "background channel-open task ended without a result (cancelled or supervision lost)".to_owned(),
      )),
      Err(_) => Err(OpenError::Timeout),
    },
    Ok(Ok(result)) => {
      wait_guard.complete();
      cancel_guard.disarm();
      result
        .map(|channel| channel.take())
        .map_err(classify_channel_open_error)
    }
  }
}

/// Awaits one detached open task and invokes `on_panic` only for an unwind panic.
/// Keeping this separate makes the panic-vs-cancellation contract directly testable.
async fn supervise_open_task<T, F, Fut>(task: tokio::task::JoinHandle<T>, on_panic: F) -> bool
where
  F: FnOnce() -> Fut,
  Fut: Future<Output = ()>,
{
  if let Err(error) = task.await
    && error.is_panic()
  {
    on_panic().await;
    true
  } else {
    false
  }
}

/// `russh::Error::ChannelOpenFailure` means the *SSH server* refused the request on
/// behalf of the destination -- retrying against a different SSH session wouldn't
/// change that. Every other error here (`Disconnect`, `HUP`, `SendError`, the various
/// `*Timeout` variants, a broken `IO`, ...) means *our own session* died out from
/// under this specific attempt, which a fresh session might well fix.
pub(super) fn classify_channel_open_error(e: russh::Error) -> OpenError {
  match e {
    russh::Error::ChannelOpenFailure(failure) => OpenError::Rejected {
      reason: describe_open_failure(&failure),
      failure,
    },
    russh::Error::SendError => OpenError::SessionGone("session closed".to_owned()),
    e => OpenError::SessionGone(e.to_string()),
  }
}

/// Plain-language version of the RFC 4254 §7.2 reason codes, including what usually
/// causes each one -- `ConnectFailed` in particular is what the server reports for
/// every kind of "couldn't reach it" (refused, no route, DNS failure, ...).
pub(super) fn describe_open_failure(failure: &russh::ChannelOpenFailure) -> String {
  use russh::ChannelOpenFailure as F;
  match failure {
    F::ConnectFailed => "destination unreachable or refusing connections (connect failed)".to_owned(),
    F::AdministrativelyProhibited => {
      "forwarding prohibited by the SSH server (check AllowTcpForwarding / PermitOpen)".to_owned()
    }
    F::ResourceShortage => "SSH server is out of resources (too many channels / connections)".to_owned(),
    F::UnknownChannelType => "SSH server does not support direct-tcpip forwarding".to_owned(),
    F::Other { code, reason } => format!("rejected with code {code}: {reason}"),
  }
}

#[cfg(test)]
#[path = "../tests/ssh_connector/channel.rs"]
mod tests;

#[cfg(test)]
mod channel_open_kind_tests {
  use super::ChannelOpenKind;

  #[test]
  fn health_probes_do_not_pollute_proxy_channel_open_metrics() {
    assert!(ChannelOpenKind::Proxy.records_metrics());
    assert!(!ChannelOpenKind::HealthProbe.records_metrics());
    assert_eq!(ChannelOpenKind::HealthProbe.label(), "health probe");
  }
}
