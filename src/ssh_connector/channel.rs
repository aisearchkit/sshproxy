use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ouroboros::self_referencing;
use russh::{ChannelReadHalf, ChannelWriteHalf};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

#[cfg(feature = "test-fault-injection")]
static PANIC_AFTER_CHANNEL_OPEN_INJECTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

use crate::async_close::AsyncClose;
use crate::connector;
use crate::inet_addr::InetAddr;
use crate::log_throttle::human_duration;
use crate::metrics::ChannelOpenOutcome;

use super::pending::{OpenSlot, PendingOpenWaitGuard};
use super::{HandleGeneration, SessionState};

type ConnResult = Result<PendingChannel<russh::Channel<russh::client::Msg>>, russh::Error>;

/// Owns a newly confirmed channel until the waiting connector future explicitly
/// accepts it. A oneshot send can succeed just before its receiver is dropped; plain
/// `russh::Channel` has no close-on-drop behavior, so this guard closes that otherwise
/// orphaned channel when the buffered result is discarded during cancellation.
struct PendingChannel<T> {
  value: Option<T>,
  cleanup: fn(T),
}

impl<T> PendingChannel<T> {
  fn with_cleanup(value: T, cleanup: fn(T)) -> Self {
    Self {
      value: Some(value),
      cleanup,
    }
  }

  fn take(mut self) -> T {
    self.value.take().expect("pending channel is present until accepted")
  }
}

impl PendingChannel<russh::Channel<russh::client::Msg>> {
  fn new(channel: russh::Channel<russh::client::Msg>) -> Self {
    Self::with_cleanup(channel, close_channel_on_drop)
  }

  async fn close(mut self) {
    if let Some(channel) = self.value.take() {
      let _ = tokio::time::timeout(Duration::from_secs(3), channel.close()).await;
    }
  }
}

impl<T> Drop for PendingChannel<T> {
  fn drop(&mut self) {
    if let Some(value) = self.value.take() {
      (self.cleanup)(value);
    }
  }
}

fn close_channel_on_drop(channel: russh::Channel<russh::client::Msg>) {
  if let Ok(runtime) = tokio::runtime::Handle::try_current() {
    runtime.spawn(async move {
      let _ = tokio::time::timeout(Duration::from_secs(3), channel.close()).await;
    });
  }
}

/// How a single `direct-tcpip` channel-open attempt failed.
pub(super) enum OpenError {
  /// The SSH server answered and refused (human-readable reason).
  Rejected(String),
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

pub(super) struct OpenContext {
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
    let mut metric_guard = ChannelOpenMetricGuard::new(context.metrics.clone());
    log::debug!(
      "trace={} SSH channel-open #{} attempt started for {dst} on session #{}; admitted_for={} connector_elapsed={} request_elapsed={}; same-destination in-flight={}",
      context.trace_id,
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
      Ok(Some(channel)) => Ok(PendingChannel::new(channel)),
      Ok(None) => {
        metric_guard.finish(open_elapsed, ChannelOpenOutcome::Error);
        log::debug!(
          "trace={} SSH channel-open #{} cancelled before local russh queue admission for {dst}; no SSH request was sent",
          context.trace_id,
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
    metric_guard.finish(open_elapsed, outcome);
    let log_slow_open = open_elapsed >= Duration::from_millis(500) || !matches!(outcome, ChannelOpenOutcome::Confirmed);
    if log_slow_open {
      log::info!(
        "trace={} SSH channel-open #{} {result_label} for {dst} on session #{}; channel_open_elapsed={} connector_total={} request_total={}",
        context.trace_id,
        context.open_id,
        generation.id,
        human_duration(open_elapsed),
        human_duration(context.proxy_started_at.elapsed()),
        human_duration(context.trace_started_at.elapsed())
      );
    } else {
      log::debug!(
        "trace={} SSH channel-open #{} confirmed for {dst} on session #{} in {}",
        context.trace_id,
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
      context.metrics.record_ssh_channel_open_late_response();
      if let Ok(channel) = result {
        log::info!(
          "trace={} SSH channel-open #{} for {} was confirmed late after {}; nobody was waiting any more; closing orphan channel",
          context.trace_id,
          context.open_id,
          slot.dst,
          human_duration(attempt_started_at.elapsed())
        );
        channel.close().await;
      } else {
        log::info!(
          "trace={} SSH channel-open #{} for {} received a late rejection/error after caller cancellation/timeout ({})",
          context.trace_id,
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
    russh::Error::ChannelOpenFailure(failure) => OpenError::Rejected(describe_open_failure(&failure)),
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

#[self_referencing]
struct ChannelReader {
  channel: ChannelReadHalf,
  #[borrows(mut channel)]
  #[covariant]
  reader: Pin<Box<dyn AsyncRead + Send + 'this>>,
}

#[self_referencing]
struct ChannelCloser {
  write_half: ChannelWriteHalf<russh::client::Msg>,
  #[borrows(mut write_half)]
  #[covariant]
  future: Pin<Box<dyn Future<Output = Result<(), russh::Error>> + Send + 'this>>,
}

impl Future for ChannelCloser {
  type Output = Result<(), russh::Error>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.with_future_mut(|future| future.as_mut().poll(cx))
  }
}

pub struct ChannelConn {
  invalidated_rx: watch::Receiver<SessionState>,
  reader: ChannelReader,
  closer: Option<ChannelCloser>,
  writer: Pin<Box<dyn AsyncWrite + Send>>,
  /// Where to account the payload bytes passing through (sent / received).
  metrics: Option<Arc<crate::metrics::Metrics>>,
}

impl ChannelConn {
  pub(super) fn new(
    invalidated_rx: watch::Receiver<SessionState>,
    channel: russh::Channel<russh::client::Msg>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
  ) -> ChannelConn {
    let (read_half, write_half) = channel.split();
    let writer = Box::pin(write_half.make_writer());
    ChannelConn {
      invalidated_rx,
      reader: ChannelReaderBuilder {
        channel: read_half,
        reader_builder: |channel: &mut ChannelReadHalf| Box::pin(channel.make_reader()),
      }
      .build(),
      closer: Option::Some(
        ChannelCloserBuilder {
          write_half,
          future_builder: |write_half: &mut ChannelWriteHalf<russh::client::Msg>| Box::pin(write_half.close()),
        }
        .build(),
      ),
      writer,
      metrics,
    }
  }

  /// Non-blocking check: has this connection's SSH session already been marked dead?
  fn already_invalidated(&self) -> bool {
    *self.invalidated_rx.borrow() != SessionState::Alive
  }

  /// Polls (without storing anything across calls) whether the underlying SSH
  /// session has *just now* become invalid. Because `watch::Receiver::changed()`
  /// borrows `&mut self`, we build and poll it fresh on the stack every call via
  /// `std::pin::pin!` instead of keeping a self-referential future around --
  /// `changed()` still registers our waker with the channel before returning
  /// `Pending`, so we get woken up the moment `invalidated_tx.send(..)` fires.
  fn check_invalidated(&mut self) -> io::Result<()> {
    if self.already_invalidated() {
      return Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        connector::SshSessionInvalidated,
      ));
    }
    Ok(())
  }

  /// Registers `cx`'s waker to be woken when the session is invalidated. Only needed
  /// when the operation about to be returned is `Pending` (otherwise the caller is
  /// polled again anyway), which keeps this off the hot path of a busy transfer.
  fn watch_invalidated(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
    let mut changed = std::pin::pin!(self.invalidated_rx.changed());
    match changed.as_mut().poll(cx) {
      Poll::Ready(_) => Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        connector::SshSessionInvalidated,
      )),
      Poll::Pending => Ok(()),
    }
  }
}

impl Drop for ChannelConn {
  fn drop(&mut self) {
    if let Some(closer) = self.closer.take()
      && let Ok(runtime) = tokio::runtime::Handle::try_current()
    {
      runtime.spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(3), closer).await;
      });
    }
  }
}

impl AsyncClose for ChannelConn {
  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    if conn.already_invalidated() {
      conn.closer = Option::None;
      return Poll::Ready(Result::Ok(()));
    }
    let result = if let Some(closer) = &mut conn.closer {
      ready!(closer.with_future_mut(|future| future.as_mut().poll(cx)))
    } else {
      return Poll::Ready(Ok(()));
    };
    conn.closer = Option::None;
    Poll::Ready(result.map_err(io::Error::other))
  }
}

impl AsyncRead for ChannelConn {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    let before = buf.filled().len();
    match conn.reader.with_reader_mut(|reader| reader.as_mut().poll_read(cx, buf)) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => {
        if let (Poll::Ready(Ok(())), Some(metrics)) = (&ready, &conn.metrics) {
          metrics.record_rx(buf.filled().len() - before);
        }
        ready
      }
    }
  }
}

impl AsyncWrite for ChannelConn {
  fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_write(cx, buf) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => {
        if let (Poll::Ready(Ok(n)), Some(metrics)) = (&ready, &conn.metrics) {
          metrics.record_tx(*n);
        }
        ready
      }
    }
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_flush(cx) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_shutdown(cx) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }
}

#[cfg(test)]
mod pending_channel_tests {
  use std::sync::atomic::{AtomicUsize, Ordering};

  use super::PendingChannel;

  static CLEANUPS: AtomicUsize = AtomicUsize::new(0);

  struct FakeChannel;

  fn cleanup_fake_channel(_: FakeChannel) {
    CLEANUPS.fetch_add(1, Ordering::SeqCst);
  }

  #[tokio::test]
  async fn oneshot_handoff_cleans_up_only_when_the_caller_does_not_claim_the_channel() {
    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(FakeChannel, cleanup_fake_channel))
        .is_ok()
    );

    // The send succeeded, but the caller disconnected before polling the receiver.
    // Dropping the buffered value must still execute its channel cleanup action.
    drop(rx);
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 1);

    CLEANUPS.store(0, Ordering::SeqCst);
    let (tx, rx) = tokio::sync::oneshot::channel();
    assert!(
      tx.send(PendingChannel::with_cleanup(FakeChannel, cleanup_fake_channel))
        .is_ok()
    );
    let pending = rx.await.expect("channel result should arrive");
    let _channel = pending.take();
    assert_eq!(CLEANUPS.load(Ordering::SeqCst), 0);
  }
}

#[cfg(test)]
mod open_task_supervision_tests {
  use super::*;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[tokio::test]
  async fn panic_triggers_fail_closed_callback_exactly_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(async { panic!("injected channel-open task panic") });
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn normal_completion_does_not_trigger_fail_closed_callback() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(async { 42_u8 });
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(!panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn panic_completion_is_not_reported_until_fail_closed_action_finishes() {
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async { panic!("injected channel-open task panic") });
    let watcher = tokio::spawn(async move {
      supervise_open_task(task, || async {
        tokio::task::yield_now().await;
        let _ = done_tx.send(());
      })
      .await
    });

    done_rx.await.expect("fail-closed callback must run before completion");
    assert!(watcher.await.unwrap());
  }

  #[tokio::test]
  async fn task_cancellation_does_not_trigger_fail_closed_callback() {
    let calls = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let observed = calls.clone();

    let panicked = supervise_open_task(task, || async move {
      observed.fetch_add(1, Ordering::SeqCst);
    })
    .await;

    assert!(!panicked);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }
}
