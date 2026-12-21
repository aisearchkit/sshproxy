use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Buf;
use http_body::{Body as HttpBody, Frame, SizeHint};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio::time::Instant;

/// Tracks when the request body has been consumed and the corresponding upstream
/// write has been flushed. This avoids starting the response deadline merely because
/// Hyper buffered the final body frame internally.
pub(super) struct RequestProgress {
  body_complete: AtomicBool,
  write_flushed: AtomicBool,
  completed: Mutex<Option<oneshot::Sender<Instant>>>,
}

impl RequestProgress {
  pub(super) fn new(completed: oneshot::Sender<Instant>) -> Self {
    Self {
      body_complete: AtomicBool::new(false),
      write_flushed: AtomicBool::new(false),
      completed: Mutex::new(Some(completed)),
    }
  }

  fn body_frame_polled(&self) {
    self.write_flushed.store(false, Ordering::Release);
  }

  fn body_stream_complete(&self) {
    self.body_complete.store(true, Ordering::Release);
    self.maybe_complete();
  }

  fn write_flushed(&self) {
    self.write_flushed.store(true, Ordering::Release);
    self.maybe_complete();
  }

  fn maybe_complete(&self) {
    if self.body_complete.load(Ordering::Acquire)
      && self.write_flushed.load(Ordering::Acquire)
      && let Some(completed) = self.completed.lock().unwrap().take()
    {
      let _ = completed.send(Instant::now());
    }
  }
}

/// Observes the upstream HTTP client's flush after the request body stream ends.
pub(super) struct FlushSignalIo<T> {
  inner: Pin<Box<T>>,
  progress: Arc<RequestProgress>,
  trace_id: u64,
  tx_sequence: AtomicU32,
  rx_sequence: AtomicU32,
}

impl<T> FlushSignalIo<T> {
  pub(super) fn new(inner: T, progress: Arc<RequestProgress>, trace_id: u64) -> Self {
    Self {
      inner: Box::pin(inner),
      progress,
      trace_id,
      tx_sequence: AtomicU32::new(0),
      rx_sequence: AtomicU32::new(0),
    }
  }
}

impl<T: AsyncRead> AsyncRead for FlushSignalIo<T> {
  fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    let before = buf.filled().len();
    match this.inner.as_mut().poll_read(cx, buf) {
      Poll::Ready(Ok(())) => {
        let filled = buf.filled();
        let payload = &filled[before..];
        if !payload.is_empty() {
          let sequence = this.rx_sequence.fetch_add(payload.len() as u32, Ordering::Relaxed);
          crate::capture::record(
            this.trace_id,
            crate::capture::Direction::UpstreamToClient,
            sequence,
            payload,
          );
        }
        Poll::Ready(Ok(()))
      }
      other => other,
    }
  }
}

impl<T: AsyncWrite> AsyncWrite for FlushSignalIo<T> {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    let this = self.get_mut();
    match this.inner.as_mut().poll_write(cx, buf) {
      Poll::Ready(Ok(written)) => {
        if written > 0 {
          let sequence = this.tx_sequence.fetch_add(written as u32, Ordering::Relaxed);
          crate::capture::record(
            this.trace_id,
            crate::capture::Direction::ClientToUpstream,
            sequence,
            &buf[..written],
          );
        }
        Poll::Ready(Ok(written))
      }
      other => other,
    }
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    match this.inner.as_mut().poll_flush(cx) {
      Poll::Ready(Ok(())) => {
        this.progress.write_flushed();
        Poll::Ready(Ok(()))
      }
      other => other,
    }
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.get_mut().inner.as_mut().poll_shutdown(cx)
  }
}

/// Wraps an incoming request body without buffering it; the shared progress tracker
/// is completed only after the final frame has been consumed and the upstream writer
/// has flushed it.
pub(super) struct BodyCompletion<B> {
  inner: Pin<Box<B>>,
  progress: Arc<RequestProgress>,
  expected_body_bytes: Option<u64>,
  observed_body_bytes: u64,
}

impl<B: HttpBody> BodyCompletion<B> {
  pub(super) fn new(inner: B, progress: Arc<RequestProgress>) -> Self {
    let expected_body_bytes = inner.size_hint().exact();
    if expected_body_bytes == Some(0) {
      // Hyper may consider a known-empty body complete without polling it for None.
      // The request headers still need a successful upstream flush before the send
      // phase is considered complete.
      progress.body_stream_complete();
    }
    Self {
      inner: Box::pin(inner),
      progress,
      expected_body_bytes,
      observed_body_bytes: 0,
    }
  }
}

impl<B> HttpBody for BodyCompletion<B>
where
  B: HttpBody,
{
  type Data = B::Data;
  type Error = B::Error;

  fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let this = self.get_mut();
    match this.inner.as_mut().poll_frame(cx) {
      Poll::Ready(Some(Ok(frame))) => {
        this.progress.body_frame_polled();
        if let Some(expected) = this.expected_body_bytes
          && let Some(data) = frame.data_ref()
        {
          this.observed_body_bytes = this.observed_body_bytes.saturating_add(data.remaining() as u64);
          if this.observed_body_bytes >= expected {
            // For a fixed-length HTTP/1 body, Hyper can stop polling once the
            // declared byte count has been emitted and never ask for a final None.
            // The transport flush signal below still gates completion, ensuring
            // these bytes have actually been written and flushed upstream.
            this.progress.body_stream_complete();
          }
        }
        Poll::Ready(Some(Ok(frame)))
      }
      Poll::Ready(None) => {
        this.progress.body_stream_complete();
        Poll::Ready(None)
      }
      other => other,
    }
  }

  fn is_end_stream(&self) -> bool {
    self.progress.body_complete.load(Ordering::Acquire)
  }

  fn size_hint(&self) -> SizeHint {
    self.inner.as_ref().get_ref().size_hint()
  }
}

/// Cancels the detached upstream HTTP connection driver unless ownership is
/// deliberately transferred to the response body. This covers handler cancellation
/// as well as every early-return path after the driver has been spawned.
pub(super) struct UpstreamTaskGuard {
  abort: Option<AbortHandle>,
}

impl UpstreamTaskGuard {
  pub(super) fn new(abort: AbortHandle) -> Self {
    Self { abort: Some(abort) }
  }

  pub(super) fn into_abort_handle(mut self) -> AbortHandle {
    self.abort.take().expect("upstream task guard must be armed")
  }
}

impl Drop for UpstreamTaskGuard {
  fn drop(&mut self) {
    if let Some(abort) = self.abort.take() {
      abort.abort();
    }
  }
}

/// Records the streamed upstream response lifecycle and keeps its connection
/// driver alive until the body ends. Dropping an unfinished body aborts the
/// driver instead of leaving an orphaned task and SSH channel behind.
pub(super) struct ResponseBody<B> {
  inner: Pin<Box<B>>,
  abort: Option<AbortHandle>,
  trace_id: u64,
  conn_nr: u64,
  destination: String,
  status: u16,
  started_at: Instant,
  request_started_at: Instant,
  data_bytes: u64,
  terminal: bool,
}

impl<B: HttpBody> ResponseBody<B> {
  #[allow(clippy::too_many_arguments)]
  pub(super) fn new(
    inner: B,
    abort: AbortHandle,
    trace_id: u64,
    conn_nr: u64,
    destination: String,
    status: u16,
    request_started_at: Instant,
  ) -> Self {
    let started_at = Instant::now();
    let terminal = inner.is_end_stream();
    if terminal {
      log::trace!(
        "trace={} #{} http_forward upstream response body stream completed for {}; status={}; body_bytes=0; body_elapsed=0ms; response_total_elapsed={}",
        trace_id,
        conn_nr,
        destination,
        status,
        crate::log_throttle::human_duration(request_started_at.elapsed())
      );
    }
    Self {
      inner: Box::pin(inner),
      // Even an empty response body must retain the guard: an early upstream
      // response can arrive while the request upload driver is still active.
      // Dropping the response then still needs to abort that driver.
      abort: Some(abort),
      trace_id,
      conn_nr,
      destination,
      status,
      started_at,
      request_started_at,
      data_bytes: 0,
      terminal,
    }
  }

  fn log_completed(&mut self) {
    if self.terminal {
      return;
    }
    self.terminal = true;
    log::trace!(
      "trace={} #{} http_forward upstream response body stream completed for {}; status={}; body_bytes={}; body_elapsed={}; response_total_elapsed={}",
      self.trace_id,
      self.conn_nr,
      self.destination,
      self.status,
      self.data_bytes,
      crate::log_throttle::human_duration(self.started_at.elapsed()),
      crate::log_throttle::human_duration(self.request_started_at.elapsed())
    );
    // The upstream connection driver has reached the end of the response body.
    self.abort.take();
  }
}

impl<B> HttpBody for ResponseBody<B>
where
  B: HttpBody,
  B::Error: std::fmt::Debug,
{
  type Data = B::Data;
  type Error = B::Error;

  fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let this = self.get_mut();
    let result = this.inner.as_mut().poll_frame(cx);
    match &result {
      Poll::Ready(Some(Ok(frame))) => {
        if let Some(data) = frame.data_ref() {
          this.data_bytes = this.data_bytes.saturating_add(data.remaining() as u64);
        }
        // Some framed bodies (notably fixed Content-Length responses) become
        // complete immediately after their final data frame and are not polled
        // again for a separate `None` notification.
        if this.inner.as_ref().get_ref().is_end_stream() {
          this.log_completed();
        }
      }
      Poll::Ready(Some(Err(error))) => {
        this.terminal = true;
        log::warn!(
          "trace={} #{} http_forward upstream response body stream failed for {}; status={}; body_bytes={}; body_elapsed={}; response_total_elapsed={}; error={error:?}",
          this.trace_id,
          this.conn_nr,
          this.destination,
          this.status,
          this.data_bytes,
          crate::log_throttle::human_duration(this.started_at.elapsed()),
          crate::log_throttle::human_duration(this.request_started_at.elapsed())
        );
      }
      Poll::Ready(None) => this.log_completed(),
      Poll::Pending => {}
    }
    result
  }

  fn is_end_stream(&self) -> bool {
    self.inner.as_ref().get_ref().is_end_stream()
  }

  fn size_hint(&self) -> SizeHint {
    self.inner.as_ref().get_ref().size_hint()
  }
}

impl<B> Drop for ResponseBody<B> {
  fn drop(&mut self) {
    if !self.terminal {
      log::debug!(
        "trace={} #{} http_forward upstream response body stream dropped before end for {}; status={}; body_bytes={}; body_elapsed={}; response_total_elapsed={}",
        self.trace_id,
        self.conn_nr,
        self.destination,
        self.status,
        self.data_bytes,
        crate::log_throttle::human_duration(self.started_at.elapsed()),
        crate::log_throttle::human_duration(self.request_started_at.elapsed())
      );
    }
    if let Some(abort) = self.abort.take() {
      abort.abort();
    }
  }
}
