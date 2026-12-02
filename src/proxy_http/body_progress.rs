use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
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
}

impl<T> FlushSignalIo<T> {
  pub(super) fn new(inner: T, progress: Arc<RequestProgress>) -> Self {
    Self {
      inner: Box::pin(inner),
      progress,
    }
  }
}

impl<T: AsyncRead> AsyncRead for FlushSignalIo<T> {
  fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
    self.get_mut().inner.as_mut().poll_read(cx, buf)
  }
}

impl<T: AsyncWrite> AsyncWrite for FlushSignalIo<T> {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    self.get_mut().inner.as_mut().poll_write(cx, buf)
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

/// Keeps the upstream connection driver alive for the lifetime of a streamed
/// response. If the downstream abandons the body, dropping this wrapper aborts the
/// driver instead of leaving an orphaned task and SSH channel behind.
pub(super) struct AbortOnDropBody<B> {
  inner: Pin<Box<B>>,
  abort: Option<AbortHandle>,
}

impl<B> AbortOnDropBody<B> {
  pub(super) fn new(inner: B, abort: AbortHandle) -> Self {
    Self {
      inner: Box::pin(inner),
      abort: Some(abort),
    }
  }
}

impl<B> HttpBody for AbortOnDropBody<B>
where
  B: HttpBody,
{
  type Data = B::Data;
  type Error = B::Error;

  fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let this = self.get_mut();
    let result = this.inner.as_mut().poll_frame(cx);
    if matches!(result, Poll::Ready(None)) {
      // The upstream connection driver has reached the end of the response body.
      this.abort.take();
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

impl<B> Drop for AbortOnDropBody<B> {
  fn drop(&mut self) {
    if let Some(abort) = self.abort.take() {
      abort.abort();
    }
  }
}
