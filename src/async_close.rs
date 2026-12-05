//! `AsyncClose`: an `AsyncWrite`-shaped trait for "cleanly tear down this connection",
//! separate from `poll_shutdown` because closing a russh channel is its own distinct
//! operation, not just half-closing the write side.

use std::future::poll_fn;
use std::io;
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Why the peer-facing read side of an SSH-backed stream reached EOF.
///
/// This is diagnostic sideband state: it does not change the `AsyncRead` contract
/// or the ordering/draining of channel data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerEofKind {
  SshChannelEof,
  SshChannelClose,
}

pub trait AsyncClose {
  fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

  /// Returns the SSH peer's EOF/close message when the implementation can
  /// distinguish it. `None` means the stream does not expose protocol-level detail.
  fn peer_eof_kind(&self) -> Option<PeerEofKind> {
    None
  }
}

impl<P> AsyncClose for Pin<P>
where
  P: DerefMut,
  P::Target: AsyncClose,
{
  fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.as_deref_mut().poll_close(cx)
  }

  fn peer_eof_kind(&self) -> Option<PeerEofKind> {
    self.as_ref().get_ref().peer_eof_kind()
  }
}

fn close_inner<C: AsyncClose + Unpin + ?Sized>(c: &mut C, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
  let mut c = Pin::new(c);
  c.as_mut().poll_close(cx)
}

pub async fn close<C: AsyncClose + Unpin + ?Sized>(c: &mut C) -> io::Result<()> {
  poll_fn(|cx| close_inner(c, cx)).await
}

/// Bound the lifetime of an SSH channel close handshake. A peer that stops answering
/// channel-close messages must not retain a client task, semaphore permit, or metrics
/// gauge indefinitely.
pub async fn close_with_timeout<C: AsyncClose + Unpin + ?Sized>(
  c: &mut C,
  timeout: std::time::Duration,
) -> io::Result<()> {
  match tokio::time::timeout(timeout, close(c)).await {
    Ok(result) => result,
    Err(_) => Err(io::Error::new(
      io::ErrorKind::TimedOut,
      "timed out waiting for SSH channel close",
    )),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::task::{Context, Poll};
  use tokio::io::{AsyncWrite, DuplexStream};

  impl AsyncClose for DuplexStream {
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
      self.as_mut().poll_shutdown(cx)
    }
  }

  struct ReportsPeerEof;

  impl AsyncClose for ReportsPeerEof {
    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
      Poll::Ready(Ok(()))
    }

    fn peer_eof_kind(&self) -> Option<PeerEofKind> {
      Some(PeerEofKind::SshChannelClose)
    }
  }

  #[test]
  fn pin_wrapper_preserves_peer_eof_diagnostics() {
    let connection = Box::pin(ReportsPeerEof);
    assert_eq!(connection.peer_eof_kind(), Some(PeerEofKind::SshChannelClose));
  }

  struct NeverClose;

  impl AsyncClose for NeverClose {
    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
      Poll::Pending
    }
  }

  #[tokio::test]
  async fn close_timeout_bounds_a_peer_that_never_acknowledges_close() {
    let mut stream = NeverClose;
    let error = close_with_timeout(&mut stream, std::time::Duration::from_millis(10))
      .await
      .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
  }
}
