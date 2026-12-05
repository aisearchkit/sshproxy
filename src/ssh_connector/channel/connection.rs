use std::future::Future;
use std::io;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ouroboros::self_referencing;
use russh::{ChannelReadHalf, ChannelWriteHalf};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;

use super::super::SessionState;
use crate::async_close::{AsyncClose, PeerEofKind};
use crate::connector;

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
  peer_eof: Arc<AtomicU8>,
}

impl ChannelConn {
  pub(in crate::ssh_connector) fn new(
    invalidated_rx: watch::Receiver<SessionState>,
    channel: russh::Channel<russh::client::Msg>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
  ) -> ChannelConn {
    let (read_half, write_half) = channel.split();
    let writer = Box::pin(write_half.make_writer());
    let peer_eof = Arc::new(AtomicU8::new(0));
    let reader_eof = Arc::clone(&peer_eof);
    ChannelConn {
      invalidated_rx,
      reader: ChannelReaderBuilder {
        channel: read_half,
        reader_builder: |channel: &mut ChannelReadHalf| Box::pin(channel.make_reader_with_eof_signal(reader_eof)),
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
      peer_eof,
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
  fn peer_eof_kind(&self) -> Option<PeerEofKind> {
    match self.peer_eof.load(Ordering::Acquire) {
      1 => Some(PeerEofKind::SshChannelEof),
      2 => Some(PeerEofKind::SshChannelClose),
      _ => None,
    }
  }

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
