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
  /// Persistent, independent waiters are required for read and write: polling
  /// `Receiver::changed()` through a temporary future loses its notification, and
  /// sharing one waiter would let concurrent read/write polls replace its waker.
  invalidated_read: Pin<Box<dyn Future<Output = Result<(), watch::error::RecvError>> + Send>>,
  invalidated_write: Pin<Box<dyn Future<Output = Result<(), watch::error::RecvError>> + Send>>,
  reader: ChannelReader,
  closer: Option<ChannelCloser>,
  writer: Pin<Box<dyn AsyncWrite + Send>>,
  /// Where to account the payload bytes passing through (sent / received).
  metrics: Option<Arc<crate::metrics::Metrics>>,
  peer_eof: Arc<AtomicU8>,
  close_started: bool,
}

impl ChannelConn {
  pub(crate) fn new(
    invalidated_rx: watch::Receiver<SessionState>,
    channel: russh::Channel<russh::client::Msg>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
  ) -> ChannelConn {
    let (read_half, write_half) = channel.split();
    let writer = Box::pin(write_half.make_writer());
    let mut invalidated_read = invalidated_rx.clone();
    let invalidated_read = Box::pin(async move { invalidated_read.changed().await });
    let mut invalidated_write = invalidated_rx.clone();
    let invalidated_write = Box::pin(async move { invalidated_write.changed().await });
    let peer_eof = Arc::new(AtomicU8::new(0));
    let reader_eof = Arc::clone(&peer_eof);
    ChannelConn {
      invalidated_rx,
      invalidated_read,
      invalidated_write,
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
      close_started: false,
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
  fn watch_invalidated(
    waiter: &mut Pin<Box<dyn Future<Output = Result<(), watch::error::RecvError>> + Send>>,
    cx: &mut Context<'_>,
  ) -> io::Result<()> {
    match waiter.as_mut().poll(cx) {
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
    if let Some(closer) = self.closer.take() {
      if let Some(metrics) = self.metrics.take() {
        let already_started = self.close_started;
        metrics.spawn_channel_close(async move { closer.await.map_err(|_| ()) }, already_started);
      } else if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(async move {
          let _ = tokio::time::timeout(Duration::from_secs(3), closer).await;
        });
      }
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
    if !conn.close_started {
      conn.close_started = true;
      if let Some(metrics) = &conn.metrics {
        metrics.record_channel_close_started();
      }
    }
    if conn.already_invalidated() {
      conn.closer = Option::None;
      if let Some(metrics) = &conn.metrics {
        // The session is already gone, so there is no SSH close handshake to
        // acknowledge. Record the local cleanup as an unsuccessful handshake.
        metrics.record_channel_close_finished(Err(()));
      }
      return Poll::Ready(Result::Ok(()));
    }
    let result = if let Some(closer) = &mut conn.closer {
      ready!(closer.with_future_mut(|future| future.as_mut().poll(cx)))
    } else {
      return Poll::Ready(Ok(()));
    };
    conn.closer = Option::None;
    if let Some(metrics) = &conn.metrics {
      metrics.record_channel_close_finished(result.as_ref().map(|_| ()).map_err(|_| ()));
    }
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
    let before = buf.filled().len();
    match conn.reader.with_reader_mut(|reader| reader.as_mut().poll_read(cx, buf)) {
      Poll::Pending => {
        Self::watch_invalidated(&mut conn.invalidated_read, cx).map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending)
      }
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
      Poll::Pending => Self::watch_invalidated(&mut conn.invalidated_write, cx)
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
      Poll::Pending => Self::watch_invalidated(&mut conn.invalidated_write, cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_shutdown(cx) {
      Poll::Pending => Self::watch_invalidated(&mut conn.invalidated_write, cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }
}

#[cfg(test)]
mod integration_tests {
  use super::*;
  use crate::async_close::PeerEofKind;
  use crate::ssh_connector::session::SessionState;
  use russh::keys::PrivateKeyWithHashAlg;
  use russh::keys::ssh_key::PrivateKey;
  use russh::{Channel, server};
  use std::sync::Arc;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  use tokio::net::TcpListener;
  use tokio::sync::{mpsc, watch};

  struct TestClientHandler;

  impl russh::client::Handler for TestClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
      &mut self,
      _server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
      Ok(true)
    }
  }

  struct TestServerHandler {
    channels: mpsc::UnboundedSender<Channel<server::Msg>>,
  }

  impl server::Handler for TestServerHandler {
    type Error = russh::Error;

    async fn auth_publickey(
      &mut self,
      _user: &str,
      _key: server::VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
      Ok(server::Auth::Accept)
    }

    async fn channel_open_direct_tcpip(
      &mut self,
      channel: Channel<server::Msg>,
      _host_to_connect: &str,
      _port_to_connect: u32,
      _originator_address: &str,
      _originator_port: u32,
      reply: server::ChannelOpenHandle,
      _session: &mut server::Session,
    ) -> Result<(), Self::Error> {
      reply.accept().await;
      self.channels.send(channel).map_err(|_| russh::Error::SendError)?;
      Ok(())
    }
  }

  async fn mock_ssh_channel_parts() -> (
    russh::Channel<russh::client::Msg>,
    Channel<server::Msg>,
    watch::Sender<SessionState>,
    tokio::task::JoinHandle<()>,
  ) {
    let server_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
    let client_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
    let mut server_config = server::Config {
      inactivity_timeout: None,
      auth_rejection_time: Duration::ZERO,
      ..server::Config::default()
    };
    server_config.keys.push(server_key);
    let server_config = Arc::new(server_config);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (channels_tx, mut channels_rx) = mpsc::unbounded_channel();
    let server_task = tokio::spawn(async move {
      let (socket, _) = listener.accept().await.unwrap();
      server::run_stream(server_config, socket, TestServerHandler { channels: channels_tx })
        .await
        .unwrap()
        .await
        .unwrap();
    });

    let client_config = russh::client::Config {
      inactivity_timeout: None,
      ..russh::client::Config::default()
    };
    let mut handle = russh::client::connect(Arc::new(client_config), address, TestClientHandler)
      .await
      .unwrap();
    let authenticated = handle
      .authenticate_publickey("test-user", PrivateKeyWithHashAlg::new(Arc::new(client_key), None))
      .await
      .unwrap();
    assert!(authenticated.success());

    let channel = handle
      .channel_open_direct_tcpip("mock.destination", 443, "127.0.0.1", 12345)
      .await
      .unwrap();
    let server_channel = tokio::time::timeout(Duration::from_secs(5), channels_rx.recv())
      .await
      .unwrap()
      .unwrap();
    let (invalidated_tx, _) = watch::channel(SessionState::Alive);
    (channel, server_channel, invalidated_tx, server_task)
  }

  async fn mock_ssh_channel() -> (
    ChannelConn,
    Channel<server::Msg>,
    watch::Sender<SessionState>,
    tokio::task::JoinHandle<()>,
  ) {
    let (channel, server_channel, invalidated_tx, server_task) = mock_ssh_channel_parts().await;
    let connection = ChannelConn::new(invalidated_tx.subscribe(), channel, None);
    (connection, server_channel, invalidated_tx, server_task)
  }

  #[tokio::test]
  #[ignore = "standalone release-mode real-russh ChannelConn allocation benchmark"]
  async fn benchmark_channel_connection_allocation() {
    const CHANNELS: usize = 24;
    let mut raw = Vec::with_capacity(CHANNELS);
    let mut server_tasks = Vec::with_capacity(CHANNELS);
    let mut invalidation = Vec::with_capacity(CHANNELS);
    for _ in 0..CHANNELS {
      let (channel, server_channel, invalidated_tx, server_task) = mock_ssh_channel_parts().await;
      raw.push(channel);
      invalidation.push(invalidated_tx);
      drop(server_channel);
      server_tasks.push(server_task);
    }
    let metrics = crate::metrics::Metrics::new();
    let started = std::time::Instant::now();
    let connections: Vec<_> = raw
      .into_iter()
      .zip(invalidation.iter())
      .map(|(channel, invalidated)| ChannelConn::new(invalidated.subscribe(), channel, Some(metrics.clone())))
      .collect();
    let elapsed = started.elapsed();
    eprintln!(
      "ChannelConn allocation benchmark: channels={CHANNELS} elapsed={elapsed:?} ns/channel={:.1}",
      elapsed.as_nanos() as f64 / CHANNELS as f64,
    );
    drop(connections);
    assert!(metrics.wait_for_channel_closes().await);
    for task in server_tasks {
      task.abort();
    }
  }

  #[tokio::test]
  async fn real_russh_channel_eof_preserves_reverse_upload_direction() {
    let (mut connection, server_channel, _invalidated_tx, server_task) = mock_ssh_channel().await;
    let mut remote = server_channel.into_stream();

    remote.write_all(b"mock-upstream-response").await.unwrap();
    remote.shutdown().await.unwrap();

    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), connection.read_to_end(&mut response))
      .await
      .expect("SSH Channel EOF must reach ChannelConn")
      .unwrap();
    assert_eq!(response, b"mock-upstream-response");
    assert_eq!(connection.peer_eof_kind(), Some(PeerEofKind::SshChannelEof));

    // A peer EOF is only a half-close. The client must still be able to send
    // request bytes on the same SSH channel after observing that EOF.
    let payload: Vec<u8> = (0..256 * 1024).map(|n| ((n * 19 + 7) % 251) as u8).collect();
    connection.write_all(&payload).await.unwrap();
    connection.shutdown().await.unwrap();

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), remote.read_to_end(&mut received))
      .await
      .expect("remote side must continue receiving after sending SSH EOF")
      .unwrap();
    assert_eq!(received, payload);

    drop(connection);
    server_task.abort();
  }

  #[tokio::test]
  async fn session_invalidation_interrupts_a_pending_channel_read() {
    let (mut connection, _server_channel, invalidated_tx, server_task) = mock_ssh_channel().await;
    let read_task = tokio::spawn(async move {
      let mut byte = [0_u8; 1];
      connection.read(&mut byte).await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    invalidated_tx.send(SessionState::Dead).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), read_task)
      .await
      .expect("session invalidation must wake a pending ChannelConn read")
      .unwrap()
      .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);

    server_task.abort();
  }

  #[tokio::test]
  async fn session_invalidation_drains_already_received_channel_data_first() {
    let (mut connection, server_channel, invalidated_tx, server_task) = mock_ssh_channel().await;
    let mut remote = server_channel.into_stream();
    remote.write_all(b"queued-before-invalidation").await.unwrap();
    remote.flush().await.unwrap();
    // Let the server session flush SSH_MSG_CHANNEL_DATA over the loopback transport
    // and the client session enqueue it in ChannelReadHalf.
    tokio::time::sleep(Duration::from_millis(250)).await;
    invalidated_tx.send(SessionState::Dead).unwrap();

    let mut payload = vec![0; b"queued-before-invalidation".len()];
    tokio::time::timeout(Duration::from_secs(5), connection.read_exact(&mut payload))
      .await
      .expect("already received SSH channel data must be drained before invalidation")
      .unwrap();
    assert_eq!(payload, b"queued-before-invalidation");

    let mut next = [0_u8; 1];
    let error = connection.read(&mut next).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    server_task.abort();
  }

  #[tokio::test]
  async fn real_russh_channel_close_is_distinguished_from_channel_eof() {
    let (mut connection, server_channel, _invalidated_tx, server_task) = mock_ssh_channel().await;
    server_channel.data(&b"final-data"[..]).await.unwrap();
    server_channel.close().await.unwrap();

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), connection.read_to_end(&mut received))
      .await
      .expect("SSH Channel Close must terminate the channel reader")
      .unwrap();
    assert_eq!(received, b"final-data");
    assert_eq!(connection.peer_eof_kind(), Some(PeerEofKind::SshChannelClose));

    drop(connection);
    server_task.abort();
  }
}
