use super::support::{read_response_headers, start_proxy, stop_proxy};
use super::*;
use crate::connector::{ConnectError, ConnectTimeouts};
use crate::inet_addr::InetAddr;
use crate::ssh_connector::ChannelConn;
use crate::ssh_connector::SessionState;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::PrivateKey;
use russh::{Channel, server};
use socket2::SockRef;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, watch};

const CLIENT_HELLO: &[u8] = &[
  0x16, 0x03, 0x01, 0x00, 0x2f, 0x01, 0x00, 0x00, 0x2b, 0x03, 0x03, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
  0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a,
  0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x00, 0x02, 0x13, 0x01, 0x01, 0x00,
];

#[derive(Clone, Copy)]
enum TargetBehavior {
  ImmediateFin,
  DelayedFin,
  Reset,
  TlsResponse,
}

struct E2eServerHandler {
  target: SocketAddr,
  relay_result: Option<tokio::sync::oneshot::Sender<std::io::Result<()>>>,
}

impl server::Handler for E2eServerHandler {
  type Error = russh::Error;

  async fn auth_publickey(&mut self, _: &str, _: server::VerifiedPublicKey<'_>) -> Result<server::Auth, Self::Error> {
    Ok(server::Auth::Accept)
  }

  async fn channel_open_direct_tcpip(
    &mut self,
    channel: Channel<server::Msg>,
    _: &str,
    _: u32,
    _: &str,
    _: u32,
    reply: server::ChannelOpenHandle,
    _: &mut server::Session,
  ) -> Result<(), Self::Error> {
    reply.accept().await;
    let target_addr = self.target;
    let relay_result = self.relay_result.take().expect("one test channel expected");
    tokio::spawn(async move {
      let mut stream = channel.into_stream();
      let result = match TcpStream::connect(target_addr).await {
        Ok(mut target) => tokio::io::copy_bidirectional(&mut stream, &mut target)
          .await
          .map(|_| ()),
        Err(error) => Err(error),
      };
      let _ = relay_result.send(result);
    });
    Ok(())
  }
}

struct E2eConnector {
  handle: AsyncMutex<russh::client::Handle<E2eClientHandler>>,
  invalidated: watch::Receiver<SessionState>,
  metrics: Arc<Metrics>,
  _invalidated_tx: watch::Sender<SessionState>,
}
struct E2eClientHandler;
impl russh::client::Handler for E2eClientHandler {
  type Error = russh::Error;
  async fn check_server_key(&mut self, _: &russh::keys::PublicKeyOrCertificate) -> Result<bool, Self::Error> {
    Ok(true)
  }
}
impl Connector for E2eConnector {
  type Connection = ChannelConn;
  async fn connect(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    _: ConnectTimeouts,
  ) -> Result<Self::Connection, ConnectError> {
    let handle = self.handle.lock().await;
    let channel = handle
      .channel_open_direct_tcpip(
        dst.host.to_string(),
        dst.port as u32,
        src.ip().to_string(),
        src.port() as u32,
      )
      .await
      .map_err(|e| ConnectError::Rejected { reason: e.to_string() })?;
    Ok(ChannelConn::new(
      self.invalidated.clone(),
      channel,
      Some(self.metrics.clone()),
    ))
  }
}

async fn start_e2e(
  behavior: TargetBehavior,
) -> (
  SocketAddr,
  watch::Sender<bool>,
  tokio::task::JoinHandle<()>,
  tokio::task::JoinHandle<()>,
  tokio::task::JoinHandle<()>,
  tokio::sync::oneshot::Receiver<Vec<u8>>,
  tokio::sync::oneshot::Receiver<std::io::Result<()>>,
) {
  let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let target_addr = target_listener.local_addr().unwrap();
  let (observed_tx, observed_rx) = tokio::sync::oneshot::channel();
  let target_task = tokio::spawn(async move {
    let (mut socket, _) = target_listener.accept().await.unwrap();
    let mut hello = vec![0; CLIENT_HELLO.len()];
    socket.read_exact(&mut hello).await.unwrap();
    let _ = observed_tx.send(hello);
    match behavior {
      TargetBehavior::ImmediateFin => socket.shutdown().await.unwrap(),
      TargetBehavior::DelayedFin => {
        tokio::time::sleep(Duration::from_millis(150)).await;
        socket.shutdown().await.unwrap();
      }
      TargetBehavior::Reset => {
        SockRef::from(&socket).set_linger(Some(Duration::ZERO)).unwrap();
        drop(socket);
      }
      TargetBehavior::TlsResponse => {
        // A complete TLS handshake record carrying a syntactically valid ServerHello-shaped payload.
        socket
          .write_all(&[
            0x16, 0x03, 0x03, 0x00, 0x2a, 0x02, 0x00, 0x00, 0x26, 0x03, 0x03, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
            0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29,
            0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x13, 0x01, 0x00, 0x00, 0x00,
          ])
          .await
          .unwrap();
        socket.shutdown().await.unwrap();
      }
    }
  });

  let server_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
  let client_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
  let mut server_config = server::Config {
    inactivity_timeout: None,
    auth_rejection_time: Duration::ZERO,
    ..server::Config::default()
  };
  server_config.keys.push(server_key);
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let ssh_addr = listener.local_addr().unwrap();
  let (relay_result_tx, relay_result_rx) = tokio::sync::oneshot::channel();
  let server_task = tokio::spawn(async move {
    let (socket, _) = listener.accept().await.unwrap();
    server::run_stream(
      Arc::new(server_config),
      socket,
      E2eServerHandler {
        target: target_addr,
        relay_result: Some(relay_result_tx),
      },
    )
    .await
    .unwrap()
    .await
    .unwrap();
  });
  let client_config = russh::client::Config {
    inactivity_timeout: None,
    ..russh::client::Config::default()
  };
  let mut handle = russh::client::connect(Arc::new(client_config), ssh_addr, E2eClientHandler)
    .await
    .unwrap();
  assert!(
    handle
      .authenticate_publickey("e2e", PrivateKeyWithHashAlg::new(Arc::new(client_key), None))
      .await
      .unwrap()
      .success()
  );
  let (invalidated_tx, invalidated_rx) = watch::channel(SessionState::Alive);
  let connector = Arc::new(E2eConnector {
    handle: AsyncMutex::new(handle),
    invalidated: invalidated_rx,
    metrics: Metrics::new(),
    _invalidated_tx: invalidated_tx,
  });
  let (addr, shutdown, proxy_task) = start_proxy(connector).await;
  (
    addr,
    shutdown,
    proxy_task,
    server_task,
    target_task,
    observed_rx,
    relay_result_rx,
  )
}

async fn run_tls_case(behavior: TargetBehavior, expected: &[u8], expect_reset: bool) {
  let (addr, shutdown, proxy, ssh_server, target, observed, relay_result) = start_e2e(behavior).await;
  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"CONNECT mock.destination:443 HTTP/1.1\r\nHost: mock.destination:443\r\n\r\n")
    .await
    .unwrap();
  let headers = read_response_headers(&mut client).await;
  assert!(
    headers.starts_with(b"HTTP/1.1 200"),
    "{}",
    String::from_utf8_lossy(&headers)
  );
  client.write_all(CLIENT_HELLO).await.unwrap();
  let received_hello = tokio::time::timeout(Duration::from_secs(5), observed)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(received_hello, CLIENT_HELLO);

  let mut response = Vec::new();
  let result = tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response)).await;
  if expect_reset {
    // SSH transports a byte stream, not TCP reset flags. A target-side RST
    // terminates the server-side relay and the SSH channel, so the CONNECT
    // client observes channel EOF rather than native TCP ConnectionReset.
    result
      .expect("SSH channel termination should reach the CONNECT client")
      .unwrap();
    assert!(response.is_empty(), "a reset target must not produce response bytes");
  } else {
    result.expect("target FIN should propagate as EOF").unwrap();
    assert_eq!(response, expected);
  }
  drop(client);
  let relay_outcome = tokio::time::timeout(Duration::from_secs(5), relay_result)
    .await
    .unwrap()
    .unwrap();
  if expect_reset {
    assert_eq!(
      relay_outcome.unwrap_err().kind(),
      std::io::ErrorKind::ConnectionReset,
      "the SSH-server-side TCP relay must observe the injected RST"
    );
  } else {
    relay_outcome.expect("FIN/normal response should complete the server-side relay cleanly");
  }
  stop_proxy(shutdown, proxy).await;
  target.await.unwrap();
  ssh_server.abort();
}

#[tokio::test]
async fn connect_russh_target_fin_immediately_after_client_hello_is_clean_eof() {
  run_tls_case(TargetBehavior::ImmediateFin, b"", false).await;
}
#[tokio::test]
async fn connect_russh_target_fin_after_delay_is_clean_eof() {
  run_tls_case(TargetBehavior::DelayedFin, b"", false).await;
}
#[tokio::test]
async fn connect_russh_target_rst_terminates_the_ssh_byte_stream_as_eof() {
  run_tls_case(TargetBehavior::Reset, b"", true).await;
}
#[tokio::test]
async fn connect_russh_target_tls_response_reaches_client_unchanged() {
  const RESPONSE: &[u8] = &[
    0x16, 0x03, 0x03, 0x00, 0x2a, 0x02, 0x00, 0x00, 0x26, 0x03, 0x03, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18,
    0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b,
    0x2c, 0x2d, 0x2e, 0x2f, 0x13, 0x01, 0x00, 0x00, 0x00,
  ];
  run_tls_case(TargetBehavior::TlsResponse, RESPONSE, false).await;
}
