use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::TcpStream;

pub(super) struct TestConnector {
  stream: Mutex<Option<DuplexStream>>,
  error: Option<ConnectError>,
  pub(super) trace_ids: Arc<Mutex<Vec<Option<u64>>>>,
}

impl TestConnector {
  pub(super) fn connected(stream: DuplexStream) -> Self {
    Self {
      stream: Mutex::new(Some(stream)),
      error: None,
      trace_ids: Arc::new(Mutex::new(Vec::new())),
    }
  }

  pub(super) fn failing(error: ConnectError) -> Self {
    Self {
      stream: Mutex::new(None),
      error: Some(error),
      trace_ids: Arc::new(Mutex::new(Vec::new())),
    }
  }
}

impl Connector for TestConnector {
  type Connection = DuplexStream;

  async fn connect(
    &self,
    _dst: &InetAddr,
    _src: &SocketAddr,
    _timeouts: ConnectTimeouts,
  ) -> Result<Self::Connection, ConnectError> {
    self
      .trace_ids
      .lock()
      .unwrap()
      .push(crate::trace::current().map(|context| context.id));
    if let Some(error) = &self.error {
      return Err(error.clone());
    }
    self
      .stream
      .lock()
      .unwrap()
      .take()
      .ok_or_else(|| ConnectError::Rejected {
        reason: "test connector stream already consumed".into(),
      })
  }
}

pub(super) async fn start_proxy<C: Connector + Sync + Send + 'static>(
  connector: Arc<C>,
) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
  let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();
  let (shutdown_tx, shutdown_rx) = watch::channel(false);
  let server = tokio::spawn(serve_requests(
    listener,
    Config {
      connect_timeouts: ConnectTimeouts {
        session_ready: Duration::from_secs(1),
        channel_open: Duration::from_secs(1),
        total: Duration::from_secs(3),
      },
      client_header_timeout: Duration::from_secs(3),
      request_send_timeout: Duration::from_secs(3),
      response_header_timeout: Duration::from_secs(3),
      buffer_size: 1024,
      connection_limit: Arc::new(Semaphore::new(4)),
    },
    connector,
    Metrics::new(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    tokio_util::sync::CancellationToken::new(),
  ));
  (addr, shutdown_tx, server)
}

pub(super) async fn send_connect_and_read_headers(client: &mut TcpStream) -> String {
  client
    .write_all(b"CONNECT upstream.test:443 HTTP/1.1\r\nHost: upstream.test:443\r\n\r\n")
    .await
    .unwrap();
  let mut headers = Vec::new();
  let mut byte = [0; 1];
  loop {
    tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut byte))
      .await
      .expect("proxy response headers should arrive")
      .unwrap();
    headers.push(byte[0]);
    assert!(headers.len() <= 16 * 1024, "response headers too large");
    if headers.ends_with(b"\r\n\r\n") {
      return String::from_utf8(headers).unwrap();
    }
  }
}

pub(super) async fn read_response_headers(client: &mut TcpStream) -> Vec<u8> {
  let mut headers = Vec::new();
  let mut byte = [0; 1];
  loop {
    tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut byte))
      .await
      .expect("proxy response headers should arrive")
      .unwrap();
    headers.push(byte[0]);
    assert!(headers.len() <= 16 * 1024, "response headers too large");
    if headers.ends_with(b"\r\n\r\n") {
      return headers;
    }
  }
}

pub(super) async fn stop_proxy(shutdown: watch::Sender<bool>, server: tokio::task::JoinHandle<()>) {
  shutdown.send(true).unwrap();
  tokio::time::timeout(Duration::from_secs(4), server)
    .await
    .expect("HTTP proxy should shut down without leaking connection tasks")
    .unwrap();
}
