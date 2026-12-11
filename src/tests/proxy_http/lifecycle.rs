use super::support::{TestConnector, stop_proxy};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn shutdown_closes_idle_keep_alive_connection_without_client_disconnect() {
  let connector = Arc::new(TestConnector::failing(ConnectError::NoSession {
    waited: Duration::ZERO,
  }));
  let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();
  let metrics = Metrics::new();
  let (shutdown_tx, shutdown_rx) = watch::channel(false);
  let server = tokio::spawn(serve_requests(
    listener,
    Config {
      connect_timeouts: ConnectTimeouts {
        session_ready: Duration::from_secs(1),
        channel_open: Duration::from_secs(1),
        total: Duration::from_secs(3),
      },
      client_header_timeout: Duration::from_secs(1),
      request_send_timeout: Duration::from_secs(1),
      response_header_timeout: Duration::from_secs(1),
      buffer_size: 1024,
      connection_limit: Arc::new(Semaphore::new(4)),
    },
    connector,
    metrics.clone(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    tokio_util::sync::CancellationToken::new(),
  ));

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"HEAD https://invalid.test/ HTTP/1.1\r\nHost: invalid.test\r\n\r\n")
    .await
    .unwrap();
  let mut response_headers = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), async {
    let mut byte = [0; 1];
    loop {
      client.read_exact(&mut byte).await.unwrap();
      response_headers.push(byte[0]);
      if response_headers.ends_with(b"\r\n\r\n") {
        break;
      }
    }
  })
  .await
  .expect("HTTP request should receive its local 400 response");
  assert!(response_headers.starts_with(b"HTTP/1.1 400"));

  tokio::time::timeout(Duration::from_secs(1), async {
    while metrics.snapshot().http.active == 0 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .expect("HTTP connection should be accepted before shutdown");

  shutdown_tx.send(true).unwrap();
  tokio::time::timeout(Duration::from_secs(1), server)
    .await
    .expect("idle keep-alive connection must not hold shutdown open")
    .unwrap();
  let mut remaining = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut remaining))
    .await
    .expect("server should close the idle client socket")
    .unwrap();
  assert!(remaining.is_empty());
}

#[tokio::test]
async fn client_header_timeout_closes_an_incomplete_request_without_upstream_work() {
  let connector = Arc::new(TestConnector::failing(ConnectError::NoSession {
    waited: Duration::ZERO,
  }));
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
      client_header_timeout: Duration::from_millis(100),
      request_send_timeout: Duration::from_secs(1),
      response_header_timeout: Duration::from_secs(1),
      buffer_size: 1024,
      connection_limit: Arc::new(Semaphore::new(4)),
    },
    connector,
    Metrics::new(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    tokio_util::sync::CancellationToken::new(),
  ));

  let mut client = TcpStream::connect(addr).await.unwrap();
  client.write_all(b"GET / HTTP/1.1\r\nHost:").await.unwrap();
  let mut remaining = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut remaining))
    .await
    .expect("incomplete client headers should be closed by client_header_timeout")
    .unwrap();
  assert!(remaining.is_empty());
  stop_proxy(shutdown_tx, server).await;
}

#[tokio::test]
async fn forced_shutdown_cancels_idle_connect_tunnel_and_releases_accounting() {
  let (proxy_stream, _upstream_peer) = tokio::io::duplex(1024);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
  let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let addr = listener.local_addr().unwrap();
  let metrics = Metrics::new();
  let permits = Arc::new(Semaphore::new(1));
  let (shutdown_tx, shutdown_rx) = watch::channel(false);
  let force_cancel = tokio_util::sync::CancellationToken::new();
  let server = tokio::spawn(serve_requests(
    listener,
    Config {
      connect_timeouts: ConnectTimeouts {
        session_ready: Duration::from_secs(1),
        channel_open: Duration::from_secs(1),
        total: Duration::from_secs(3),
      },
      client_header_timeout: Duration::from_secs(2),
      request_send_timeout: Duration::from_secs(1),
      response_header_timeout: Duration::from_secs(1),
      buffer_size: 1024,
      connection_limit: permits.clone(),
    },
    connector,
    metrics.clone(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    force_cancel.clone(),
  ));

  let mut client = TcpStream::connect(addr).await.unwrap();
  let headers = super::support::send_connect_and_read_headers(&mut client).await;
  assert!(headers.starts_with("HTTP/1.1 200"));
  tokio::time::timeout(Duration::from_secs(1), async {
    while metrics.snapshot().http.active != 1 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .expect("CONNECT must be accounted as active");

  // Graceful shutdown stops accepts but deliberately leaves an idle tunnel alive.
  shutdown_tx.send(true).unwrap();
  assert!(
    !tokio::time::timeout(Duration::from_millis(50), async {
      while metrics.snapshot().http.active != 0 {
        tokio::task::yield_now().await;
      }
    })
    .await
    .is_ok(),
    "idle CONNECT should remain during graceful drain"
  );

  let started = tokio::time::Instant::now();
  force_cancel.cancel();
  tokio::time::timeout(Duration::from_secs(2), server)
    .await
    .expect("forced shutdown must cancel CONNECT and its background task")
    .unwrap();
  assert!(started.elapsed() < Duration::from_secs(2));
  assert_eq!(metrics.snapshot().http.active, 0);
  assert_eq!(permits.available_permits(), 1, "CONNECT permit must be released");
  let mut remaining = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut remaining))
    .await
    .expect("client socket should close after forced cancellation")
    .unwrap();
}
