use super::support::{TestConnector, stop_proxy};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn empty_request_body_waits_for_request_headers_to_flush() {
  // With an empty body there are no body frames to toggle the progress flag.
  // The request must still wait for the HTTP headers to flush before the response
  // header deadline starts; a blocked upstream writer must hit request_send_timeout.
  let (proxy_stream, _upstream) = tokio::io::duplex(8);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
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
      client_header_timeout: Duration::from_secs(1),
      request_send_timeout: Duration::from_millis(150),
      response_header_timeout: Duration::from_secs(2),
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
  client
    .write_all(b"GET http://upstream.test/a-long-path HTTP/1.1\r\nHost: upstream.test\r\nConnection: close\r\n\r\n")
    .await
    .unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut response))
    .await
    .expect("blocked request write should be bounded by request_send_timeout")
    .unwrap();
  let response = String::from_utf8_lossy(&response);
  assert!(response.starts_with("HTTP/1.1 504"), "{response}");
  assert!(response.contains("Upstream request sending timed out"), "{response}");
  stop_proxy(shutdown_tx, server).await;
}

#[tokio::test]
async fn request_send_timeout_bounds_a_backpressured_upload() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(512);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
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
      client_header_timeout: Duration::from_secs(1),
      request_send_timeout: Duration::from_millis(150),
      response_header_timeout: Duration::from_secs(2),
      buffer_size: 1024,
      connection_limit: Arc::new(Semaphore::new(4)),
    },
    connector,
    Metrics::new(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    tokio_util::sync::CancellationToken::new(),
  ));

  let (drain_upstream_tx, drain_upstream_rx) = tokio::sync::oneshot::channel();
  let upstream_task = tokio::spawn(async move {
    let mut received = vec![0; 32];
    upstream.read_exact(&mut received).await.unwrap();
    drain_upstream_rx.await.unwrap();
    let mut trailing = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), upstream.read_to_end(&mut trailing))
      .await
      .expect("request-send timeout must cancel the upstream connection driver")
      .unwrap();
    received.extend_from_slice(&trailing);
    received
  });
  let mut client = TcpStream::connect(addr).await.unwrap();
  client
      .write_all(
        b"POST http://upstream.test/upload HTTP/1.1\r\nHost: upstream.test\r\nContent-Length: 65536\r\nConnection: close\r\n\r\n",
      )
      .await
      .unwrap();
  let upload = vec![b'U'; 64 * 1024];
  let _ = client.write_all(&upload).await;
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut response))
    .await
    .expect("backpressured upload should be bounded by request_send_timeout")
    .unwrap();
  let response = String::from_utf8_lossy(&response);
  assert!(response.starts_with("HTTP/1.1 504"), "{response}");
  assert!(response.contains("Upstream request sending timed out"), "{response}");
  drain_upstream_tx.send(()).unwrap();
  let upstream_received = upstream_task.await.unwrap();
  assert!(
    upstream_received.len() < 65536,
    "the upstream should receive only a partial request before cancellation"
  );
  stop_proxy(shutdown_tx, server).await;
}

#[tokio::test]
async fn response_header_timeout_starts_after_request_body_is_flushed() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(16);
  let connector = Arc::new(TestConnector::connected(proxy_stream));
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
      client_header_timeout: Duration::from_secs(1),
      request_send_timeout: Duration::from_secs(2),
      response_header_timeout: Duration::from_millis(350),
      buffer_size: 1024,
      connection_limit: Arc::new(Semaphore::new(4)),
    },
    connector,
    Metrics::new(),
    Arc::new(ConnectReporter::new(Duration::ZERO)),
    shutdown_rx,
    tokio_util::sync::CancellationToken::new(),
  ));

  let upstream_task = tokio::spawn(async move {
    // Deliberately delay reading a body larger than the duplex buffer, then delay
    // the response too. Combined elapsed time exceeds response_header_timeout, but each
    // phase is within its own deadline.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut request = Vec::new();
    let mut buffer = [0u8; 4096];
    let body_len = loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0, "proxy should keep the upstream request stream open");
      request.extend_from_slice(&buffer[..n]);
      if let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
        let headers = String::from_utf8_lossy(&request[..header_end]);
        let content_length = headers
          .lines()
          .find_map(|line| {
            line
              .to_ascii_lowercase()
              .strip_prefix("content-length: ")
              .map(str::to_owned)
          })
          .unwrap();
        break header_end + 4 + content_length.parse::<usize>().unwrap();
      }
    };
    while request.len() < body_len {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0, "request body should be completely forwarded");
      request.extend_from_slice(&buffer[..n]);
    }
    assert_eq!(request.len(), body_len);
    tokio::time::sleep(Duration::from_millis(250)).await;
    upstream
      .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
      .await
      .unwrap();
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  let body = vec![b'D'; 64 * 1024];
  client
      .write_all(
        format!(
          "POST http://upstream.test/upload HTTP/1.1\r\nHost: upstream.test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
          body.len()
        )
        .as_bytes(),
      )
      .await
      .unwrap();
  client.write_all(&body).await.unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
    .await
    .expect("response should arrive within independent phase deadlines")
    .unwrap();
  assert!(
    response.starts_with(b"HTTP/1.1 200"),
    "{}",
    String::from_utf8_lossy(&response)
  );
  upstream_task.await.unwrap();
  stop_proxy(shutdown_tx, server).await;
}
