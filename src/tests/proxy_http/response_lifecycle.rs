use super::support::{TestConnector, read_response_headers, stop_proxy};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn delayed_response_after_body_flush_is_not_limited_by_request_send_timeout() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(64);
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
      request_send_timeout: Duration::from_secs(1),
      response_header_timeout: Duration::from_secs(4),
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
    let mut request = Vec::new();
    let mut buffer = [0; 256];
    let body_end = loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      assert!(n > 0, "complete request should be flushed before response wait");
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
          .unwrap()
          .parse::<usize>()
          .unwrap();
        let body_end = header_end + 4 + content_length;
        while request.len() < body_end {
          let n = upstream.read(&mut buffer).await.unwrap();
          assert!(n > 0, "request body should be completely forwarded");
          request.extend_from_slice(&buffer[..n]);
        }
        break body_end;
      }
    };
    assert_eq!(request.len(), body_end);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    upstream
      .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
      .await
      .unwrap();
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
      .write_all(b"POST http://upstream.test/upload HTTP/1.1\r\nHost: upstream.test\r\nContent-Length: 4\r\nConnection: close\r\n\r\nDATA")
      .await
      .unwrap();
  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
    .await
    .expect("response delayed beyond request_send_timeout should still arrive")
    .unwrap();
  assert!(
    response.starts_with(b"HTTP/1.1 200"),
    "{}",
    String::from_utf8_lossy(&response)
  );
  assert!(response.ends_with(b"OK"));
  upstream_task.await.unwrap();
  stop_proxy(shutdown_tx, server).await;
}

#[tokio::test]
async fn early_upstream_response_is_forwarded_while_client_body_is_still_uploading() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(64);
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

  let upstream_task = tokio::spawn(async move {
    let mut request_headers = Vec::new();
    let mut byte = [0u8; 1];
    loop {
      tokio::time::timeout(Duration::from_secs(2), upstream.read_exact(&mut byte))
        .await
        .expect("upstream request headers should arrive")
        .unwrap();
      request_headers.push(byte[0]);
      assert!(request_headers.len() <= 16 * 1024, "request headers too large");
      if request_headers.ends_with(b"\r\n\r\n") {
        break;
      }
    }
    let headers = String::from_utf8_lossy(&request_headers).to_ascii_lowercase();
    assert!(headers.contains("content-length: 1073741824"));

    // Observe the beginning of the upload, then reject without consuming the
    // declared body. This proves the response races an in-progress upload rather
    // than winning before the client starts sending any body bytes.
    let mut first_body_byte = [0u8; 1];
    tokio::time::timeout(Duration::from_secs(2), upstream.read_exact(&mut first_body_byte))
      .await
      .expect("the client should begin uploading before the upstream responds")
      .unwrap();
    assert_eq!(first_body_byte, [b'U']);
    upstream
      .write_all(b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
      .await
      .unwrap();
    let mut trailing = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), upstream.read_to_end(&mut trailing))
      .await
      .expect("early response completion must release the upstream driver")
      .unwrap();
    trailing
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(
      b"POST http://upstream.test/upload HTTP/1.1\r\nHost: upstream.test\r\nContent-Length: 1073741824\r\n\r\n",
    )
    .await
    .unwrap();

  let (mut client_read, mut upload) = client.into_split();
  let uploaded_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let upload_counter = uploaded_bytes.clone();
  let upload_task = tokio::spawn(async move {
    let chunk = [b'U'; 16 * 1024];
    for _ in 0..65_536 {
      if upload.write_all(&chunk).await.is_err() {
        break;
      }
      upload_counter.fetch_add(chunk.len(), std::sync::atomic::Ordering::Relaxed);
    }
  });

  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(3), client_read.read_to_end(&mut response))
    .await
    .expect("the early upstream response should reach the client")
    .unwrap();
  assert!(
    response.starts_with(b"HTTP/1.1 413"),
    "{}",
    String::from_utf8_lossy(&response)
  );
  assert!(
    uploaded_bytes.load(std::sync::atomic::Ordering::Relaxed) > 0
      && uploaded_bytes.load(std::sync::atomic::Ordering::Relaxed) < 1024 * 1024 * 1024,
    "the upstream response must arrive before the declared client upload completes"
  );
  upload_task.abort();
  let _ = upload_task.await;
  let trailing = upstream_task.await.unwrap();
  assert!(
    trailing.len() < 16 * 1024 * 1024,
    "upstream must not receive the full rejected body"
  );
  stop_proxy(shutdown_tx, server).await;
}

#[tokio::test]
async fn response_timeout_cleans_up_upstream_and_client_keep_alive_can_continue() {
  let (proxy_stream, mut upstream) = tokio::io::duplex(64);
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
      client_header_timeout: Duration::from_secs(2),
      request_send_timeout: Duration::from_secs(1),
      response_header_timeout: Duration::from_millis(150),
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
    let mut request = Vec::new();
    let mut buffer = [0; 256];
    loop {
      let n = upstream.read(&mut buffer).await.unwrap();
      if n == 0 {
        break;
      }
      request.extend_from_slice(&buffer[..n]);
      if request.windows(4).any(|window| window == b"\r\n\r\n") {
        break;
      }
    }
    assert!(request.starts_with(b"GET /first HTTP/1.1\r\n"));
    let mut trailing = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), upstream.read_to_end(&mut trailing))
      .await
      .expect("timed-out request must abort its upstream connection driver")
      .unwrap();
    assert!(trailing.is_empty());
  });

  let mut client = TcpStream::connect(addr).await.unwrap();
  client
    .write_all(b"GET http://upstream.test/first HTTP/1.1\r\nHost: upstream.test\r\n\r\n")
    .await
    .unwrap();
  let first_headers = read_response_headers(&mut client).await;
  assert!(
    first_headers.starts_with(b"HTTP/1.1 504"),
    "{}",
    String::from_utf8_lossy(&first_headers)
  );
  let first_length = String::from_utf8_lossy(&first_headers)
    .lines()
    .find_map(|line| {
      line
        .to_ascii_lowercase()
        .strip_prefix("content-length: ")
        .map(str::to_owned)
    })
    .unwrap()
    .trim()
    .parse::<usize>()
    .unwrap();
  let mut first_body = vec![0; first_length];
  client.read_exact(&mut first_body).await.unwrap();

  client
    .write_all(b"GET https://invalid.test/ HTTP/1.1\r\nHost: invalid.test\r\n\r\n")
    .await
    .unwrap();
  let second_headers = read_response_headers(&mut client).await;
  assert!(
    second_headers.starts_with(b"HTTP/1.1 400"),
    "{}",
    String::from_utf8_lossy(&second_headers)
  );
  upstream_task.await.unwrap();
  drop(client);
  stop_proxy(shutdown_tx, server).await;
}
