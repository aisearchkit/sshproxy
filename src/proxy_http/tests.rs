use super::*;

#[cfg(test)]
mod header_tests {
  use super::*;

  #[test]
  fn maps_each_connector_failure_to_the_expected_http_status() {
    let cases = [
      (ConnectError::OpenTimeout { waited: Duration::ZERO }, 504),
      (ConnectError::SetupTimeout { waited: Duration::ZERO }, 504),
      (ConnectError::Suspended, 504),
      (ConnectError::NoSession { waited: Duration::ZERO }, 503),
      (ConnectError::SessionLost { detail: "lost".into() }, 503),
      (ConnectError::ChannelOpenTaskFailed { detail: "panic".into() }, 502),
      (ConnectError::CapacityExceeded { max_pending: 1 }, 503),
      (
        ConnectError::Rejected {
          reason: "refused".into(),
        },
        502,
      ),
      (
        ConnectError::Blocked {
          remaining: Duration::from_secs(1),
        },
        502,
      ),
    ];
    for (error, expected) in cases {
      assert_eq!(status_for(&error), expected, "{error:?}");
    }
  }

  #[test]
  fn strips_connection_nominated_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(CONNECTION, "keep-alive, X-Internal-Route".parse().unwrap());
    headers.insert("x-internal-route", "private".parse().unwrap());
    headers.insert("x-end-to-end", "keep".parse().unwrap());
    strip_hop_by_hop_headers(&mut headers);
    assert!(!headers.contains_key(CONNECTION));
    assert!(!headers.contains_key("x-internal-route"));
    assert_eq!(headers.get("x-end-to-end").unwrap(), "keep");
  }
}

#[cfg(test)]
mod connect_e2e_tests {
  use super::*;
  use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
  use tokio::net::TcpStream;

  struct TestConnector {
    stream: Mutex<Option<DuplexStream>>,
    error: Option<ConnectError>,
    trace_ids: Arc<Mutex<Vec<Option<u64>>>>,
  }

  impl TestConnector {
    fn connected(stream: DuplexStream) -> Self {
      Self {
        stream: Mutex::new(Some(stream)),
        error: None,
        trace_ids: Arc::new(Mutex::new(Vec::new())),
      }
    }

    fn failing(error: ConnectError) -> Self {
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

  async fn start_proxy(
    connector: Arc<TestConnector>,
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
    ));
    (addr, shutdown_tx, server)
  }

  async fn send_connect_and_read_headers(client: &mut TcpStream) -> String {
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

  async fn read_response_headers(client: &mut TcpStream) -> Vec<u8> {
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

  async fn stop_proxy(shutdown: watch::Sender<bool>, server: tokio::task::JoinHandle<()>) {
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(4), server)
      .await
      .expect("HTTP proxy should shut down without leaking connection tasks")
      .unwrap();
  }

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

  #[tokio::test]
  async fn plain_http_forward_rewrites_request_and_streams_response_headers_and_body() {
    let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(TestConnector::connected(proxy_stream));
    let (addr, shutdown, server) = start_proxy(connector).await;
    let upstream_task = tokio::spawn(async move {
      let mut request = Vec::new();
      let mut buffer = [0; 1024];
      loop {
        let n = upstream.read(&mut buffer).await.unwrap();
        assert!(n > 0, "proxy should send a complete upstream request");
        request.extend_from_slice(&buffer[..n]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
          break;
        }
      }
      let request = String::from_utf8_lossy(&request);
      assert!(request.starts_with("GET /path?q=1 HTTP/1.1\r\n"), "{request}");
      assert!(
        request.to_ascii_lowercase().contains("host: upstream.test\r\n"),
        "{request}"
      );
      assert!(
        request.to_ascii_lowercase().contains("connection: close\r\n"),
        "{request}"
      );
      assert!(
        !request.to_ascii_lowercase().contains("proxy-authorization:"),
        "{request}"
      );

      upstream
        .write_all(
          b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close, X-Internal-Route\r\nX-Internal-Route: secret\r\nX-End-To-End: visible\r\n\r\nhello",
        )
        .await
        .unwrap();
      let mut trailing = Vec::new();
      upstream.read_to_end(&mut trailing).await.unwrap();
      assert!(trailing.is_empty());
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
      .write_all(
        b"GET http://upstream.test/path?q=1 HTTP/1.1\r\nHost: wrong.example\r\nProxy-Authorization: Basic dGVzdA==\r\nConnection: close\r\n\r\n",
      )
      .await
      .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut response))
      .await
      .expect("upstream response body should stream to the client")
      .unwrap();
    let response = String::from_utf8_lossy(&response);
    let lower = response.to_ascii_lowercase();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("hello"), "{response}");
    assert!(lower.contains("x-end-to-end: visible"), "{response}");
    assert!(!lower.contains("x-internal-route"), "{response}");
    upstream_task.await.unwrap();
    stop_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn downstream_disconnect_aborts_the_upstream_response_driver() {
    let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(TestConnector::connected(proxy_stream));
    let (addr, shutdown, server) = start_proxy(connector).await;
    let upstream_task = tokio::spawn(async move {
      let mut request = Vec::new();
      let mut buffer = [0; 1024];
      loop {
        let n = upstream.read(&mut buffer).await.unwrap();
        assert!(n > 0, "proxy should send the request before waiting for response");
        request.extend_from_slice(&buffer[..n]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
          break;
        }
      }
      upstream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
      // A downstream disconnect may make this in-flight write fail with BrokenPipe;
      // that is the expected cancellation signal, not a test failure.
      let _ = upstream.write_all(&vec![b'R'; 64 * 1024]).await;
      let mut remaining = Vec::new();
      tokio::time::timeout(Duration::from_secs(2), upstream.read_to_end(&mut remaining))
        .await
        .expect("dropping the downstream body should abort the upstream driver")
        .unwrap();
      assert!(remaining.is_empty());
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
      .write_all(b"GET http://upstream.test/stream HTTP/1.1\r\nHost: upstream.test\r\n\r\n")
      .await
      .unwrap();
    let headers = read_response_headers(&mut client).await;
    assert!(headers.starts_with(b"HTTP/1.1 200"));
    drop(client);
    upstream_task.await.unwrap();
    stop_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn connect_upstream_failure_is_returned_as_an_http_gateway_timeout() {
    let connector = Arc::new(TestConnector::failing(ConnectError::OpenTimeout {
      waited: Duration::from_secs(1),
    }));
    let (addr, shutdown, server) = start_proxy(connector).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    let headers = send_connect_and_read_headers(&mut client).await;
    assert!(headers.starts_with("HTTP/1.1 504"), "{headers}");
    drop(client);
    stop_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn client_disconnect_after_connect_closes_the_upstream_write_side() {
    let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(TestConnector::connected(proxy_stream));
    let trace_ids = connector.trace_ids.clone();
    let (addr, shutdown, server) = start_proxy(connector).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    let headers = send_connect_and_read_headers(&mut client).await;
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    {
      let observed = trace_ids.lock().unwrap();
      assert_eq!(observed.len(), 1);
      assert!(
        observed[0].is_some(),
        "proxy request trace must reach Connector::connect"
      );
    }

    drop(client);
    let mut unexpected = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), upstream.read_to_end(&mut unexpected))
      .await
      .expect("client disconnect should propagate EOF to upstream")
      .unwrap();
    assert!(unexpected.is_empty());
    // The client half-close must not destroy the upstream-to-client direction.
    // Close the upstream write side too so the tunnel can finish cleanly.
    upstream.shutdown().await.unwrap();
    stop_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn connect_tunnel_preserves_full_duplex_payloads_and_both_half_closes() {
    let (proxy_stream, upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(TestConnector::connected(proxy_stream));
    let (addr, shutdown, server) = start_proxy(connector).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    let headers = send_connect_and_read_headers(&mut client).await;
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");

    let client_payload = vec![0x35; 48 * 1024];
    let upstream_payload = vec![0xa7; 40 * 1024];
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut upstream_read, mut upstream_write) = tokio::io::split(upstream);

    tokio::time::timeout(Duration::from_secs(5), async {
      let (client_send, upstream_send) = tokio::join!(
        async {
          client_write.write_all(&client_payload).await.unwrap();
          client_write.shutdown().await.unwrap();
        },
        async {
          upstream_write.write_all(&upstream_payload).await.unwrap();
          upstream_write.shutdown().await.unwrap();
        }
      );
      (client_send, upstream_send)
    })
    .await
    .expect("both tunnel directions should accept data under backpressure");

    let (client_received, upstream_received) = tokio::time::timeout(Duration::from_secs(5), async {
      tokio::join!(
        async {
          let mut received = Vec::new();
          client_read.read_to_end(&mut received).await.unwrap();
          received
        },
        async {
          let mut received = Vec::new();
          upstream_read.read_to_end(&mut received).await.unwrap();
          received
        }
      )
    })
    .await
    .expect("both half-closes should propagate without deadlock");

    assert_eq!(client_received, upstream_payload);
    assert_eq!(upstream_received, client_payload);
    stop_proxy(shutdown, server).await;
  }
}
