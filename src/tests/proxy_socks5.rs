use super::*;

mod socks5_tests {
  use super::*;
  use std::collections::VecDeque;
  use std::sync::Mutex;
  use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

  #[test]
  fn maps_connector_failures_to_socks5_reply_codes() {
    let cases = [
      (ConnectError::ShuttingDown, ReplyError::GeneralFailure),
      (
        ConnectError::OpenTimeout { waited: Duration::ZERO },
        ReplyError::ConnectionTimeout,
      ),
      (
        ConnectError::SetupTimeout { waited: Duration::ZERO },
        ReplyError::ConnectionTimeout,
      ),
      (ConnectError::Suspended, ReplyError::ConnectionTimeout),
      (
        ConnectError::NoSession { waited: Duration::ZERO },
        ReplyError::GeneralFailure,
      ),
      (
        ConnectError::SessionLost { detail: "lost".into() },
        ReplyError::GeneralFailure,
      ),
      (
        ConnectError::ChannelOpenTaskFailed { detail: "panic".into() },
        ReplyError::GeneralFailure,
      ),
      (
        ConnectError::CapacityExceeded { max_pending: 1 },
        ReplyError::GeneralFailure,
      ),
      (
        ConnectError::Blocked {
          remaining: Duration::from_secs(1),
        },
        ReplyError::ConnectionNotAllowed,
      ),
      (
        ConnectError::Rejected {
          reason: "refused".into(),
        },
        ReplyError::ConnectionRefused,
      ),
    ];
    for (error, expected) in cases {
      assert_eq!(reply_error_for(&error).as_u8(), expected.as_u8(), "{error:?}");
    }
  }

  struct FailingConnector;

  impl Connector for FailingConnector {
    type Connection = DuplexStream;

    async fn connect(
      &self,
      _dst: &InetAddr,
      _src: &SocketAddr,
      _timeouts: ConnectTimeouts,
    ) -> Result<Self::Connection, ConnectError> {
      Err(ConnectError::OpenTimeout {
        waited: Duration::from_secs(1),
      })
    }
  }

  struct DuplexConnector {
    stream: Mutex<Option<DuplexStream>>,
  }

  struct QueuedDuplexConnector {
    streams: Mutex<VecDeque<DuplexStream>>,
  }

  impl Connector for QueuedDuplexConnector {
    type Connection = DuplexStream;

    async fn connect(
      &self,
      _dst: &InetAddr,
      _src: &SocketAddr,
      _timeouts: ConnectTimeouts,
    ) -> Result<Self::Connection, ConnectError> {
      self
        .streams
        .lock()
        .unwrap()
        .pop_front()
        .ok_or_else(|| ConnectError::Rejected {
          reason: "test connector has no remaining streams".into(),
        })
    }
  }

  impl Connector for DuplexConnector {
    type Connection = DuplexStream;

    async fn connect(
      &self,
      _dst: &InetAddr,
      _src: &SocketAddr,
      _timeouts: ConnectTimeouts,
    ) -> Result<Self::Connection, ConnectError> {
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

  async fn start_duplex_proxy(
    connector: Arc<DuplexConnector>,
  ) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    start_duplex_proxy_with_connector(connector).await
  }

  async fn start_duplex_proxy_with_connector<C>(
    connector: Arc<C>,
  ) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>)
  where
    C: Connector<Connection = DuplexStream> + Send + Sync + 'static,
  {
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
        negotiation_timeout: Duration::from_secs(3),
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

  async fn socks5_connect(addr: SocketAddr) -> TcpStream {
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&[5, 1, 0]).await.unwrap();
    let mut greeting = [0; 2];
    client.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, [5, 0]);

    // CONNECT 1.2.3.4:443 using the IPv4 address form.
    client.write_all(&[5, 1, 0, 1, 1, 2, 3, 4, 1, 0xbb]).await.unwrap();
    let mut reply = [0; 10];
    tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut reply))
      .await
      .expect("SOCKS5 CONNECT reply should arrive")
      .unwrap();
    assert_eq!(reply, [5, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
    client
  }

  async fn stop_duplex_proxy(shutdown: watch::Sender<bool>, server: tokio::task::JoinHandle<()>) {
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(4), server)
      .await
      .expect("SOCKS5 proxy should shut down without leaking connection tasks")
      .unwrap();
  }

  #[tokio::test]
  async fn client_disconnect_after_connect_propagates_eof_to_upstream() {
    let (proxy_stream, mut upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(DuplexConnector {
      stream: Mutex::new(Some(proxy_stream)),
    });
    let (addr, shutdown, server) = start_duplex_proxy(connector).await;
    let client = socks5_connect(addr).await;
    drop(client);

    let mut unexpected = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), upstream.read_to_end(&mut unexpected))
      .await
      .expect("client disconnect should propagate EOF to upstream")
      .unwrap();
    assert!(unexpected.is_empty());
    upstream.shutdown().await.unwrap();
    stop_duplex_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn one_channel_io_failure_does_not_interrupt_an_unrelated_channel() {
    let (failed_proxy_stream, failed_peer) = tokio::io::duplex(32);
    drop(failed_peer);
    let (healthy_proxy_stream, mut healthy_peer) = tokio::io::duplex(1024);
    let connector = Arc::new(QueuedDuplexConnector {
      streams: Mutex::new(VecDeque::from([failed_proxy_stream, healthy_proxy_stream])),
    });
    let (addr, shutdown, server) = start_duplex_proxy_with_connector(connector).await;

    // Establish the failing Channel first so the connector hands out streams in a
    // deterministic order. Its peer has already gone away, so tunnel I/O must fail.
    let mut failed_client = socks5_connect(addr).await;
    let mut healthy_client = socks5_connect(addr).await;

    failed_client.write_all(b"trigger-channel-failure").await.unwrap();
    failed_client.shutdown().await.unwrap();
    let mut failed_response = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), failed_client.read_to_end(&mut failed_response))
      .await
      .expect("failed Channel must close its own client connection")
      .unwrap();
    assert!(failed_response.is_empty());

    let request = b"healthy-channel-still-works";
    let response = b"healthy-channel-response";
    healthy_client.write_all(request).await.unwrap();
    healthy_client.shutdown().await.unwrap();
    let mut received_request = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), healthy_peer.read_to_end(&mut received_request))
      .await
      .expect("healthy Channel must continue receiving the complete request")
      .unwrap();
    assert_eq!(received_request, request);
    healthy_peer.write_all(response).await.unwrap();
    healthy_peer.shutdown().await.unwrap();

    let mut received_response = Vec::new();
    tokio::time::timeout(
      Duration::from_secs(3),
      healthy_client.read_to_end(&mut received_response),
    )
    .await
    .expect("healthy Channel must continue returning the complete response")
    .unwrap();
    assert_eq!(received_response, response);

    stop_duplex_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn connect_tunnel_preserves_full_duplex_payloads_and_both_half_closes() {
    let (proxy_stream, upstream) = tokio::io::duplex(1024);
    let connector = Arc::new(DuplexConnector {
      stream: Mutex::new(Some(proxy_stream)),
    });
    let (addr, shutdown, server) = start_duplex_proxy(connector).await;
    let client = socks5_connect(addr).await;

    let client_payload = vec![0x53; 48 * 1024];
    let upstream_payload = vec![0xc9; 40 * 1024];
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut upstream_read, mut upstream_write) = tokio::io::split(upstream);

    tokio::time::timeout(Duration::from_secs(5), async {
      tokio::join!(
        async {
          client_write.write_all(&client_payload).await.unwrap();
          client_write.shutdown().await.unwrap();
        },
        async {
          upstream_write.write_all(&upstream_payload).await.unwrap();
          upstream_write.shutdown().await.unwrap();
        }
      );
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
    stop_duplex_proxy(shutdown, server).await;
  }

  #[tokio::test]
  async fn connect_timeout_is_returned_as_a_socks5_timeout_reply() {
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
        negotiation_timeout: Duration::from_secs(2),
        buffer_size: 1024,
        connection_limit: Arc::new(Semaphore::new(8)),
      },
      Arc::new(FailingConnector),
      Metrics::new(),
      Arc::new(ConnectReporter::new(Duration::ZERO)),
      shutdown_rx,
      tokio_util::sync::CancellationToken::new(),
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&[5, 1, 0]).await.unwrap();
    let mut greeting = [0; 2];
    client.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, [5, 0]);

    // CONNECT 1.2.3.4:443
    client.write_all(&[5, 1, 0, 1, 1, 2, 3, 4, 1, 0xbb]).await.unwrap();
    let mut reply = [0; 10];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, [5, 6, 0, 1, 0, 0, 0, 0, 0, 0]);

    drop(client);
    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), server)
      .await
      .expect("SOCKS5 server should shut down")
      .unwrap();
  }

  #[tokio::test]
  async fn forced_shutdown_cancels_idle_connect_tunnel_and_releases_accounting() {
    let (proxy_stream, _upstream_peer) = tokio::io::duplex(1024);
    let connector = Arc::new(DuplexConnector {
      stream: Mutex::new(Some(proxy_stream)),
    });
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
        negotiation_timeout: Duration::from_secs(2),
        buffer_size: 1024,
        connection_limit: permits.clone(),
      },
      connector,
      metrics.clone(),
      Arc::new(ConnectReporter::new(Duration::ZERO)),
      shutdown_rx,
      force_cancel.clone(),
    ));

    let client = socks5_connect(addr).await;
    tokio::time::timeout(Duration::from_secs(1), async {
      while metrics.snapshot().socks5.active != 1 {
        tokio::task::yield_now().await;
      }
    })
    .await
    .expect("SOCKS5 CONNECT must be accounted as active");

    shutdown_tx.send(true).unwrap();
    assert!(
      tokio::time::timeout(Duration::from_millis(50), async {
        while metrics.snapshot().socks5.active != 0 {
          tokio::task::yield_now().await;
        }
      })
      .await
      .is_err(),
      "idle SOCKS5 tunnel should remain during graceful drain"
    );

    let started = tokio::time::Instant::now();
    force_cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), server)
      .await
      .expect("forced shutdown must cancel SOCKS5 tunnel")
      .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(metrics.snapshot().socks5.active, 0);
    assert_eq!(permits.available_permits(), 1, "SOCKS5 permit must be released");
    drop(client);
  }
}
