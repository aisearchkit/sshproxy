//! SOCKS5 forward proxy (via `fast-socks5`), `TCPConnect` only. Structurally mirrors
//! `proxy_http`'s CONNECT handling: negotiate, resolve the destination, hand it to a
//! `Connector`, then `copy_bidirectional` until either side closes.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::ops::Add;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fast_socks5::server::Socks5ServerProtocol;
use fast_socks5::util::target_addr::TargetAddr;
use fast_socks5::{ReplyError, Socks5Command};
use tokio::net::{self, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};

use crate::async_close::{self, AsyncClose};
use crate::connect_log::ConnectReporter;
use crate::connector::{ConnectError, Connector};
use crate::inet_addr::{HostAddr, InetAddr};
use crate::metrics::Metrics;

pub struct Config {
  pub connect_timeout: Duration,
  pub negotiation_timeout: Duration,
  pub buffer_size: usize,
  pub connection_limit: Arc<Semaphore>,
}

pub async fn serve_requests<C: Connector + Sync + Send + 'static>(
  listener: net::TcpListener,
  config: Config,
  connector: Arc<C>,
  metrics: Arc<Metrics>,
  reporter: Arc<ConnectReporter>,
  mut shutdown: watch::Receiver<bool>,
) {
  let config = Arc::new(config);
  let next_conn_nr = AtomicU64::new(1);
  let mut accept_backoff = Duration::from_millis(10);
  let mut tasks = JoinSet::new();
  loop {
    let accepted = tokio::select! {
      biased;
      changed = shutdown.changed() => {
        if changed.is_err() || *shutdown.borrow() { break; }
        continue;
      }
      Some(result) = tasks.join_next(), if !tasks.is_empty() => {
        if let Err(error) = result { log::error!("SOCKS5 connection task failed: {error}"); }
        continue;
      }
      result = listener.accept() => result,
    };
    match accepted {
      Ok((stream, src)) => {
        accept_backoff = Duration::from_millis(10);
        let permit = tokio::select! {
          biased;
          changed = shutdown.changed() => {
            let _ = changed;
            drop(stream);
            break;
          }
          permit = config.connection_limit.clone().acquire_owned() => match permit {
            Ok(permit) => permit,
            Err(_) => { drop(stream); break; }
          }
        };
        let conn_nr = next_conn_nr.fetch_add(1, Ordering::Relaxed);
        let trace = crate::trace::TraceContext::new();
        log::info!(
          "trace={} #{conn_nr}: accepted SOCKS5 TCP connection from {src}",
          trace.id
        );
        // Small writes (TLS handshakes, interactive traffic) shouldn't wait for Nagle.
        let _ = stream.set_nodelay(true);
        let config = config.clone();
        let connector = connector.clone();
        let reporter = reporter.clone();
        let conn_guard = metrics.socks5_conn_started();
        let metrics = metrics.clone();
        tasks.spawn(async move {
          let _permit = permit;
          handle_request(
            RequestMeta { conn_nr, trace, src },
            config,
            stream,
            connector,
            reporter,
            metrics,
          )
          .await;
          drop(conn_guard); // held for the connection's whole lifetime, not just to construct it
        });
      }
      Err(e) => {
        log::error!(
          "Failed to accept incoming SOCKS5 connection: {e}; retrying in {}ms",
          accept_backoff.as_millis()
        );
        tokio::select! {
          _ = shutdown.changed() => break,
          _ = tokio::time::sleep(accept_backoff) => {},
        }
        accept_backoff = accept_backoff.saturating_mul(2).min(Duration::from_secs(1));
      }
    }
  }
  // Stop accepting immediately; existing connection tasks are drained below.
  drop(listener);
  while let Some(result) = tasks.join_next().await {
    if let Err(error) = result {
      log::error!("SOCKS5 connection task failed during shutdown: {error}");
    }
  }
}

static REPLY_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

/// What to tell the SOCKS5 client. Timeouts are reported as such; an SSH link that is
/// down is a general proxy failure rather than anything about the destination.
fn reply_error_for(e: &ConnectError) -> ReplyError {
  match e {
    ConnectError::OpenTimeout { .. } | ConnectError::Suspended | ConnectError::NoSession { .. } => {
      ReplyError::ConnectionTimeout
    }
    ConnectError::SessionLost { .. } | ConnectError::CapacityExceeded { .. } => ReplyError::GeneralFailure,
    ConnectError::Blocked { .. } => ReplyError::ConnectionNotAllowed,
    ConnectError::Rejected { .. } => ReplyError::ConnectionRefused,
  }
}

async fn close_conn<C: AsyncClose + Unpin>(conn_nr: u64, trace_id: u64, mut conn: C) {
  if let Err(e) = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await {
    log::error!("trace={trace_id} #{conn_nr}: failed to close downstream connection: {e}");
  }
}

struct RequestMeta {
  conn_nr: u64,
  trace: crate::trace::TraceContext,
  src: SocketAddr,
}

async fn handle_request<C: Connector + Sync + Send + 'static>(
  request: RequestMeta,
  config: Arc<Config>,
  stream: TcpStream,
  connector: Arc<C>,
  reporter: Arc<ConnectReporter>,
  metrics: Arc<Metrics>,
) {
  let RequestMeta { conn_nr, trace, src } = request;
  let request_started = Instant::now();
  let req_deadline = request_started.add(config.negotiation_timeout);
  let proto = match timeout_at(req_deadline, Socks5ServerProtocol::accept_no_auth(stream)).await {
    Ok(Ok(proto)) => proto,
    Ok(Err(e)) => {
      log::warn!(
        "trace={} #{conn_nr}: SOCKS5 negotiation failed after {}: {e}",
        trace.id,
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return;
    }
    Err(_) => {
      log::warn!(
        "trace={} #{conn_nr}: SOCKS5 negotiation timed out after {}",
        trace.id,
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return;
    }
  };
  let (proto, dst) = match timeout_at(req_deadline, proto.read_command()).await {
    Ok(Ok((proto, command, dst))) => {
      if command != Socks5Command::TCPConnect {
        log::warn!("trace={} #{conn_nr}: unsupported SOCKS5 command {command:?}", trace.id);
        let _ = proto.reply_error(&ReplyError::CommandNotSupported).await;
        return;
      }
      (
        proto,
        match dst {
          TargetAddr::Ip(addr) => InetAddr {
            host: HostAddr::from(addr.ip()),
            port: addr.port(),
          },
          TargetAddr::Domain(name, port) => InetAddr {
            host: HostAddr::Name(name),
            port,
          },
        },
      )
    }
    Ok(Err(e)) => {
      log::warn!(
        "trace={} #{conn_nr}: failed to read SOCKS5 command after {}: {e}",
        trace.id,
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return;
    }
    Err(_) => {
      log::warn!(
        "trace={} #{conn_nr}: SOCKS5 request timed out before command after {}",
        trace.id,
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return;
    }
  };
  log::info!(
    "trace={} #{conn_nr} socks5 request parsed: client={src} destination={dst}; negotiation_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(request_started.elapsed())
  );
  log::debug!("trace={} #{conn_nr}: starting SSH destination connect", trace.id);
  let connect_started = Instant::now();
  let conn = match crate::trace::scope(trace, connector.connect(&dst, &src, config.connect_timeout)).await {
    Ok(conn) => {
      reporter.success(&dst);
      conn
    }
    Err(e) => {
      metrics.record_socks5_connect_failed();
      reporter.failure("socks5", conn_nr, trace.id, &dst, &e);
      let reply = reply_error_for(&e);
      log::warn!(
        "trace={} #{conn_nr}: returning SOCKS5 failure reply {reply:?} for {dst}",
        trace.id
      );
      let _ = timeout(config.negotiation_timeout, proto.reply_error(&reply)).await;
      return;
    }
  };
  let mut stream = match timeout(config.negotiation_timeout, proto.reply_success(REPLY_ADDR)).await {
    Ok(Ok(stream)) => stream,
    Ok(Err(e)) => {
      log::warn!(
        "trace={} #{conn_nr}: failed to send SOCKS5 success reply (client gone?): {e}",
        trace.id
      );
      let conn = pin!(conn);
      close_conn(conn_nr, trace.id, conn).await;
      return;
    }
    Err(_) => {
      log::warn!("trace={} #{conn_nr}: timed out sending SOCKS5 success reply", trace.id);
      let conn = pin!(conn);
      close_conn(conn_nr, trace.id, conn).await;
      return;
    }
  };
  log::info!(
    "trace={} #{conn_nr} socks5 tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let mut conn = pin!(conn);
  let buffer_size = config.buffer_size;
  let started = Instant::now();
  match crate::tunnel::copy_bidirectional(&mut stream, &mut conn, buffer_size).await {
    Ok(stats) => reporter.tunnel_completed("socks5", conn_nr, trace.id, &dst, stats, started.elapsed()),
    Err(e) => reporter.tunnel_io_error("socks5", conn_nr, trace.id, &dst, started.elapsed(), &e),
  }
  close_conn(conn_nr, trace.id, conn).await;
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::Mutex;
  use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

  #[test]
  fn maps_connector_failures_to_socks5_reply_codes() {
    let cases = [
      (
        ConnectError::OpenTimeout { waited: Duration::ZERO },
        ReplyError::ConnectionTimeout,
      ),
      (ConnectError::Suspended, ReplyError::ConnectionTimeout),
      (
        ConnectError::NoSession { waited: Duration::ZERO },
        ReplyError::ConnectionTimeout,
      ),
      (
        ConnectError::SessionLost { detail: "lost".into() },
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
      _timeout: Duration,
    ) -> Result<Self::Connection, ConnectError> {
      Err(ConnectError::OpenTimeout {
        waited: Duration::from_secs(1),
      })
    }
  }

  struct DuplexConnector {
    stream: Mutex<Option<DuplexStream>>,
  }

  impl Connector for DuplexConnector {
    type Connection = DuplexStream;

    async fn connect(
      &self,
      _dst: &InetAddr,
      _src: &SocketAddr,
      _timeout: Duration,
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
    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(serve_requests(
      listener,
      Config {
        connect_timeout: Duration::from_secs(1),
        negotiation_timeout: Duration::from_secs(3),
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
        connect_timeout: Duration::from_secs(1),
        negotiation_timeout: Duration::from_secs(2),
        buffer_size: 1024,
        connection_limit: Arc::new(Semaphore::new(8)),
      },
      Arc::new(FailingConnector),
      Metrics::new(),
      Arc::new(ConnectReporter::new(Duration::ZERO)),
      shutdown_rx,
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
}
