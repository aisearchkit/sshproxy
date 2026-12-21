//! HTTP forward proxy.
//!
//! Two request shapes are handled, both over the same listening port:
//!
//! - `CONNECT host:port HTTP/1.1` — used by browsers/clients for HTTPS (and anything
//!   else that wants a raw tunnel). We open an SSH-tunneled TCP connection to the
//!   destination and splice the two connections together byte-for-byte.
//! - Any other method with an absolute-form URI, e.g. `GET http://example.com/ HTTP/1.1`
//!   — a plain forward-proxied HTTP request. We open an SSH-tunneled connection to the
//!   destination, speak HTTP/1.1 to it ourselves, and relay the response back.
//!
//! Plain `https://` URIs in the request line are rejected: without CONNECT there is no
//! way to proxy TLS without terminating it ourselves, which this proxy does not do.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONNECTION, HOST, HeaderMap, HeaderName};
use http::uri::Authority;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, body};
use hyper_util::rt::tokio::TokioIo;
use tokio::net;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::Instant;
use tokio_util::task::TaskTracker;

use crate::async_close::{self, AsyncClose};
use crate::connect_log::ConnectReporter;
use crate::connector::{ConnectError, ConnectTimeouts, Connector};
use crate::inet_addr::InetAddr;
use crate::metrics::{ActiveConnGuard, Metrics};

mod body_progress;
mod forward;
use forward::forward_plain_request;

pub struct Config {
  pub connect_timeouts: ConnectTimeouts,
  pub client_header_timeout: Duration,
  pub request_send_timeout: Duration,
  pub response_header_timeout: Duration,
  pub buffer_size: usize,
  pub connection_limit: Arc<Semaphore>,
}

/// Response body type shared by every code path: `simple_response`'s small in-memory
/// bodies, and the streamed-through body of a proxied upstream response, are both
/// boxed down to this one concrete type so `handle_request` can return either.
type RespBody = BoxBody<Bytes, hyper::Error>;

struct HttpContext<C> {
  conn_nr: u64,
  src: SocketAddr,
  config: Arc<Config>,
  connector: Arc<C>,
  reporter: Arc<ConnectReporter>,
  metrics: Arc<Metrics>,
  permit: Arc<Mutex<Option<OwnedSemaphorePermit>>>,
  conn_guard: Arc<Mutex<Option<ActiveConnGuard>>>,
  background: TaskTracker,
  force_cancel: tokio_util::sync::CancellationToken,
}

impl<C> Clone for HttpContext<C> {
  fn clone(&self) -> Self {
    Self {
      conn_nr: self.conn_nr,
      src: self.src,
      config: self.config.clone(),
      connector: self.connector.clone(),
      reporter: self.reporter.clone(),
      metrics: self.metrics.clone(),
      permit: self.permit.clone(),
      conn_guard: self.conn_guard.clone(),
      background: self.background.clone(),
      force_cancel: self.force_cancel.clone(),
    }
  }
}

pub async fn serve_requests<C: Connector + Sync + Send + 'static>(
  listener: net::TcpListener,
  config: Config,
  connector: Arc<C>,
  metrics: Arc<Metrics>,
  reporter: Arc<ConnectReporter>,
  shutdown: watch::Receiver<bool>,
  force_cancel: tokio_util::sync::CancellationToken,
) {
  let config = Arc::new(config);
  let next_conn_nr = AtomicU64::new(1);
  let background = TaskTracker::new();
  let connection_background = background.clone();
  let connection_shutdown = shutdown.clone();
  let connection_limit = config.connection_limit.clone();

  crate::proxy_listener::serve(
    listener,
    shutdown,
    connection_limit,
    "HTTP",
    force_cancel.clone(),
    move |stream, src, permit, task_cancel| {
      let conn_nr = next_conn_nr.fetch_add(1, Ordering::Relaxed);
      log::debug!("#{conn_nr}: Accepted connection from {src}");
      // Small writes (TLS handshakes, interactive traffic) shouldn't wait for Nagle.
      let _ = stream.set_nodelay(true);
      let context = HttpContext {
        conn_nr,
        src,
        config: config.clone(),
        connector: connector.clone(),
        reporter: reporter.clone(),
        metrics: metrics.clone(),
        permit: Arc::new(Mutex::new(Some(permit))),
        // The gauge follows the TCP connection, including an upgraded CONNECT task.
        conn_guard: Arc::new(Mutex::new(Some(metrics.http_conn_started()))),
        background: connection_background.clone(),
        force_cancel: force_cancel.clone(),
      };
      let task_shutdown = connection_shutdown.clone();
      async move {
        let client_header_timeout = context.config.client_header_timeout;
        let mut builder = Builder::new();
        builder
          .timer(hyper_util::rt::TokioTimer::new())
          .header_read_timeout(client_header_timeout)
          .max_headers(100)
          .max_header_size(64 * 1024);
        let mut connection_shutdown = task_shutdown;
        let mut connection = Box::pin(
          builder
            .serve_connection(
              TokioIo::new(stream),
              service_fn(move |req| handle_request(context.clone(), req)),
            )
            .with_upgrades(),
        );
        let result = loop {
          // A cloned watch receiver starts at the sender's current version. Check the
          // value before awaiting changed() so a racing shutdown signal is not missed.
          if *connection_shutdown.borrow() {
            connection.as_mut().graceful_shutdown();
            break tokio::select! {
              biased;
              _ = task_cancel.cancelled() => Ok(()),
              result = &mut connection => result,
            };
          }
          tokio::select! {
            biased;
            result = &mut connection => break result,
            _ = task_cancel.cancelled() => break Ok(()),
            changed = connection_shutdown.changed() => {
              if changed.is_err() || *connection_shutdown.borrow() {
                // Stop keep-alive reuse but let the current request finish. CONNECT
                // upgrades are tracked separately and continue through the drain.
                connection.as_mut().graceful_shutdown();
                break tokio::select! {
                  biased;
                  _ = task_cancel.cancelled() => Ok(()),
                  result = &mut connection => result,
                };
              }
            }
          }
        };
        if let Err(error) = result {
          if error.is_timeout() {
            log::debug!(
              "#{conn_nr}: HTTP client header read timeout after {:?}; closing connection",
              client_header_timeout
            );
          } else {
            log::error!("#{conn_nr}: HTTP connection failed: {error}");
          }
        }
      }
    },
  )
  .await;

  // Upgraded CONNECT streams outlive their Hyper connection and are tracked separately.
  background.close();
  background.wait().await;
}

/// HTTP status for a failed tunnel attempt: 504 when the destination didn't answer in
/// time, 503 when the SSH link itself is down, 502 otherwise (refused/blocked).
fn status_for(e: &ConnectError) -> u16 {
  match e {
    ConnectError::ShuttingDown => 503,
    ConnectError::OpenTimeout { .. } | ConnectError::SetupTimeout { .. } | ConnectError::Suspended => 504,
    ConnectError::NoSession { .. } | ConnectError::SessionLost { .. } | ConnectError::CapacityExceeded { .. } => 503,
    ConnectError::Rejected { .. } | ConnectError::Blocked { .. } | ConnectError::ChannelOpenTaskFailed { .. } => 502,
  }
}

fn simple_response<B: Into<Bytes>>(code: u16, body: B) -> Response<RespBody> {
  Response::builder()
    .status(code)
    .body(
      Full::new(body.into())
        .map_err(|never: Infallible| match never {})
        .boxed(),
    )
    .unwrap()
}

async fn handle_request<C: Connector + Sync + Send + 'static>(
  context: HttpContext<C>,
  req: Request<body::Incoming>,
) -> Result<Response<RespBody>, hyper::Error> {
  if req.method() == Method::CONNECT {
    handle_connect(context, req).await
  } else {
    Ok(forward_plain_request(context, req).await)
  }
}

/// `CONNECT host:port` — establish a raw tunnel and splice it to the upgraded client
/// connection. The accepted connection's semaphore permit and metric guard move with
/// the upgraded tunnel, so accounting remains correct after Hyper relinquishes it.
async fn handle_connect<C: Connector + Sync + Send + 'static>(
  context: HttpContext<C>,
  req: Request<body::Incoming>,
) -> Result<Response<RespBody>, hyper::Error> {
  let HttpContext {
    conn_nr,
    src,
    config,
    connector,
    reporter,
    metrics,
    permit,
    conn_guard,
    background,
    force_cancel,
  } = context;
  let uri = req.uri();
  if uri.scheme().is_some() {
    return Ok(simple_response(400, "Scheme must not be present"));
  }
  if uri.path_and_query().is_some() {
    return Ok(simple_response(400, "Path must not be present"));
  }
  let dst = match uri.authority() {
    Some(authority) => match InetAddr::from_str(authority.as_str()) {
      Ok(addr) => addr,
      Err(e) => return Ok(simple_response(400, format!("Invalid destination address: {e}"))),
    },
    None => return Ok(simple_response(400, "Authority must be present")),
  };
  let trace = crate::trace::TraceContext::new();
  log::trace!(
    "trace={} #{conn_nr} http_connect request accepted: client={src} destination={dst}",
    trace.id
  );
  let connect_started = Instant::now();
  let conn = match crate::trace::scope(trace, connector.connect(&dst, &src, config.connect_timeouts)).await {
    Ok(conn) => {
      reporter.success(&dst);
      conn
    }
    Err(e) => {
      metrics.record_http_connect_failed();
      reporter.failure("http", conn_nr, trace.id, &dst, &e);
      return Ok(simple_response(
        status_for(&e),
        format!("#{conn_nr}: Failed to connect to {dst}: {e}"),
      ));
    }
  };
  let Some(tunnel_permit) = permit.lock().unwrap().take() else {
    let mut conn = pin!(conn);
    let _ = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await;
    return Ok(simple_response(503, "Connection capacity exhausted"));
  };
  let Some(tunnel_guard) = conn_guard.lock().unwrap().take() else {
    let mut conn = pin!(conn);
    let _ = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await;
    return Ok(simple_response(503, "Connection state unavailable"));
  };
  let buffer_size = config.buffer_size;
  log::info!(
    "CONNECT {dst} · {}",
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  log::trace!(
    "trace={} #{conn_nr} http_connect SSH tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let upgrade_started = Instant::now();
  let tunnel_cancel = force_cancel.clone();
  background.spawn(async move {
    let _tunnel_permit = tunnel_permit;
    let _tunnel_guard = tunnel_guard;
    let upgrade_result = tokio::select! {
      biased;
      _ = tunnel_cancel.cancelled() => None,
      result = hyper::upgrade::on(req) => Some(result),
    };
    match upgrade_result {
      Some(Ok(upgraded)) => {
        log::trace!(
          "trace={} #{conn_nr} HTTP CONNECT client upgrade completed for {dst}; upgrade_wait={}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(upgrade_started.elapsed()),
          crate::log_throttle::human_duration(trace.started_at.elapsed())
        );
        let mut conn = pin!(conn);
        let mut upgraded = TokioIo::new(upgraded);
        let started = Instant::now();
        let copy_result = crate::trace::scope(
          trace,
          crate::tunnel::copy_bidirectional_cancelable(&mut upgraded, &mut conn, buffer_size, &tunnel_cancel),
        )
        .await;
        if copy_result.is_ok() && copy_result.as_ref().is_ok_and(Option::is_none) {
          log::info!(
            "trace={} #{conn_nr}: cancelling HTTP CONNECT tunnel during forced shutdown",
            trace.id
          );
        }
        match copy_result {
          Ok(Some(stats)) => reporter.tunnel_completed(
            "http",
            conn_nr,
            trace.id,
            &dst,
            crate::connect_log::TunnelCompletion {
              stats,
              peer_eof_kind: conn.as_ref().get_ref().peer_eof_kind(),
            },
            started.elapsed(),
          ),
          Err(error) => reporter.tunnel_io_error(
            "http",
            conn_nr,
            trace.id,
            &dst,
            started.elapsed(),
            &crate::connect_log::TunnelIoFailure {
              error,
              peer_eof_kind: conn.as_ref().get_ref().peer_eof_kind(),
            },
          ),
          Ok(None) => {}
        }
        if let Err(e) = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await {
          log::error!(
            "trace={} #{conn_nr}: failed to close downstream connection: {e}",
            trace.id
          );
        }
      }
      Some(Err(e)) => {
        log::warn!(
          "trace={} #{conn_nr}: HTTP CONNECT client upgrade failed for {dst}: {e}",
          trace.id
        );
        let mut conn = pin!(conn);
        if let Err(e) = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await {
          log::error!(
            "trace={} #{conn_nr}: failed to close downstream connection: {e}",
            trace.id
          );
        }
      }
      None => {
        log::info!(
          "trace={} #{conn_nr}: cancelling pending HTTP CONNECT upgrade during forced shutdown",
          trace.id
        );
        let mut conn = pin!(conn);
        if let Err(e) = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await {
          log::error!(
            "trace={} #{conn_nr}: failed to close downstream connection: {e}",
            trace.id
          );
        }
      }
    }
  });
  Ok(simple_response(200, ""))
}

/// Headers that describe a single hop of the request chain, not the request/response
/// itself, and must not be forwarded verbatim to (or from) the upstream server.
/// See RFC 7230 §6.1.
const HOP_BY_HOP_HEADERS: &[&str] = &[
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "proxy-connection",
  "te",
  "trailers",
  "transfer-encoding",
  "upgrade",
];

fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
  let nominated: Vec<HeaderName> = headers
    .get_all(CONNECTION)
    .iter()
    .filter_map(|value| value.to_str().ok())
    .flat_map(|value| value.split(','))
    .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
    .collect();
  for name in nominated {
    headers.remove(name);
  }
  for name in HOP_BY_HOP_HEADERS {
    headers.remove(*name);
  }
}

/// Figures out where a plain (non-CONNECT) request should go: the absolute-form URI
/// (`GET http://host/path HTTP/1.1`, what real forward-proxy clients send) if present,
/// falling back to the `Host` header for clients that send origin-form requests
/// straight at the proxy.
fn destination_authority(req: &Request<body::Incoming>) -> Option<Authority> {
  if let Some(authority) = req.uri().authority() {
    return Some(authority.clone());
  }
  req
    .headers()
    .get(HOST)
    .and_then(|v| v.to_str().ok())
    .and_then(|s| Authority::from_str(s).ok())
}

#[cfg(test)]
#[path = "tests/proxy_http.rs"]
mod tests;
