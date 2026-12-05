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
use tokio::task::JoinSet;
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
    }
  }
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
  let background = TaskTracker::new();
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
        if let Err(error) = result { log::error!("HTTP connection task failed: {error}"); }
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
        log::debug!("#{conn_nr}: Accepted connection from {src}");
        let _ = stream.set_nodelay(true);
        let config = config.clone();
        let connector = connector.clone();
        let reporter = reporter.clone();
        // One TCP connection can carry many HTTP requests (keep-alive), so the
        // active-connection gauge is scoped to the whole spawned task -- one
        // increment per accepted TCP connection, not per request handled on it.
        let conn_guard = Arc::new(Mutex::new(Some(metrics.http_conn_started())));
        let metrics = metrics.clone();
        let task_background = background.clone();
        let task_shutdown = shutdown.clone();
        tasks.spawn(async move {
          let client_header_timeout = config.client_header_timeout;
          let context = HttpContext {
            conn_nr,
            src,
            config,
            connector,
            reporter,
            metrics,
            permit: Arc::new(Mutex::new(Some(permit))),
            conn_guard,
            background: task_background,
          };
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
            // A cloned watch receiver starts at the sender's current version. If the
            // shutdown signal arrived between accept and this clone, `changed()` alone
            // would wait for a *future* update and miss the already-true state.
            if *connection_shutdown.borrow() {
              connection.as_mut().graceful_shutdown();
              break connection.await;
            }
            tokio::select! {
              biased;
              result = &mut connection => break result,
              changed = connection_shutdown.changed() => {
                if changed.is_err() || *connection_shutdown.borrow() {
                  // Stop keep-alive reuse, but let the current request finish. If this
                  // connection has already upgraded to CONNECT, Hyper has handed the
                  // stream to the separately tracked tunnel task and is already done.
                  connection.as_mut().graceful_shutdown();
                  break connection.await;
                }
              }
            }
          };
          if let Err(e) = result {
            if e.is_timeout() {
              // The only Hyper connection-level timeout configured here is
              // `header_read_timeout`: an idle keep-alive peer did not begin its
              // next request in time, or sent an incomplete header. This is a
              // normal connection-reaping path, not an upstream/proxy failure.
              log::debug!(
                "#{conn_nr}: HTTP client header read timeout after {:?}; closing connection",
                client_header_timeout
              );
            } else {
              log::error!("#{conn_nr}: HTTP connection failed: {e}");
            }
          }
        });
      }
      Err(e) => {
        log::error!(
          "Failed to accept incoming HTTP connection: {e}; retrying in {}ms",
          accept_backoff.as_millis()
        );
        tokio::select! {
          _ = shutdown.changed() => break,
          _ = tokio::time::sleep(accept_backoff) => {},
        }
        accept_backoff = accept_backoff.saturating_mul(2).min(Duration::from_secs(1));
      }
    };
  }
  // Stop accepting immediately; existing connection tasks are drained below.
  drop(listener);
  while let Some(result) = tasks.join_next().await {
    if let Err(error) = result {
      log::error!("HTTP connection task failed during shutdown: {error}");
    }
  }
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
  log::trace!(
    "trace={} #{conn_nr} http_connect SSH tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let upgrade_started = Instant::now();
  background.spawn(async move {
    let _tunnel_permit = tunnel_permit;
    let _tunnel_guard = tunnel_guard;
    match hyper::upgrade::on(req).await {
      Ok(upgraded) => {
        log::trace!(
          "trace={} #{conn_nr} HTTP CONNECT client upgrade completed for {dst}; upgrade_wait={}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(upgrade_started.elapsed()),
          crate::log_throttle::human_duration(trace.started_at.elapsed())
        );
        let mut conn = pin!(conn);
        let mut upgraded = TokioIo::new(upgraded);
        let started = Instant::now();
        match crate::tunnel::copy_bidirectional(&mut upgraded, &mut conn, buffer_size).await {
          Ok(stats) => reporter.tunnel_completed(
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
        }
        if let Err(e) = async_close::close_with_timeout(&mut conn, Duration::from_secs(3)).await {
          log::error!(
            "trace={} #{conn_nr}: failed to close downstream connection: {e}",
            trace.id
          );
        }
      }
      Err(e) => {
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
#[path = "proxy_http/tests.rs"]
mod tests;
