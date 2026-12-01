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
use std::pin::{Pin, pin};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use std::{io, sync::atomic::AtomicBool};

use bytes::Bytes;
use http::header::{CONNECTION, HOST, HeaderMap, HeaderName};
use http::uri::Authority;
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1 as client_http1;
use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, Uri, body};
use hyper_util::rt::tokio::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tokio_util::task::TaskTracker;

use crate::async_close;
use crate::connect_log::ConnectReporter;
use crate::connector::{ConnectError, Connector};
use crate::inet_addr::{InetAddr, InetAddrOptPort};
use crate::metrics::{ActiveConnGuard, Metrics};

pub struct Config {
  pub connect_timeout: Duration,
  pub upstream_handshake_timeout: Duration,
  pub request_body_timeout: Duration,
  pub response_header_timeout: Duration,
  pub buffer_size: usize,
  pub connection_limit: Arc<Semaphore>,
}

/// Response body type shared by every code path: `simple_response`'s small in-memory
/// bodies, and the streamed-through body of a proxied upstream response, are both
/// boxed down to this one concrete type so `handle_request` can return either.
type RespBody = BoxBody<Bytes, hyper::Error>;

/// Tracks when the request body has been consumed and the corresponding upstream
/// write has been flushed. This avoids starting the response deadline merely because
/// Hyper buffered the final body frame internally.
struct RequestProgress {
  body_complete: AtomicBool,
  write_flushed: AtomicBool,
  completed: Mutex<Option<oneshot::Sender<Instant>>>,
}

impl RequestProgress {
  fn new(completed: oneshot::Sender<Instant>) -> Self {
    Self {
      body_complete: AtomicBool::new(false),
      write_flushed: AtomicBool::new(true),
      completed: Mutex::new(Some(completed)),
    }
  }

  fn body_frame_polled(&self) {
    self.write_flushed.store(false, Ordering::Release);
  }

  fn body_stream_complete(&self) {
    self.body_complete.store(true, Ordering::Release);
    self.maybe_complete();
  }

  fn write_flushed(&self) {
    self.write_flushed.store(true, Ordering::Release);
    self.maybe_complete();
  }

  fn maybe_complete(&self) {
    if self.body_complete.load(Ordering::Acquire)
      && self.write_flushed.load(Ordering::Acquire)
      && let Some(completed) = self.completed.lock().unwrap().take()
    {
      let _ = completed.send(Instant::now());
    }
  }
}

/// Observes the upstream HTTP client's flush after the request body stream ends.
struct FlushSignalIo<T> {
  inner: Pin<Box<T>>,
  progress: Arc<RequestProgress>,
}

impl<T> FlushSignalIo<T> {
  fn new(inner: T, progress: Arc<RequestProgress>) -> Self {
    Self {
      inner: Box::pin(inner),
      progress,
    }
  }
}

impl<T: AsyncRead> AsyncRead for FlushSignalIo<T> {
  fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
    self.get_mut().inner.as_mut().poll_read(cx, buf)
  }
}

impl<T: AsyncWrite> AsyncWrite for FlushSignalIo<T> {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    self.get_mut().inner.as_mut().poll_write(cx, buf)
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    match this.inner.as_mut().poll_flush(cx) {
      Poll::Ready(Ok(())) => {
        this.progress.write_flushed();
        Poll::Ready(Ok(()))
      }
      other => other,
    }
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.get_mut().inner.as_mut().poll_shutdown(cx)
  }
}

/// Wraps an incoming request body without buffering it; the shared progress tracker
/// is completed only after the final frame has been consumed and the upstream writer
/// has flushed it.
struct BodyCompletion<B> {
  inner: Pin<Box<B>>,
  progress: Arc<RequestProgress>,
}

impl<B> BodyCompletion<B> {
  fn new(inner: B, progress: Arc<RequestProgress>) -> Self {
    Self {
      inner: Box::pin(inner),
      progress,
    }
  }
}

impl<B> HttpBody for BodyCompletion<B>
where
  B: HttpBody,
{
  type Data = B::Data;
  type Error = B::Error;

  fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let this = self.get_mut();
    match this.inner.as_mut().poll_frame(cx) {
      Poll::Ready(Some(Ok(frame))) => {
        this.progress.body_frame_polled();
        Poll::Ready(Some(Ok(frame)))
      }
      Poll::Ready(None) => {
        this.progress.body_stream_complete();
        Poll::Ready(None)
      }
      other => other,
    }
  }

  fn is_end_stream(&self) -> bool {
    self.progress.body_complete.load(Ordering::Acquire)
  }

  fn size_hint(&self) -> SizeHint {
    self.inner.as_ref().get_ref().size_hint()
  }
}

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
        tasks.spawn(async move {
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
            .header_read_timeout(Duration::from_secs(30))
            .max_headers(100)
            .max_header_size(64 * 1024);
          if let Err(e) = builder
            .serve_connection(
              TokioIo::new(stream),
              service_fn(move |req| handle_request(context.clone(), req)),
            )
            .with_upgrades()
            .await
          {
            log::error!("#{conn_nr}: Failed to serve connection: {e}");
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
    ConnectError::OpenTimeout { .. } | ConnectError::Suspended => 504,
    ConnectError::NoSession { .. } | ConnectError::SessionLost { .. } | ConnectError::CapacityExceeded { .. } => 503,
    ConnectError::Rejected { .. } | ConnectError::Blocked { .. } => 502,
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
  log::info!(
    "trace={} #{conn_nr} http_connect request accepted: client={src} destination={dst}",
    trace.id
  );
  let connect_started = Instant::now();
  let conn = match crate::trace::scope(trace, connector.connect(&dst, &src, config.connect_timeout)).await {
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
        log::info!(
          "trace={} #{conn_nr} HTTP CONNECT client upgrade completed for {dst}; upgrade_wait={}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(upgrade_started.elapsed()),
          crate::log_throttle::human_duration(trace.started_at.elapsed())
        );
        let mut conn = pin!(conn);
        let mut upgraded = TokioIo::new(upgraded);
        let started = Instant::now();
        match crate::tunnel::copy_bidirectional(&mut upgraded, &mut conn, buffer_size).await {
          Ok(stats) => reporter.tunnel_completed("http", conn_nr, trace.id, &dst, stats, started.elapsed()),
          Err(e) => reporter.tunnel_io_error("http", conn_nr, trace.id, &dst, started.elapsed(), &e),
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

async fn forward_plain_request<C: Connector + Sync + Send + 'static>(
  context: HttpContext<C>,
  mut req: Request<body::Incoming>,
) -> Response<RespBody> {
  let HttpContext {
    conn_nr,
    src,
    config,
    connector,
    reporter,
    metrics,
    background,
    ..
  } = context;
  if let Some(scheme) = req.uri().scheme_str()
    && scheme != "http"
  {
    return simple_response(400, format!("Unsupported scheme `{scheme}`; use CONNECT for HTTPS"));
  }
  let Some(authority) = destination_authority(&req) else {
    return simple_response(400, "Missing destination host");
  };
  let dst = match InetAddrOptPort::from_str(authority.as_str()) {
    Ok(addr) => addr.with_default_port(80),
    Err(e) => return simple_response(400, format!("Invalid destination address: {e}")),
  };

  let trace = crate::trace::TraceContext::new();
  log::info!(
    "trace={} #{conn_nr} http_forward request: method={} client={src} destination={dst}",
    trace.id,
    req.method()
  );
  let connect_started = Instant::now();
  let conn = match crate::trace::scope(trace, connector.connect(&dst, &src, config.connect_timeout)).await {
    Ok(conn) => {
      reporter.success(&dst);
      conn
    }
    Err(e) => {
      metrics.record_http_connect_failed();
      reporter.failure("http", conn_nr, trace.id, &dst, &e);
      return simple_response(status_for(&e), format!("#{conn_nr}: Failed to connect to {dst}: {e}"));
    }
  };

  log::info!(
    "trace={} #{conn_nr} http_forward SSH tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let (body_done_tx, mut body_done_rx) = oneshot::channel();
  let progress = Arc::new(RequestProgress::new(body_done_tx));
  let io = TokioIo::new(FlushSignalIo::new(conn, progress.clone()));
  let (mut sender, upstream_conn) = match timeout(config.upstream_handshake_timeout, client_http1::handshake(io)).await
  {
    Ok(Ok(pair)) => pair,
    Ok(Err(e)) => {
      log::warn!(
        "trace={} #{conn_nr} http_forward upstream HTTP handshake failed for {dst}: {e}",
        trace.id
      );
      return simple_response(502, format!("#{conn_nr}: Upstream handshake failed: {e}"));
    }
    Err(_) => {
      log::warn!(
        "trace={} #{conn_nr} http_forward upstream HTTP handshake timed out for {dst}",
        trace.id
      );
      return simple_response(504, format!("#{conn_nr}: Upstream handshake timed out"));
    }
  };
  // Drives the upstream connection's I/O in the background; `sender.send_request`
  // below is what actually waits for a response.
  let upstream_task = background.spawn(async move {
    if let Err(e) = upstream_conn.await {
      log::debug!("trace={} #{conn_nr}: upstream HTTP connection closed: {e}", trace.id);
    }
  });
  let upstream_abort = upstream_task.abort_handle();
  drop(upstream_task);

  // Absolute-form URIs are only valid in the request line sent *to* a proxy; the
  // request we forward needs origin-form, like a normal client would send directly
  // to the upstream server.
  let path_and_query = req
    .uri()
    .path_and_query()
    .map(|pq| pq.as_str())
    .unwrap_or("/")
    .to_owned();
  match Uri::from_str(&path_and_query) {
    Ok(uri) => *req.uri_mut() = uri,
    Err(e) => return simple_response(400, format!("Invalid request path: {e}")),
  }
  strip_hop_by_hop_headers(req.headers_mut());
  // Each forwarded request gets its own fresh SSH-tunneled connection to the
  // upstream (mirrors how CONNECT/SOCKS5 handle every incoming connection here), so
  // tell the upstream not to keep it open waiting for a next request that won't come.
  req
    .headers_mut()
    .insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
  match authority.as_str().parse() {
    Ok(value) => {
      req.headers_mut().insert(HOST, value);
    }
    Err(_) => return simple_response(400, "Invalid Host header"),
  }

  // Distinguish consuming the incoming request body from waiting for upstream
  // response headers. Hyper drives body transmission on the connection task while
  // send_request waits for the response, so one timeout around send_request conflates
  // these two materially different phases.
  let request_started = Instant::now();
  let (parts, body) = req.into_parts();
  let body = BodyCompletion::new(body, progress);
  let req = Request::from_parts(parts, body);
  let send_request = sender.send_request(req);
  tokio::pin!(send_request);

  enum RequestWait {
    Response(Result<Response<body::Incoming>, hyper::Error>),
    RequestBodyTimeout,
    ResponseHeaderTimeout { waited: Duration },
  }

  let mut body_flushed_at = None;
  let wait_result = tokio::select! {
    biased;
    result = &mut send_request => RequestWait::Response(result),
    body_result = timeout(config.request_body_timeout, &mut body_done_rx) => {
      match body_result {
        Ok(Ok(body_completed_at)) => {
          body_flushed_at = Some(body_completed_at);
          log::info!(
            "trace={} #{conn_nr} http_forward request body flushed to upstream transport for {dst}; body_elapsed={}",
            trace.id,
            crate::log_throttle::human_duration(body_completed_at.duration_since(request_started))
          );
          match timeout(config.response_header_timeout, &mut send_request).await {
            Ok(result) => RequestWait::Response(result),
            Err(_) => RequestWait::ResponseHeaderTimeout { waited: body_completed_at.elapsed() },
          }
        }
        Ok(Err(_)) => {
          // Hyper may drop the body after an early upstream response. Keep waiting for
          // that response rather than treating the dropped body as an upload failure.
          log::debug!(
            "trace={} #{conn_nr} http_forward request body stream ended before completion notification for {dst}",
            trace.id
          );
          let response_started = Instant::now();
          match timeout(config.response_header_timeout, &mut send_request).await {
            Ok(result) => RequestWait::Response(result),
            Err(_) => RequestWait::ResponseHeaderTimeout { waited: response_started.elapsed() },
          }
        }
        Err(_) => RequestWait::RequestBodyTimeout,
      }
    }
  };

  let upstream_response = match wait_result {
    RequestWait::Response(Ok(resp)) => {
      if let Some(body_flushed_at) = body_flushed_at {
        log::info!(
          "trace={} #{conn_nr} http_forward upstream response headers received for {dst}; response_wait={}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(body_flushed_at.elapsed()),
          crate::log_throttle::human_duration(request_started.elapsed())
        );
      } else {
        log::info!(
          "trace={} #{conn_nr} http_forward upstream response arrived before request body flush for {dst}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(request_started.elapsed())
        );
      }
      resp
    }
    RequestWait::Response(Err(e)) => {
      log::warn!(
        "trace={} #{conn_nr} http_forward upstream request failed for {dst}: {e}",
        trace.id
      );
      return simple_response(502, format!("#{conn_nr}: Upstream request failed: {e}"));
    }
    RequestWait::RequestBodyTimeout => {
      upstream_abort.abort();
      log::warn!(
        "trace={} #{conn_nr} http_forward request body forwarding timed out for {dst} after {} (request_elapsed={})",
        trace.id,
        crate::log_throttle::human_duration(config.request_body_timeout),
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return simple_response(504, format!("#{conn_nr}: Upstream request body forwarding timed out"));
    }
    RequestWait::ResponseHeaderTimeout { waited } => {
      upstream_abort.abort();
      log::warn!(
        "trace={} #{conn_nr} http_forward waiting for upstream response headers timed out for {dst} after {} (request_elapsed={})",
        trace.id,
        crate::log_throttle::human_duration(waited),
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return simple_response(
        504,
        format!("#{conn_nr}: Timed out waiting for upstream response headers"),
      );
    }
  };

  let (mut parts, body) = upstream_response.into_parts();
  strip_hop_by_hop_headers(&mut parts.headers);
  Response::from_parts(parts, body.boxed())
}

#[cfg(test)]
mod header_tests {
  use super::*;

  #[test]
  fn maps_each_connector_failure_to_the_expected_http_status() {
    let cases = [
      (ConnectError::OpenTimeout { waited: Duration::ZERO }, 504),
      (ConnectError::Suspended, 504),
      (ConnectError::NoSession { waited: Duration::ZERO }, 503),
      (ConnectError::SessionLost { detail: "lost".into() }, 503),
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
      _timeout: Duration,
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
        connect_timeout: Duration::from_secs(1),
        upstream_handshake_timeout: Duration::from_secs(3),
        request_body_timeout: Duration::from_secs(3),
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

  async fn stop_proxy(shutdown: watch::Sender<bool>, server: tokio::task::JoinHandle<()>) {
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(4), server)
      .await
      .expect("HTTP proxy should shut down without leaking connection tasks")
      .unwrap();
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
        connect_timeout: Duration::from_secs(1),
        upstream_handshake_timeout: Duration::from_secs(1),
        request_body_timeout: Duration::from_secs(2),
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
