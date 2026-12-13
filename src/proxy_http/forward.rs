use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use http::header::HOST;
use http_body_util::BodyExt;
use hyper::client::conn::http1 as client_http1;
use hyper::{Request, Response, Uri, body};
use hyper_util::rt::tokio::TokioIo;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout};

use crate::connector::Connector;
use crate::inet_addr::InetAddrOptPort;

use super::body_progress::{BodyCompletion, FlushSignalIo, RequestProgress, ResponseBody, UpstreamTaskGuard};
use super::*;

pub(super) async fn forward_plain_request<C: Connector + Sync + Send + 'static>(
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

  // Validate and rewrite the request completely before opening an SSH channel.
  // In particular, no malformed request may leave a detached upstream driver alive.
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
  // upstream, so do not leave it waiting for a subsequent request.
  req
    .headers_mut()
    .insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
  match authority.as_str().parse() {
    Ok(value) => {
      req.headers_mut().insert(HOST, value);
    }
    Err(_) => return simple_response(400, "Invalid Host header"),
  }

  let trace = crate::trace::TraceContext::new();
  log::trace!(
    "trace={} #{conn_nr} http_forward request: method={} client={src} destination={dst}",
    trace.id,
    req.method()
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
      return simple_response(status_for(&e), format!("#{conn_nr}: Failed to connect to {dst}: {e}"));
    }
  };

  log::info!(
    "HTTP         {dst}  ·  SSH channel {}",
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  log::trace!(
    "trace={} #{conn_nr} http_forward SSH tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let (body_done_tx, mut body_done_rx) = oneshot::channel();
  let progress = Arc::new(RequestProgress::new(body_done_tx));
  let io = TokioIo::new(FlushSignalIo::new(conn, progress.clone()));
  // Hyper's client handshake only constructs its local sender/connection pair; it
  // performs no network I/O. The actual upstream request write is bounded below by
  // request_send_timeout, so do not expose a misleading "upstream handshake" timer.
  let (mut sender, upstream_conn) = match client_http1::handshake(io).await {
    Ok(pair) => pair,
    Err(e) => {
      log::warn!(
        "trace={} #{conn_nr} http_forward failed to initialize upstream HTTP/1 connection for {dst}: {e}",
        trace.id
      );
      return simple_response(
        502,
        format!("#{conn_nr}: Failed to initialize upstream HTTP/1 connection: {e}"),
      );
    }
  };
  // Drives the upstream connection's I/O in the background; `sender.send_request`
  // below is what actually waits for a response.
  let upstream_task = background.spawn(async move {
    if let Err(e) = upstream_conn.await {
      log::debug!("trace={} #{conn_nr}: upstream HTTP connection closed: {e}", trace.id);
    }
  });
  let upstream_guard = UpstreamTaskGuard::new(upstream_task.abort_handle());
  drop(upstream_task);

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
    RequestSendTimeout,
    ResponseHeaderTimeout { waited: Duration },
  }

  let mut body_flushed_at = None;
  let wait_result = tokio::select! {
    biased;
    result = &mut send_request => RequestWait::Response(result),
    body_result = timeout(config.request_send_timeout, &mut body_done_rx) => {
      match body_result {
        Ok(Ok(body_completed_at)) => {
          body_flushed_at = Some(body_completed_at);
          log::trace!(
            "trace={} #{conn_nr} http_forward request flushed to upstream transport for {dst}; request_send_elapsed={}",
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
        Err(_) => RequestWait::RequestSendTimeout,
      }
    }
  };

  let upstream_response = match wait_result {
    RequestWait::Response(Ok(resp)) => {
      let status = resp.status();
      if let Some(body_flushed_at) = body_flushed_at {
        log::trace!(
          "trace={} #{conn_nr} http_forward upstream response headers received for {dst}; status={status}; response_wait={}; request_elapsed={}",
          trace.id,
          crate::log_throttle::human_duration(body_flushed_at.elapsed()),
          crate::log_throttle::human_duration(request_started.elapsed())
        );
      } else {
        log::trace!(
          "trace={} #{conn_nr} http_forward upstream response arrived before request body flush for {dst}; status={status}; request_elapsed={}",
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
    RequestWait::RequestSendTimeout => {
      log::warn!(
        "trace={} #{conn_nr} http_forward request sending timed out for {dst} after {} (request_elapsed={})",
        trace.id,
        crate::log_throttle::human_duration(config.request_send_timeout),
        crate::log_throttle::human_duration(request_started.elapsed())
      );
      return simple_response(504, format!("#{conn_nr}: Upstream request sending timed out"));
    }
    RequestWait::ResponseHeaderTimeout { waited } => {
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
  let body = ResponseBody::new(
    body,
    upstream_guard.into_abort_handle(),
    trace.id,
    conn_nr,
    dst.to_string(),
    parts.status.as_u16(),
    request_started,
  );
  Response::from_parts(parts, body.boxed())
}
