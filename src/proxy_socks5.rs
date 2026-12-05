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
use crate::connector::{ConnectError, ConnectTimeouts, Connector};
use crate::inet_addr::{HostAddr, InetAddr};
use crate::metrics::Metrics;

pub struct Config {
  pub connect_timeouts: ConnectTimeouts,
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
        log::trace!(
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
    ConnectError::ShuttingDown => ReplyError::GeneralFailure,
    ConnectError::OpenTimeout { .. } | ConnectError::SetupTimeout { .. } | ConnectError::Suspended => {
      ReplyError::ConnectionTimeout
    }
    ConnectError::NoSession { .. }
    | ConnectError::SessionLost { .. }
    | ConnectError::ChannelOpenTaskFailed { .. }
    | ConnectError::CapacityExceeded { .. } => ReplyError::GeneralFailure,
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
        match timeout(
          config.negotiation_timeout,
          proto.reply_error(&ReplyError::CommandNotSupported),
        )
        .await
        {
          Ok(Ok(())) => {}
          Ok(Err(error)) => log::debug!(
            "trace={} #{conn_nr}: failed to send SOCKS5 unsupported-command reply: {error}",
            trace.id
          ),
          Err(_) => log::warn!(
            "trace={} #{conn_nr}: timed out sending SOCKS5 unsupported-command reply",
            trace.id
          ),
        }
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
  log::trace!(
    "trace={} #{conn_nr} socks5 request parsed: client={src} destination={dst}; negotiation_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(request_started.elapsed())
  );
  log::debug!("trace={} #{conn_nr}: starting SSH destination connect", trace.id);
  let connect_started = Instant::now();
  let conn = match crate::trace::scope(trace, connector.connect(&dst, &src, config.connect_timeouts)).await {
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
  log::trace!(
    "trace={} #{conn_nr} socks5 tunnel established for {dst}; connect_elapsed={}",
    trace.id,
    crate::log_throttle::human_duration(connect_started.elapsed())
  );
  let mut conn = pin!(conn);
  let buffer_size = config.buffer_size;
  let started = Instant::now();
  match crate::tunnel::copy_bidirectional(&mut stream, &mut conn, buffer_size).await {
    Ok(stats) => reporter.tunnel_completed(
      "socks5",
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
      "socks5",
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
  close_conn(conn_nr, trace.id, conn).await;
}

#[cfg(test)]
#[path = "proxy_socks5/tests.rs"]
mod tests;
