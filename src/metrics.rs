//! A `/metrics` HTTP endpoint (Prometheus text exposition format -- plain enough to
//! also just `curl` and read) exposing resource usage and connection/reconnect
//! counters.
//!
//! The specific motivation: this project spent a while chasing log-storm symptoms
//! of an unbounded `HashMap` (the SSH connector's poison-list) and a runaway
//! reconnect loop, both of which were only inferable from log volume after the
//! fact. `sshproxy_ssh_poisoned_destinations`, `sshproxy_ssh_reconnects_total`, and
//! `sshproxy_process_resident_memory_bytes` here are exactly the numbers that would
//! have made those visible in real time instead.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Request, Response, body};
use hyper_util::rt::tokio::TokioIo;
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

const ORD: Ordering = Ordering::Relaxed;

enum ConnKind {
  Socks5,
  Http,
}

/// Decrements the matching active-connection gauge when dropped, so "currently
/// open" stays correct however the connection ends -- normal completion, an early
/// `return`, or a panic unwinding through it.
pub struct ActiveConnGuard {
  metrics: Arc<Metrics>,
  kind: ConnKind,
}

impl Drop for ActiveConnGuard {
  fn drop(&mut self) {
    let gauge = match self.kind {
      ConnKind::Socks5 => &self.metrics.socks5_active,
      ConnKind::Http => &self.metrics.http_active,
    };
    gauge.fetch_sub(1, ORD);
  }
}

#[derive(Clone, Copy, Default)]
pub struct ConnStats {
  pub active: u64,
  pub total: u64,
  pub failed: u64,
}

/// What the interactive status bar needs, read in one go.
pub struct Snapshot {
  pub ssh_up: bool,
  /// How long the SSH session has been in its current state (up, or down/connecting).
  pub ssh_state_for: Duration,
  pub ssh_sessions_total: u64,
  pub ssh_connect_failures: u32,
  pub ssh_poisoned: usize,
  pub socks5: ConnStats,
  pub http: ConnStats,
  pub tx_bytes: u64,
  pub rx_bytes: u64,
  pub uptime: Duration,
}

pub struct Metrics {
  process_start: Instant,
  socks5_active: AtomicI64,
  socks5_total: AtomicU64,
  socks5_failed: AtomicU64,
  http_active: AtomicI64,
  http_total: AtomicU64,
  http_failed: AtomicU64,
  ssh_session_up: AtomicBool,
  ssh_session_established_at: std::sync::Mutex<Option<Instant>>,
  ssh_session_established_before: AtomicBool,
  ssh_reconnects_total: AtomicU64,
  /// Sessions established so far, first one included (the session number shown in the UI).
  ssh_sessions_total: AtomicU64,
  /// Failed connection attempts since the last time a session was up.
  ssh_connect_failures: AtomicU32,
  /// When `ssh_session_up` last changed (process start until the first session).
  ssh_state_since: std::sync::Mutex<Instant>,
  /// Payload bytes sent into / received from the SSH tunnel by all proxied connections.
  tx_bytes: AtomicU64,
  rx_bytes: AtomicU64,
  /// Evaluated at scrape time: entries in the connector's poison list stay around
  /// after their cooldown ends (to escalate a repeat offender), so a counter updated
  /// only on changes would keep reporting expired ones.
  ssh_poisoned_destinations: std::sync::Mutex<Option<Box<dyn Fn() -> usize + Send + Sync>>>,
  ssh_channel_open_in_flight: AtomicI64,
  ssh_channel_open_started_total: AtomicU64,
  ssh_channel_open_confirmed_total: AtomicU64,
  ssh_channel_open_rejected_total: AtomicU64,
  ssh_channel_open_errors_total: AtomicU64,
  ssh_channel_open_timeouts_total: AtomicU64,
  ssh_channel_open_late_responses_total: AtomicU64,
  ssh_channel_open_duration_count: AtomicU64,
  ssh_channel_open_duration_sum_nanos: AtomicU64,
  ssh_channel_open_duration_buckets: [AtomicU64; 9],
}

#[derive(Clone, Copy)]
pub enum ChannelOpenOutcome {
  Confirmed,
  Rejected,
  Error,
}

impl Metrics {
  pub fn new() -> Arc<Metrics> {
    Arc::new(Metrics {
      process_start: Instant::now(),
      socks5_active: AtomicI64::new(0),
      socks5_total: AtomicU64::new(0),
      socks5_failed: AtomicU64::new(0),
      http_active: AtomicI64::new(0),
      http_total: AtomicU64::new(0),
      http_failed: AtomicU64::new(0),
      ssh_session_up: AtomicBool::new(false),
      ssh_session_established_at: std::sync::Mutex::new(None),
      ssh_session_established_before: AtomicBool::new(false),
      ssh_reconnects_total: AtomicU64::new(0),
      ssh_sessions_total: AtomicU64::new(0),
      ssh_connect_failures: AtomicU32::new(0),
      ssh_state_since: std::sync::Mutex::new(Instant::now()),
      tx_bytes: AtomicU64::new(0),
      rx_bytes: AtomicU64::new(0),
      ssh_poisoned_destinations: std::sync::Mutex::new(None),
      ssh_channel_open_in_flight: AtomicI64::new(0),
      ssh_channel_open_started_total: AtomicU64::new(0),
      ssh_channel_open_confirmed_total: AtomicU64::new(0),
      ssh_channel_open_rejected_total: AtomicU64::new(0),
      ssh_channel_open_errors_total: AtomicU64::new(0),
      ssh_channel_open_timeouts_total: AtomicU64::new(0),
      ssh_channel_open_late_responses_total: AtomicU64::new(0),
      ssh_channel_open_duration_count: AtomicU64::new(0),
      ssh_channel_open_duration_sum_nanos: AtomicU64::new(0),
      ssh_channel_open_duration_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
    })
  }

  pub fn socks5_conn_started(self: &Arc<Self>) -> ActiveConnGuard {
    self.socks5_active.fetch_add(1, ORD);
    self.socks5_total.fetch_add(1, ORD);
    ActiveConnGuard {
      metrics: self.clone(),
      kind: ConnKind::Socks5,
    }
  }

  pub fn http_conn_started(self: &Arc<Self>) -> ActiveConnGuard {
    self.http_active.fetch_add(1, ORD);
    self.http_total.fetch_add(1, ORD);
    ActiveConnGuard {
      metrics: self.clone(),
      kind: ConnKind::Http,
    }
  }

  pub fn record_socks5_connect_failed(&self) {
    self.socks5_failed.fetch_add(1, ORD);
  }

  pub fn record_http_connect_failed(&self) {
    self.http_failed.fetch_add(1, ORD);
  }

  pub fn record_ssh_established(&self) {
    self.ssh_session_up.store(true, ORD);
    let now = Instant::now();
    *self.ssh_session_established_at.lock().unwrap() = Some(now);
    *self.ssh_state_since.lock().unwrap() = now;
    self.ssh_sessions_total.fetch_add(1, ORD);
    self.ssh_connect_failures.store(0, ORD);
    // Every establishment after the first is, by definition, a reconnect.
    if self.ssh_session_established_before.swap(true, ORD) {
      self.ssh_reconnects_total.fetch_add(1, ORD);
    }
  }

  pub fn record_ssh_lost(&self) {
    self.ssh_session_up.store(false, ORD);
    *self.ssh_state_since.lock().unwrap() = Instant::now();
  }

  /// A (re)connection attempt failed; `streak` is how many have failed in a row.
  pub fn record_ssh_connect_failed(&self, streak: u32) {
    self.ssh_connect_failures.store(streak, ORD);
  }

  /// A russh direct-tcpip channel-open task has been submitted. It remains in-flight
  /// after the proxy caller times out until russh receives a reply or the session dies.
  pub fn record_ssh_channel_open_started(&self) {
    self.ssh_channel_open_started_total.fetch_add(1, ORD);
    self.ssh_channel_open_in_flight.fetch_add(1, ORD);
  }

  pub fn record_ssh_channel_open_timed_out(&self) {
    self.ssh_channel_open_timeouts_total.fetch_add(1, ORD);
  }

  pub fn record_ssh_channel_open_late_response(&self) {
    self.ssh_channel_open_late_responses_total.fetch_add(1, ORD);
  }

  /// Records the server's eventual answer, not the proxy caller's timeout. This
  /// distinction makes a late answer visible in both the timeout and latency data.
  pub fn record_ssh_channel_open_finished(&self, elapsed: Duration, outcome: ChannelOpenOutcome) {
    self.ssh_channel_open_in_flight.fetch_sub(1, ORD);
    match outcome {
      ChannelOpenOutcome::Confirmed => self.ssh_channel_open_confirmed_total.fetch_add(1, ORD),
      ChannelOpenOutcome::Rejected => self.ssh_channel_open_rejected_total.fetch_add(1, ORD),
      ChannelOpenOutcome::Error => self.ssh_channel_open_errors_total.fetch_add(1, ORD),
    };
    self.ssh_channel_open_duration_count.fetch_add(1, ORD);
    self
      .ssh_channel_open_duration_sum_nanos
      .fetch_add(elapsed.as_nanos().min(u64::MAX as u128) as u64, ORD);
    const BOUNDS_MS: [u64; 9] = [10, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000];
    for (bucket, bound_ms) in self.ssh_channel_open_duration_buckets.iter().zip(BOUNDS_MS) {
      if elapsed <= Duration::from_millis(bound_ms) {
        bucket.fetch_add(1, ORD);
      }
    }
  }

  /// Bytes written into the tunnel (client -> destination).
  pub fn record_tx(&self, n: usize) {
    self.tx_bytes.fetch_add(n as u64, ORD);
  }

  /// Bytes read out of the tunnel (destination -> client).
  pub fn record_rx(&self, n: usize) {
    self.rx_bytes.fetch_add(n as u64, ORD);
  }

  /// A consistent-enough point-in-time view of everything the status bar shows.
  pub fn snapshot(&self) -> Snapshot {
    let conn = |active: &AtomicI64, total: &AtomicU64, failed: &AtomicU64| ConnStats {
      active: active.load(ORD).max(0) as u64,
      total: total.load(ORD),
      failed: failed.load(ORD),
    };
    Snapshot {
      ssh_up: self.ssh_session_up.load(ORD),
      ssh_state_for: self.ssh_state_since.lock().unwrap().elapsed(),
      ssh_sessions_total: self.ssh_sessions_total.load(ORD),
      ssh_connect_failures: self.ssh_connect_failures.load(ORD),
      ssh_poisoned: self
        .ssh_poisoned_destinations
        .lock()
        .unwrap()
        .as_ref()
        .map_or(0, |f| f()),
      socks5: conn(&self.socks5_active, &self.socks5_total, &self.socks5_failed),
      http: conn(&self.http_active, &self.http_total, &self.http_failed),
      tx_bytes: self.tx_bytes.load(ORD),
      rx_bytes: self.rx_bytes.load(ORD),
      uptime: self.process_start.elapsed(),
    }
  }

  /// Registers how to count the destinations that are blocked *right now*.
  pub fn set_poisoned_destinations_source(&self, source: impl Fn() -> usize + Send + Sync + 'static) {
    *self.ssh_poisoned_destinations.lock().unwrap() = Some(Box::new(source));
  }

  pub(crate) fn render(&self) -> String {
    let ssh_up = self.ssh_session_up.load(ORD);
    let ssh_session_uptime_secs = if ssh_up {
      self
        .ssh_session_established_at
        .lock()
        .unwrap()
        .map(|t| t.elapsed().as_secs_f64())
        .unwrap_or(0.0)
    } else {
      0.0
    };

    let poisoned_now = self
      .ssh_poisoned_destinations
      .lock()
      .unwrap()
      .as_ref()
      .map_or(0, |f| f());

    let mut out = String::new();
    let write_metric = |out: &mut String, name: &str, help: &str, kind: &str, value: String| {
      let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}");
    };

    if let Some(rss) = process_resident_memory_bytes() {
      write_metric(
        &mut out,
        "sshproxy_process_resident_memory_bytes",
        "Resident memory (RSS) currently used by the sshproxy process.",
        "gauge",
        rss.to_string(),
      );
    }
    write_metric(
      &mut out,
      "sshproxy_process_uptime_seconds",
      "Seconds since the sshproxy process started.",
      "gauge",
      self.process_start.elapsed().as_secs_f64().to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_session_up",
      "Whether the SSH tunnel session is currently established (1) or not (0).",
      "gauge",
      if ssh_up { "1".to_owned() } else { "0".to_owned() },
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_session_uptime_seconds",
      "Seconds the current SSH session has been up; 0 while it's down.",
      "gauge",
      ssh_session_uptime_secs.to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_reconnects_total",
      "Total times the SSH session has been re-established after dying.",
      "counter",
      self.ssh_reconnects_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_sessions_total",
      "Total SSH sessions established, including the first session.",
      "counter",
      self.ssh_sessions_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_connect_failures",
      "Consecutive SSH connection attempts that have failed since the last successful session.",
      "gauge",
      self.ssh_connect_failures.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_poisoned_destinations",
      "Destinations currently blocked locally because they crashed the SSH session (non-UTF-8 rejection reason).",
      "gauge",
      poisoned_now.to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_in_flight",
      "SSH direct-tcpip channel-open requests still awaiting the SSH server, including requests whose proxy caller timed out.",
      "gauge",
      self.ssh_channel_open_in_flight.load(ORD).max(0).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_started_total",
      "Total SSH direct-tcpip channel-open requests submitted to russh.",
      "counter",
      self.ssh_channel_open_started_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_confirmed_total",
      "Total SSH direct-tcpip channel-open requests confirmed by the SSH server.",
      "counter",
      self.ssh_channel_open_confirmed_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_rejected_total",
      "Total SSH direct-tcpip channel-open requests explicitly rejected by the SSH server.",
      "counter",
      self.ssh_channel_open_rejected_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_errors_total",
      "Total SSH direct-tcpip channel-open requests ending in a transport or russh error.",
      "counter",
      self.ssh_channel_open_errors_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_timeouts_total",
      "Total proxy-side SSH channel-open waits that exceeded proxy.connect_timeout.",
      "counter",
      self.ssh_channel_open_timeouts_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_open_late_responses_total",
      "Total SSH channel-open responses received after the proxy caller stopped waiting.",
      "counter",
      self.ssh_channel_open_late_responses_total.load(ORD).to_string(),
    );
    const OPEN_BUCKETS_MS: [u64; 9] = [10, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000];
    let _ = writeln!(
      out,
      "# HELP sshproxy_ssh_channel_open_duration_seconds SSH channel-open round-trip duration from russh submission to server response.\n# TYPE sshproxy_ssh_channel_open_duration_seconds histogram"
    );
    for (bucket, bound_ms) in self.ssh_channel_open_duration_buckets.iter().zip(OPEN_BUCKETS_MS) {
      let _ = writeln!(
        out,
        "sshproxy_ssh_channel_open_duration_seconds_bucket{{le=\"{}\"}} {}",
        bound_ms as f64 / 1000.0,
        bucket.load(ORD)
      );
    }
    let duration_count = self.ssh_channel_open_duration_count.load(ORD);
    let _ = writeln!(
      out,
      "sshproxy_ssh_channel_open_duration_seconds_bucket{{le=\"+Inf\"}} {duration_count}"
    );
    let _ = writeln!(out, "sshproxy_ssh_channel_open_duration_seconds_count {duration_count}");
    let _ = writeln!(
      out,
      "sshproxy_ssh_channel_open_duration_seconds_sum {}",
      self.ssh_channel_open_duration_sum_nanos.load(ORD) as f64 / 1_000_000_000.0
    );
    write_metric(
      &mut out,
      "sshproxy_tunnel_sent_bytes_total",
      "Payload bytes sent into the SSH tunnel (client to destination).",
      "counter",
      self.tx_bytes.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_tunnel_received_bytes_total",
      "Payload bytes received from the SSH tunnel (destination to client).",
      "counter",
      self.rx_bytes.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_socks5_active_connections",
      "Currently open SOCKS5 client connections.",
      "gauge",
      self.socks5_active.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_socks5_connections_total",
      "Total SOCKS5 client connections accepted.",
      "counter",
      self.socks5_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_socks5_connect_failures_total",
      "Total SOCKS5 requests that failed to reach their destination through the tunnel.",
      "counter",
      self.socks5_failed.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_http_active_connections",
      "Currently open HTTP proxy client connections.",
      "gauge",
      self.http_active.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_http_connections_total",
      "Total HTTP proxy client connections accepted.",
      "counter",
      self.http_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_http_connect_failures_total",
      "Total HTTP proxy requests that failed to reach their destination through the tunnel.",
      "counter",
      self.http_failed.load(ORD).to_string(),
    );
    out
  }
}

pub fn process_resident_memory_bytes() -> Option<u64> {
  let pid = sysinfo::get_current_pid().ok()?;
  // Refresh just this one process (memory only) rather than scanning every process
  // and every system component, which is what `new_all` + `refresh_all` did per scrape.
  let mut sys = System::new().ok()?;
  sys.refresh_processes_specifics(
    ProcessesToUpdate::Some(&[pid]),
    true,
    ProcessRefreshKind::nothing().with_memory(),
  );
  sys.process(pid).map(|p| p.memory())
}

pub async fn serve(listener: TcpListener, metrics: Arc<Metrics>, mut shutdown: watch::Receiver<bool>) {
  let connection_limit = Arc::new(Semaphore::new(32));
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
        if let Err(error) = result { log::error!("metrics connection task failed: {error}"); }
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
          permit = connection_limit.clone().acquire_owned() => match permit {
            Ok(permit) => permit,
            Err(_) => { drop(stream); break; }
          }
        };
        log::debug!("metrics: accepted connection from {src}");
        let metrics = metrics.clone();
        tasks.spawn(async move {
          let _permit = permit;
          let service = service_fn(move |req: Request<body::Incoming>| {
            let metrics = metrics.clone();
            async move {
              let response = match (req.method(), req.uri().path()) {
                (&hyper::Method::GET, "/healthz") => Response::builder()
                  .status(hyper::StatusCode::OK)
                  .header("Content-Type", "text/plain; charset=utf-8")
                  .body(Full::new(Bytes::from_static(b"ok\n")))
                  .unwrap(),
                (&hyper::Method::GET, "/readyz") => {
                  if metrics.snapshot().ssh_up {
                    Response::builder()
                      .status(hyper::StatusCode::OK)
                      .header("Content-Type", "text/plain; charset=utf-8")
                      .body(Full::new(Bytes::from_static(b"ready\n")))
                      .unwrap()
                  } else {
                    Response::builder()
                      .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
                      .header("Content-Type", "text/plain; charset=utf-8")
                      .body(Full::new(Bytes::from_static(b"SSH session unavailable\n")))
                      .unwrap()
                  }
                }
                (&hyper::Method::GET, "/metrics") => Response::builder()
                  .status(hyper::StatusCode::OK)
                  .header("Content-Type", "text/plain; version=0.0.4")
                  .body(Full::new(Bytes::from(metrics.render())))
                  .unwrap(),
                (&hyper::Method::GET, _) => Response::builder()
                  .status(hyper::StatusCode::NOT_FOUND)
                  .body(Full::new(Bytes::from_static(b"not found\n")))
                  .unwrap(),
                _ => Response::builder()
                  .status(hyper::StatusCode::METHOD_NOT_ALLOWED)
                  .header("Allow", "GET")
                  .body(Full::new(Bytes::from_static(b"method not allowed\n")))
                  .unwrap(),
              };
              Ok::<_, hyper::Error>(response)
            }
          });
          let mut builder = Builder::new();
          builder
            .timer(hyper_util::rt::TokioTimer::new())
            .header_read_timeout(Duration::from_secs(10))
            .max_headers(50)
            .max_header_size(16 * 1024);
          if let Err(e) = builder.serve_connection(TokioIo::new(stream), service).await {
            log::debug!("metrics: failed to serve connection: {e}");
          }
        });
      }
      Err(e) => {
        log::error!(
          "metrics: failed to accept incoming connection: {e}; retrying in {}ms",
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
      log::error!("metrics connection task failed during shutdown: {error}");
    }
  }
}

#[cfg(test)]
mod endpoint_tests {
  use super::*;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  use tokio::sync::watch;

  async fn start_metrics_server(
    metrics: Arc<Metrics>,
  ) -> (std::net::SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(serve(listener, metrics, shutdown_rx));
    (addr, shutdown_tx, server)
  }

  async fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
      .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes())
      .await
      .unwrap();
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
      .await
      .expect("metrics endpoint should respond")
      .unwrap();
    response
  }

  async fn stop(shutdown: watch::Sender<bool>, server: tokio::task::JoinHandle<()>) {
    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), server)
      .await
      .expect("metrics endpoint should stop")
      .unwrap();
  }

  #[tokio::test]
  async fn health_is_live_while_readiness_tracks_the_ssh_session() {
    let metrics = Metrics::new();
    let (addr, shutdown, server) = start_metrics_server(metrics.clone()).await;

    let health = get(addr, "/healthz").await;
    assert!(health.starts_with("HTTP/1.1 200"), "{health}");
    assert!(health.ends_with("ok\n"), "{health}");

    let not_ready = get(addr, "/readyz").await;
    assert!(not_ready.starts_with("HTTP/1.1 503"), "{not_ready}");
    assert!(not_ready.ends_with("SSH session unavailable\n"), "{not_ready}");

    metrics.record_ssh_established();
    let ready = get(addr, "/readyz").await;
    assert!(ready.starts_with("HTTP/1.1 200"), "{ready}");
    assert!(ready.ends_with("ready\n"), "{ready}");

    stop(shutdown, server).await;
  }

  #[tokio::test]
  async fn channel_open_metrics_distinguish_timeout_from_late_server_response() {
    let metrics = Metrics::new();
    metrics.record_ssh_channel_open_started();
    metrics.record_ssh_channel_open_timed_out();
    metrics.record_ssh_channel_open_late_response();
    metrics.record_ssh_channel_open_finished(Duration::from_millis(200), ChannelOpenOutcome::Confirmed);
    let (addr, shutdown, server) = start_metrics_server(metrics).await;

    let response = get(addr, "/metrics").await;
    assert!(response.contains("sshproxy_ssh_channel_open_in_flight 0"), "{response}");
    assert!(
      response.contains("sshproxy_ssh_channel_open_started_total 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_channel_open_confirmed_total 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_channel_open_timeouts_total 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_channel_open_late_responses_total 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_channel_open_duration_seconds_bucket{le=\"0.25\"} 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_channel_open_duration_seconds_count 1"),
      "{response}"
    );

    stop(shutdown, server).await;
  }

  #[tokio::test]
  async fn metrics_path_exports_prometheus_text_and_unknown_paths_are_not_found() {
    let metrics = Metrics::new();
    metrics.record_ssh_connect_failed(3);
    let (addr, shutdown, server) = start_metrics_server(metrics).await;

    let response = get(addr, "/metrics").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("sshproxy_ssh_connect_failures 3"), "{response}");
    assert!(response.contains("sshproxy_ssh_sessions_total 0"), "{response}");

    let missing = get(addr, "/unknown").await;
    assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");

    stop(shutdown, server).await;
  }
}
