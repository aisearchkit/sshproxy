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

  fn render(&self) -> String {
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
      "sshproxy_ssh_poisoned_destinations",
      "Destinations currently blocked locally because they crashed the SSH session (non-UTF-8 rejection reason).",
      "gauge",
      poisoned_now.to_string(),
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
  let mut sys = System::new();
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
          let service = service_fn(move |_req: Request<body::Incoming>| {
            let metrics = metrics.clone();
            async move {
              Ok::<_, hyper::Error>(
                Response::builder()
                  .header("Content-Type", "text/plain; version=0.0.4")
                  .body(Full::new(Bytes::from(metrics.render())))
                  .unwrap(),
              )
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
  while let Some(result) = tasks.join_next().await {
    if let Err(error) = result {
      log::error!("metrics connection task failed during shutdown: {error}");
    }
  }
}
