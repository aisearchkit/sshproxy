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
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
use tokio_util::task::TaskTracker;

const ORD: Ordering = Ordering::Relaxed;

pub const SSH_NETWORK_PROBE_DISABLED: u8 = 0;
pub const SSH_NETWORK_PROBE_SSH_DOWN: u8 = 1;
pub const SSH_NETWORK_PROBE_UNKNOWN: u8 = 2;
pub const SSH_NETWORK_PROBE_REACHABLE: u8 = 3;
pub const SSH_NETWORK_PROBE_UNAVAILABLE: u8 = 4;
pub const SSH_NETWORK_PROBE_REJECTED: u8 = 5;
pub const SSH_NETWORK_PROBE_ERROR: u8 = 6;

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
  pub ssh_channel_open_in_flight: u64,
  pub ssh_channel_close_in_flight: u64,
  pub ssh_channel_close_completed: u64,
  pub ssh_channel_close_errors: u64,
  pub ssh_channel_close_timeouts: u64,
  pub tx_bytes: u64,
  pub rx_bytes: u64,
  pub uptime: Duration,
}

mod server;
pub use server::serve;

pub struct Metrics {
  process_start: Instant,
  socks5_active: AtomicI64,
  socks5_total: AtomicU64,
  socks5_failed: AtomicU64,
  http_active: AtomicI64,
  http_total: AtomicU64,
  http_failed: AtomicU64,
  ssh_session_up: AtomicBool,
  ssh_network_probe_status: AtomicU8,
  ssh_network_probe_success_total: AtomicU64,
  ssh_network_probe_failure_total: AtomicU64,
  ssh_session_established_at: Mutex<Option<Instant>>,
  ssh_session_established_before: AtomicBool,
  ssh_reconnects_total: AtomicU64,
  /// Sessions established so far, first one included (the session number shown in the UI).
  ssh_sessions_total: AtomicU64,
  /// Failed connection attempts since the last time a session was up.
  ssh_connect_failures: AtomicU32,
  /// When `ssh_session_up` last changed (process start until the first session).
  ssh_state_since: Mutex<Instant>,
  /// Payload bytes sent into / received from the SSH tunnel by all proxied connections.
  tx_bytes: AtomicU64,
  rx_bytes: AtomicU64,
  /// Evaluated at scrape time: entries in the connector's poison list stay around
  /// after their cooldown ends (to escalate a repeat offender), so a counter updated
  /// only on changes would keep reporting expired ones.
  ssh_poisoned_destinations: Mutex<Option<Arc<dyn Fn() -> usize + Send + Sync>>>,
  ssh_channel_open_in_flight: AtomicI64,
  ssh_channel_open_started_total: AtomicU64,
  ssh_channel_open_confirmed_total: AtomicU64,
  ssh_channel_open_rejected_total: AtomicU64,
  ssh_channel_open_errors_total: AtomicU64,
  ssh_channel_open_timeouts_total: AtomicU64,
  ssh_session_ready_timeouts_total: AtomicU64,
  ssh_tunnel_setup_timeouts_total: AtomicU64,
  ssh_channel_open_late_responses_total: AtomicU64,
  ssh_channel_open_duration_count: AtomicU64,
  ssh_channel_open_duration_sum_nanos: AtomicU64,
  ssh_channel_open_duration_buckets: [AtomicU64; 9],
  channel_close_tasks: TaskTracker,
  channel_close_in_flight: AtomicI64,
  channel_close_completed_total: AtomicU64,
  channel_close_errors_total: AtomicU64,
  channel_close_timeouts_total: AtomicU64,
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
      ssh_network_probe_status: AtomicU8::new(SSH_NETWORK_PROBE_DISABLED),
      ssh_network_probe_success_total: AtomicU64::new(0),
      ssh_network_probe_failure_total: AtomicU64::new(0),
      ssh_session_established_at: Mutex::new(None),
      ssh_session_established_before: AtomicBool::new(false),
      ssh_reconnects_total: AtomicU64::new(0),
      ssh_sessions_total: AtomicU64::new(0),
      ssh_connect_failures: AtomicU32::new(0),
      ssh_state_since: Mutex::new(Instant::now()),
      tx_bytes: AtomicU64::new(0),
      rx_bytes: AtomicU64::new(0),
      ssh_poisoned_destinations: std::sync::Mutex::new(None),
      ssh_channel_open_in_flight: AtomicI64::new(0),
      ssh_channel_open_started_total: AtomicU64::new(0),
      ssh_channel_open_confirmed_total: AtomicU64::new(0),
      ssh_channel_open_rejected_total: AtomicU64::new(0),
      ssh_channel_open_errors_total: AtomicU64::new(0),
      ssh_channel_open_timeouts_total: AtomicU64::new(0),
      ssh_session_ready_timeouts_total: AtomicU64::new(0),
      ssh_tunnel_setup_timeouts_total: AtomicU64::new(0),
      ssh_channel_open_late_responses_total: AtomicU64::new(0),
      ssh_channel_open_duration_count: AtomicU64::new(0),
      ssh_channel_open_duration_sum_nanos: AtomicU64::new(0),
      ssh_channel_open_duration_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
      channel_close_tasks: TaskTracker::new(),
      channel_close_in_flight: AtomicI64::new(0),
      channel_close_completed_total: AtomicU64::new(0),
      channel_close_errors_total: AtomicU64::new(0),
      channel_close_timeouts_total: AtomicU64::new(0),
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

  /// 0=disabled, 1=SSH down, 2=unknown, 3=reachable, 4=path unavailable,
  /// 5=SSH server rejected the probe, 6=local probe error.
  pub fn set_ssh_network_probe_status(&self, status: u8) -> u8 {
    self.ssh_network_probe_status.swap(status, ORD)
  }

  pub fn ssh_network_probe_status(&self) -> u8 {
    self.ssh_network_probe_status.load(ORD)
  }

  pub fn record_ssh_network_probe(&self, success: bool) {
    if success {
      self.ssh_network_probe_success_total.fetch_add(1, ORD);
    } else {
      self.ssh_network_probe_failure_total.fetch_add(1, ORD);
    }
  }

  pub fn record_ssh_established(&self) {
    self.ssh_session_up.store(true, ORD);
    if self.ssh_network_probe_status.load(ORD) != SSH_NETWORK_PROBE_DISABLED {
      self.ssh_network_probe_status.store(SSH_NETWORK_PROBE_UNKNOWN, ORD);
    }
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
    if self.ssh_network_probe_status.load(ORD) != SSH_NETWORK_PROBE_DISABLED {
      self.ssh_network_probe_status.store(SSH_NETWORK_PROBE_SSH_DOWN, ORD);
    }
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

  pub fn record_ssh_session_ready_timeout(&self) {
    self.ssh_session_ready_timeouts_total.fetch_add(1, ORD);
  }

  pub fn record_ssh_tunnel_setup_timeout(&self) {
    self.ssh_tunnel_setup_timeouts_total.fetch_add(1, ORD);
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

  pub fn record_channel_close_started(&self) {
    self.channel_close_in_flight.fetch_add(1, ORD);
  }

  pub fn record_channel_close_timeout(&self) {
    self.channel_close_timeouts_total.fetch_add(1, ORD);
  }

  pub fn record_channel_close_finished(&self, result: Result<(), ()>) {
    self.channel_close_in_flight.fetch_sub(1, ORD);
    match result {
      Ok(()) => self.channel_close_completed_total.fetch_add(1, ORD),
      Err(()) => self.channel_close_errors_total.fetch_add(1, ORD),
    };
  }

  pub fn spawn_channel_close<F>(self: &Arc<Self>, future: F, already_started: bool)
  where
    F: Future<Output = Result<(), ()>> + Send + 'static,
  {
    if !already_started {
      self.record_channel_close_started();
    }
    let metrics = self.clone();
    self.channel_close_tasks.spawn(async move {
      let result = match tokio::time::timeout(Duration::from_secs(3), future).await {
        Ok(result) => result,
        Err(_) => {
          metrics.record_channel_close_timeout();
          Err(())
        }
      };
      metrics.record_channel_close_finished(result);
    });
  }

  /// Stop accepting close tasks and wait for all tasks admitted by the completed
  /// proxy drain. This barrier must run before the SSH session disconnects.
  pub async fn wait_for_channel_closes(&self) -> bool {
    self.channel_close_tasks.close();
    tokio::time::timeout(Duration::from_secs(4), self.channel_close_tasks.wait())
      .await
      .is_ok()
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
      ssh_poisoned: self.poisoned_destinations_count(),
      socks5: conn(&self.socks5_active, &self.socks5_total, &self.socks5_failed),
      http: conn(&self.http_active, &self.http_total, &self.http_failed),
      ssh_channel_open_in_flight: self.ssh_channel_open_in_flight.load(ORD).max(0) as u64,
      ssh_channel_close_in_flight: self.channel_close_in_flight.load(ORD).max(0) as u64,
      ssh_channel_close_completed: self.channel_close_completed_total.load(ORD),
      ssh_channel_close_errors: self.channel_close_errors_total.load(ORD),
      ssh_channel_close_timeouts: self.channel_close_timeouts_total.load(ORD),
      tx_bytes: self.tx_bytes.load(ORD),
      rx_bytes: self.rx_bytes.load(ORD),
      uptime: self.process_start.elapsed(),
    }
  }

  /// Registers how to count the destinations that are blocked *right now*.
  pub fn set_poisoned_destinations_source(&self, source: impl Fn() -> usize + Send + Sync + 'static) {
    *self.ssh_poisoned_destinations.lock().unwrap() = Some(Arc::new(source));
  }

  /// Clone the callback while holding the registration lock, then invoke it after
  /// releasing the lock. The callback belongs to the connector and must never run
  /// while Metrics' internal registration lock is held.
  fn poisoned_destinations_count(&self) -> usize {
    let source = self.ssh_poisoned_destinations.lock().unwrap().clone();
    source.map_or(0, |source| source())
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

    let poisoned_now = self.poisoned_destinations_count();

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
      "sshproxy_ssh_network_probe_status",
      "SSH-side private network probe status: 0=disabled, 1=SSH down, 2=unknown, 3=reachable, 4=path unavailable, 5=SSH server rejected probe, 6=local probe error.",
      "gauge",
      self.ssh_network_probe_status.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_network_probe_success_total",
      "Successful private network TCP probes opened through the SSH server.",
      "counter",
      self.ssh_network_probe_success_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_network_probe_failure_total",
      "Unsuccessful private-network probe attempts, including server rejections and local probe errors.",
      "counter",
      self.ssh_network_probe_failure_total.load(ORD).to_string(),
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
      "Total SSH channel-open waits that exceeded proxy.channel_open_timeout.",
      "counter",
      self.ssh_channel_open_timeouts_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_session_ready_timeouts_total",
      "Total destination requests that timed out waiting for an active SSH Session.",
      "counter",
      self.ssh_session_ready_timeouts_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_tunnel_setup_timeouts_total",
      "Total destination tunnel-establishment operations that exceeded the overall setup deadline.",
      "counter",
      self.ssh_tunnel_setup_timeouts_total.load(ORD).to_string(),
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
      "sshproxy_ssh_channel_close_in_flight",
      "SSH channel close handshakes currently being completed.",
      "gauge",
      self.channel_close_in_flight.load(ORD).max(0).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_close_completed_total",
      "SSH channel close cleanup operations completed.",
      "counter",
      self.channel_close_completed_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_close_errors_total",
      "SSH channel close cleanup operations failed or were skipped.",
      "counter",
      self.channel_close_errors_total.load(ORD).to_string(),
    );
    write_metric(
      &mut out,
      "sshproxy_ssh_channel_close_timeouts_total",
      "SSH channel close handshakes timed out.",
      "counter",
      self.channel_close_timeouts_total.load(ORD).to_string(),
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
  static SYSTEM: OnceLock<Option<Mutex<System>>> = OnceLock::new();

  let pid = sysinfo::get_current_pid().ok()?;
  // Reuse sysinfo's process table between scrapes. Refresh only this process and
  // only its memory; constructing a new System on every /metrics request is wasteful.
  let system = SYSTEM.get_or_init(|| System::new().ok().map(Mutex::new)).as_ref()?;
  let mut system = system.lock().ok()?;
  system.refresh_processes_specifics(
    ProcessesToUpdate::Some(&[pid]),
    true,
    ProcessRefreshKind::nothing().with_memory(),
  );
  system.process(pid).map(|process| process.memory())
}

#[cfg(test)]
#[path = "tests/metrics.rs"]
mod tests;
