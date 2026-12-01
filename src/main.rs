mod async_close;
mod config;
mod connect_log;
mod connector;
mod deserializers;
mod inet_addr;
mod init;
mod log_throttle;
mod metrics;
mod proxy_http;
mod proxy_socks5;
mod ssh_connector;
mod trace;
mod tunnel;
mod ui;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use env_logger::{Target, WriteStyle};
use log::Level;
use russh::keys::PrivateKey as SSHPrivateKey;
use russh::keys::PublicKey as SSHPublicKey;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::{net, task};
use tracing_appender::non_blocking::{ErrorCounter, WorkerGuard};
use tracing_appender::rolling::{RollingFileAppender, Rotation};

#[derive(Copy, Clone, PartialEq, ValueEnum, Default)]
enum LogFormat {
  /// Default env_logger format
  #[default]
  Default,
  /// Systemd-compatible format
  Systemd,
}

impl FromStr for LogFormat {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    match s {
      "default" => Ok(LogFormat::Default),
      "systemd" => Ok(LogFormat::Systemd),
      _ => Err("Unsupported log format".to_owned()),
    }
  }
}

#[derive(Parser)]
#[command(
  version,
  about = "An SSH-tunneled HTTP/SOCKS5 forward proxy. Run `sshproxy init` for an interactive setup wizard."
)]
struct Args {
  /// Configuration file
  #[arg(long = "config", short = 'c', value_name = "FILE")]
  config_path: PathBuf,
  /// Log format
  #[arg(long = "log-format", value_name = "FORMAT", value_enum, default_value_t)]
  log_format: LogFormat,
  /// Append logs to a daily-rotated file (for example, ./logs/sshproxy.log)
  #[arg(long = "log-file", value_name = "FILE")]
  log_file: Option<PathBuf>,
  /// Plain log output on stderr: no screen clearing, no status bar. Implied when stderr
  /// is not a terminal or `--log-format systemd` is used
  #[arg(long = "no-ui", visible_alias = "noui")]
  no_ui: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
  // Handled before clap parsing (rather than as a proper clap subcommand) so the
  // existing `sshproxy -c file.conf` invocation is completely unaffected -- no
  // `run` subcommand required for the common case, `init` is just an extra
  // special-cased first argument.
  if std::env::args().nth(1).as_deref() == Some("init") {
    return match init::run().await {
      Ok(()) => ExitCode::SUCCESS,
      Err(e) => {
        eprintln!("{e}");
        ExitCode::from(3)
      }
    };
  }

  main_with_result()
    .await
    .map(|_| ExitCode::SUCCESS)
    .unwrap_or_else(|e| e)
}

/// Sends each formatted log line to the normal output and the background file appender.
/// The file side is non-blocking, so slow disk I/O does not stall Tokio tasks.
struct TeeLogWriter {
  output: Box<dyn Write + Send>,
  file: tracing_appender::non_blocking::NonBlocking,
}

impl Write for TeeLogWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.output.write_all(buf)?;
    self.file.write_all(buf)?;
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.output.flush()?;
    self.file.flush()
  }
}

fn report_dropped_log_lines(counter: Option<&ErrorCounter>, ui: Option<&Arc<ui::Ui>>) {
  let dropped = counter.map_or(0, ErrorCounter::dropped_lines);
  if dropped == 0 {
    return;
  }
  let message = format!("file log queue was saturated; {dropped} log lines were dropped");
  if let Some(ui) = ui {
    ui.push_alert(Level::Warn, &message);
  } else {
    eprintln!("WARNING: {message}");
  }
}

fn rolling_log_appender(path: &Path) -> io::Result<RollingFileAppender> {
  let parent = path
    .parent()
    .filter(|p| !p.as_os_str().is_empty())
    .unwrap_or(Path::new("."));
  let prefix = path
    .file_stem()
    .filter(|value| !value.is_empty())
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "log file path must include a filename"))?
    .to_string_lossy()
    .into_owned();
  let suffix = path.extension().map(|value| value.to_string_lossy().into_owned());
  let mut builder = RollingFileAppender::builder()
    .rotation(Rotation::DAILY)
    .filename_prefix(prefix);
  if let Some(suffix) = suffix {
    builder = builder.filename_suffix(suffix);
  }
  builder.build(parent).map_err(io::Error::other)
}

#[cfg(test)]
mod logging_tests {
  use super::*;
  use std::fs;
  use std::time::{SystemTime, UNIX_EPOCH};

  #[test]
  fn daily_log_appender_writes_and_flushes_before_guard_drop_returns() {
    let unique = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let directory = std::env::temp_dir().join(format!("sshproxy-log-test-{}-{unique}", std::process::id()));
    fs::create_dir_all(&directory).unwrap();
    let requested_path = directory.join("sshproxy.log");
    let appender = rolling_log_appender(&requested_path).unwrap();
    let (mut writer, guard) = tracing_appender::non_blocking(appender);
    writer.write_all(b"first process\n").unwrap();
    drop(writer);
    drop(guard);

    // A second process on the same UTC day must append rather than truncate.
    let appender = rolling_log_appender(&requested_path).unwrap();
    let (mut writer, guard) = tracing_appender::non_blocking(appender);
    writer.write_all(b"second process\n").unwrap();
    drop(writer);
    drop(guard);

    let entries = fs::read_dir(&directory)
      .unwrap()
      .collect::<Result<Vec<_>, _>>()
      .unwrap();
    assert_eq!(entries.len(), 1, "one daily log file should be created");
    let content = fs::read_to_string(entries[0].path()).unwrap();
    assert_eq!(content, "first process\nsecond process\n");
    fs::remove_dir_all(directory).unwrap();
  }

  #[test]
  fn log_file_path_must_have_a_filename() {
    assert!(rolling_log_appender(Path::new(".")).is_err());
  }

  #[test]
  fn no_ui_alias_and_log_file_argument_are_accepted() {
    let args = Args::try_parse_from([
      "sshproxy",
      "--config",
      "config.yml",
      "--noui",
      "--log-file",
      "logs/sshproxy.log",
    ])
    .unwrap();
    assert!(args.no_ui);
    assert_eq!(args.log_file, Some(PathBuf::from("logs/sshproxy.log")));
  }
}

const MAX_TUNNEL_BUFFER_BUDGET: usize = 512 * 1024 * 1024;

/// Checks the worst-case pair of per-direction copy buffers for every accepted client.
/// Overflow is rejected rather than wrapping into an apparently safe budget.
fn buffer_budget_within_limit(max_connections: usize, buffer_size: usize) -> bool {
  max_connections
    .checked_mul(buffer_size)
    .and_then(|bytes| bytes.checked_mul(2))
    .is_some_and(|bytes| bytes <= MAX_TUNNEL_BUFFER_BUDGET)
}

async fn main_with_result() -> Result<(), ExitCode> {
  let args = Args::parse();
  let config = task::block_in_place(|| config::Config::read_from_file(args.config_path.as_path())).map_err(|e| {
    let path = args.config_path.as_path().to_string_lossy();
    eprintln!("Failed to open config file `{path}`: {e}");
    ExitCode::from(3)
  })?;

  let allow_unauthenticated_remote = config.proxy.allow_unauthenticated_remote;
  let connect_timeout = config
    .proxy
    .connect_timeout
    .unwrap_or(config::DEFAULT_SSH_CHANNEL_OPEN_TIMEOUT);
  let buffer_size = config.proxy.buffer_size.unwrap_or(32 * 1024);
  let max_connections = config.proxy.max_connections.unwrap_or(1024);
  if !buffer_budget_within_limit(max_connections, buffer_size) {
    eprintln!("proxy.max_connections × proxy.buffer_size × 2 exceeds the 512 MiB buffer budget");
    return Err(ExitCode::from(3));
  }
  let connection_limit = Arc::new(Semaphore::new(max_connections));

  if config.proxy.http.is_none() && config.proxy.socks5.is_none() {
    eprintln!("No listening addresses configured");
    return Err(ExitCode::from(3));
  }

  let ssh_client_key = task::block_in_place(|| SSHPrivateKey::read_openssh_file(config.ssh.identity_file.as_path()))
    .map_err(|e| {
      let path = config.ssh.identity_file.as_path().to_string_lossy();
      eprintln!("Failed to open SSH identity file `{path}`: {e}");
      ExitCode::from(3)
    })?;
  let server_key_path = &config.ssh.server_public_key_file;
  let ssh_server_key = task::block_in_place(|| SSHPublicKey::read_openssh_file(server_key_path)).map_err(|e| {
    eprintln!(
      "Failed to open SSH server public key file `{}`: {e}",
      server_key_path.to_string_lossy()
    );
    ExitCode::from(3)
  })?;

  let http_listener = match &config.proxy.http {
    Some(http_config) => net::TcpListener::bind(http_config.listen_addr)
      .await
      .map(Some)
      .map_err(|e| {
        let addr = &http_config.listen_addr;
        eprintln!("Failed to bind HTTP proxy to {addr}: {e}");
        ExitCode::from(4)
      })?,
    None => None,
  };
  let socks5_listener = match &config.proxy.socks5 {
    Some(socks5_config) => net::TcpListener::bind(socks5_config.listen_addr)
      .await
      .map(Some)
      .map_err(|e| {
        let addr = &socks5_config.listen_addr;
        eprintln!("Failed to bind SOCKS5 proxy to {addr}: {e}");
        ExitCode::from(4)
      })?,
    None => None,
  };
  let metrics_listener = match config.metrics {
    Some(metrics_config) => net::TcpListener::bind(metrics_config.listen_addr)
      .await
      .map(Some)
      .map_err(|e| {
        let addr = &metrics_config.listen_addr;
        eprintln!("Failed to bind metrics endpoint to {addr}: {e}");
        ExitCode::from(4)
      })?,
    None => None,
  };

  // The interactive UI (cleared screen, hidden cursor, status bar) only makes sense on
  // a terminal; everywhere else the log goes to stderr untouched.
  let metrics = metrics::Metrics::new();
  let ui = if args.no_ui || args.log_format == LogFormat::Systemd {
    None
  } else {
    ui::Ui::start(metrics.clone())
  };
  // Restores the terminal (cursor, scroll region) however this function is left.
  let _ui_guard = ui.clone().map(ui::UiGuard::new);

  let mut logger_builder = env_logger::builder();
  logger_builder.filter_level(log::LevelFilter::Info).parse_default_env();
  // Keep the guard alive for the entire proxy lifetime; dropping it drains the
  // bounded background writer and joins its worker thread.
  let (file_writer, _log_file_guard): (Option<tracing_appender::non_blocking::NonBlocking>, Option<WorkerGuard>) =
    if let Some(path) = &args.log_file {
      let appender = rolling_log_appender(path).map_err(|e| {
        eprintln!("Failed to initialize log file `{}`: {e}", path.display());
        ExitCode::from(3)
      })?;
      let (writer, guard) = tracing_appender::non_blocking(appender);
      (Some(writer), Some(guard))
    } else {
      (None, None)
    };
  let log_drop_counter = file_writer.as_ref().map(|writer| writer.error_counter());
  if args.log_format == LogFormat::Systemd {
    if let Some(file) = file_writer.clone() {
      logger_builder.target(Target::Pipe(Box::new(TeeLogWriter {
        output: Box::new(io::stderr()),
        file,
      })));
    }
    logger_builder.write_style(WriteStyle::Never);
    logger_builder.format(|f, record| {
      let priority = match record.level() {
        Level::Error => 3,
        Level::Warn => 4,
        Level::Info => 6,
        Level::Debug => 7,
        Level::Trace => 7,
      };
      writeln!(f, "<{}>{}: {}", priority, record.target(), record.args())
    });
  } else {
    let output: Option<Box<dyn Write + Send>> = if let Some(ui) = &ui {
      Some(Box::new(ui::UiWriter::new(ui.clone())))
    } else if file_writer.is_some() {
      Some(Box::new(io::stderr()))
    } else {
      None
    };
    match (output, file_writer.clone()) {
      (Some(output), Some(file)) => {
        logger_builder.target(Target::Pipe(Box::new(TeeLogWriter { output, file })));
        // A single formatted record is written to both destinations; avoid ANSI
        // escapes in the persistent log file (the UI remains readable without color).
        logger_builder.write_style(WriteStyle::Never);
      }
      (Some(output), None) => {
        logger_builder
          .target(Target::Pipe(output))
          .write_style(WriteStyle::Always);
      }
      (None, _) => {}
    }
    let ui = ui.clone();
    // Use an unambiguous UTC timestamp. Local-time offset lookup relies on
    // process-global timezone state on some platforms and is unsafe in multithreaded runtimes.
    logger_builder.format(move |f, record| {
      let level_style = f.default_level_style(record.level());
      let result = writeln!(
        f,
        "[{} {level_style}{:<5}{level_style:#} {}] {}",
        time::OffsetDateTime::now_utc()
          .format(&time::format_description::well_known::Rfc3339)
          .unwrap_or_else(|_| "unknown-time".to_owned()),
        record.level(),
        record.target(),
        record.args()
      );
      // Warnings and errors are also shown in the status bar for a while.
      if let Some(ui) = &ui
        && record.level() <= Level::Warn
      {
        ui.push_alert(record.level(), &record.args().to_string());
      }
      result
    });
  }
  logger_builder.init();

  if let Some(listener) = &http_listener {
    log::info!(
      "HTTP proxy listening on {}",
      listener.local_addr().map_or_else(|e| e.to_string(), |a| a.to_string())
    );
  }
  if let Some(listener) = &socks5_listener {
    log::info!(
      "SOCKS5 proxy listening on {}",
      listener.local_addr().map_or_else(|e| e.to_string(), |a| a.to_string())
    );
  }
  for (name, listener) in [("HTTP", &http_listener), ("SOCKS5", &socks5_listener)] {
    if let Some(listener) = listener
      && listener.local_addr().is_ok_and(|addr| !addr.ip().is_loopback())
    {
      if !allow_unauthenticated_remote {
        eprintln!(
          "{name} proxy is bound to a non-loopback address but proxy.allow_unauthenticated_remote is false; bind to loopback or explicitly opt in behind a firewall"
        );
        return Err(ExitCode::from(3));
      }
      log::warn!(
        "{name} proxy is exposed on a non-loopback address without client authentication; ensure a firewall/private network restricts access"
      );
    }
  }
  if let Some(listener) = &metrics_listener {
    log::info!(
      "Metrics endpoint listening on {}",
      listener.local_addr().map_or_else(|e| e.to_string(), |a| a.to_string())
    );
  }
  if metrics_listener
    .as_ref()
    .is_some_and(|listener| listener.local_addr().is_ok_and(|addr| !addr.ip().is_loopback()))
  {
    if !allow_unauthenticated_remote {
      eprintln!("metrics endpoint is bound to a non-loopback address but proxy.allow_unauthenticated_remote is false");
      return Err(ExitCode::from(3));
    }
    log::warn!(
      "metrics endpoint is exposed on a non-loopback address; restrict access because it reveals process and tunnel activity"
    );
  }

  if let Some(ui) = &ui {
    let local_addr = |l: &Option<net::TcpListener>| {
      l.as_ref()
        .map(|l| l.local_addr().map_or_else(|e| e.to_string(), |a| a.to_string()))
    };
    let jump_target = config.ssh.jump.as_ref().map(|j| {
      format!(
        " via {}@{}",
        j.user.as_deref().unwrap_or(&config.ssh.user),
        j.server_addr.clone().with_default_port(22)
      )
    });
    ui.set_info(ui::Info {
      ssh_target: format!(
        "{}@{}{}",
        config.ssh.user,
        config.ssh.server_addr.clone().with_default_port(22),
        jump_target.unwrap_or_default()
      ),
      http: local_addr(&http_listener),
      socks5: local_addr(&socks5_listener),
    });
    tokio::spawn(ui::run_ticker(ui.clone()));
  }

  let ssh_backoff_config = config.ssh.backoff.unwrap_or_else(|| config::SshBackoffConfig {
    min_delay: Duration::from_secs(1),
    max_delay: Duration::from_secs(10),
    factor: 2.0,
  });
  let ssh_keepalive_config = config.ssh.keepalive.unwrap_or_else(|| config::SshKeepaliveConfig {
    interval: Duration::from_secs(5),
    threshold: 3,
  });
  let log_repeat_interval = config.ssh.log_repeat_interval.unwrap_or(Duration::from_secs(60));
  let preferred = ssh_connector::build_preferred(config.ssh.compression, &config.ssh.ciphers, &config.ssh.kex)
    .map_err(|e| {
      eprintln!("Invalid SSH algorithm preference: {e}");
      ExitCode::from(3)
    })?;
  let jump = match config.ssh.jump {
    Some(jump) => {
      let key_path = jump
        .identity_file
        .as_deref()
        .unwrap_or(config.ssh.identity_file.as_path());
      let client_key = task::block_in_place(|| SSHPrivateKey::read_openssh_file(key_path)).map_err(|e| {
        eprintln!(
          "Failed to open SSH identity file for the jump host `{}`: {e}",
          key_path.to_string_lossy()
        );
        ExitCode::from(3)
      })?;
      let jump_key_path = &jump.server_public_key_file;
      let server_key = task::block_in_place(|| SSHPublicKey::read_openssh_file(jump_key_path)).map_err(|e| {
        eprintln!(
          "Failed to open SSH public key file of the jump host `{}`: {e}",
          jump_key_path.to_string_lossy()
        );
        ExitCode::from(3)
      })?;
      Some(ssh_connector::JumpConfig {
        user: jump.user.unwrap_or_else(|| config.ssh.user.clone()),
        client_key,
        server_addr: jump.server_addr.with_default_port(22),
        server_key,
      })
    }
    None => None,
  };
  let reporter = Arc::new(connect_log::ConnectReporter::new(log_repeat_interval));
  match &jump {
    Some(jump) => log::info!(
      "Connecting to SSH server {} as `{}`, via jump host {} as `{}`",
      config.ssh.server_addr.clone().with_default_port(22),
      config.ssh.user,
      jump.server_addr,
      jump.user
    ),
    None => log::info!(
      "Connecting to SSH server {} as `{}`",
      config.ssh.server_addr.clone().with_default_port(22),
      config.ssh.user
    ),
  }
  let ssh_config = ssh_connector::Config {
    user: config.ssh.user,
    client_key: ssh_client_key,
    server_addr: config.ssh.server_addr.with_default_port(22),
    server_key: ssh_server_key,
    jump,
    backoff_min_delay: ssh_backoff_config.min_delay,
    backoff_max_delay: ssh_backoff_config.max_delay,
    backoff_factor: ssh_backoff_config.factor,
    keepalive_interval: ssh_keepalive_config.interval,
    keepalive_threshold: ssh_keepalive_config.threshold,
    log_repeat_interval,
    preferred,
    window_size: config.ssh.window_size,
    max_packet_size: config.ssh.max_packet_size,
    metrics: metrics.clone(),
  };
  let connector = Arc::new(ssh_connector::Connector::new(ssh_config).await);
  let (shutdown_tx, shutdown_rx) = watch::channel(false);
  let mut servers = JoinSet::new();
  if let Some(listener) = http_listener {
    let listener_config = config.proxy.http.as_ref().expect("HTTP listener config must exist");
    let proxy_config = proxy_http::Config {
      connect_timeout,
      upstream_handshake_timeout: listener_config
        .upstream_handshake_timeout
        .unwrap_or(config::DEFAULT_HTTP_UPSTREAM_HANDSHAKE_TIMEOUT),
      request_body_timeout: listener_config
        .request_body_timeout
        .unwrap_or(config::DEFAULT_HTTP_REQUEST_BODY_TIMEOUT),
      response_header_timeout: listener_config
        .response_header_timeout
        .unwrap_or(config::DEFAULT_HTTP_RESPONSE_HEADER_TIMEOUT),
      buffer_size,
      connection_limit: connection_limit.clone(),
    };
    servers.spawn(proxy_http::serve_requests(
      listener,
      proxy_config,
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
    ));
  }
  if let Some(listener) = socks5_listener {
    let listener_config = config.proxy.socks5.as_ref().expect("SOCKS5 listener config must exist");
    let proxy_config = proxy_socks5::Config {
      connect_timeout,
      negotiation_timeout: listener_config
        .negotiation_timeout
        .unwrap_or(config::DEFAULT_SOCKS5_NEGOTIATION_TIMEOUT),
      buffer_size,
      connection_limit: connection_limit.clone(),
    };
    servers.spawn(proxy_socks5::serve_requests(
      listener,
      proxy_config,
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
    ));
  }
  if let Some(listener) = metrics_listener {
    servers.spawn(metrics::serve(listener, metrics.clone(), shutdown_rx.clone()));
  }

  let shutdown = ui::wait_for_shutdown();
  tokio::select! {
    code = shutdown => {
      log::info!("Shutting down; stopping listeners and draining active connections (30s deadline)");
      let _ = shutdown_tx.send(true);
      let drained = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(result) = servers.join_next().await {
          if let Err(error) = result { log::error!("Listener task failed during shutdown: {error}"); }
        }
      }).await;
      if drained.is_err() {
        report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
        log::warn!("Graceful shutdown deadline exceeded; aborting remaining connections and exiting process");
        // Some detached russh/Tokio tasks may not finish cooperatively when their
        // transport is wedged. Waiting for cancellation or runtime destruction
        // here would turn the 30-second deadline into an unbounded best-effort
        // timeout. The log call above is synchronous; exit now and let the OS
        // reclaim every remaining descriptor and task at this hard boundary.
        std::process::exit(0);
      }
      report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
      Err(ExitCode::from(code))
    }
    Some(result) = servers.join_next() => {
      if let Err(error) = result {
        log::error!("Listener task failed: {error}");
      } else {
        log::error!("A listener stopped unexpectedly");
      }
      let _ = shutdown_tx.send(true);
      servers.abort_all();
      while servers.join_next().await.is_some() {}
      report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
      Err(ExitCode::from(5))
    }
  }
}

#[cfg(test)]
mod production_safety_tests {
  use super::*;
  use std::net::SocketAddr;
  use std::sync::Arc;
  use std::time::Duration;

  use crate::connect_log::ConnectReporter;
  use crate::connector::{ConnectError, Connector};
  use crate::inet_addr::InetAddr;
  use crate::metrics::Metrics;
  use tokio::io::DuplexStream;
  use tokio::net::{TcpListener, TcpStream};
  use tokio::sync::{Semaphore, watch};

  struct NeverConnector;

  impl Connector for NeverConnector {
    type Connection = DuplexStream;

    async fn connect(
      &self,
      _dst: &InetAddr,
      _src: &SocketAddr,
      _timeout: Duration,
    ) -> Result<Self::Connection, ConnectError> {
      Err(ConnectError::NoSession { waited: Duration::ZERO })
    }
  }

  #[test]
  fn default_connection_and_buffer_limits_fit_the_memory_budget() {
    assert!(buffer_budget_within_limit(1024, 32 * 1024));
  }

  #[test]
  fn accepts_exactly_the_configured_memory_budget() {
    assert!(buffer_budget_within_limit(1024, 256 * 1024));
  }

  #[test]
  fn rejects_memory_budget_overflow_and_excessive_capacity() {
    assert!(!buffer_budget_within_limit(1024, 256 * 1024 + 1));
    assert!(!buffer_budget_within_limit(usize::MAX, usize::MAX));
  }
  async fn wait_for_active(metrics: &Metrics, expected: u64) {
    tokio::time::timeout(Duration::from_secs(3), async {
      loop {
        let snapshot = metrics.snapshot();
        if snapshot.http.active + snapshot.socks5.active == expected {
          break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
      }
    })
    .await
    .unwrap_or_else(|_| {
      let snapshot = metrics.snapshot();
      panic!(
        "aggregate active connection count did not reach {expected}; HTTP={}, SOCKS5={}",
        snapshot.http.active, snapshot.socks5.active
      );
    });
  }

  async fn wait_for_total(metrics: &Metrics, expected: u64) {
    tokio::time::timeout(Duration::from_secs(3), async {
      loop {
        let snapshot = metrics.snapshot();
        if snapshot.http.total + snapshot.socks5.total == expected {
          break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
      }
    })
    .await
    .expect("accepted connection count should reach the expected value");
  }

  #[tokio::test]
  async fn http_and_socks5_share_the_aggregate_connection_limit_and_release_permits() {
    let limit = Arc::new(Semaphore::new(4));
    let metrics = Metrics::new();
    let connector = Arc::new(NeverConnector);
    let reporter = Arc::new(ConnectReporter::new(Duration::ZERO));

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let http_server = tokio::spawn(crate::proxy_http::serve_requests(
      http_listener,
      crate::proxy_http::Config {
        connect_timeout: Duration::from_secs(1),
        upstream_handshake_timeout: Duration::from_secs(5),
        request_body_timeout: Duration::from_secs(5),
        response_header_timeout: Duration::from_secs(5),
        buffer_size: 1024,
        connection_limit: limit.clone(),
      },
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
    ));
    let socks_server = tokio::spawn(crate::proxy_socks5::serve_requests(
      socks_listener,
      crate::proxy_socks5::Config {
        connect_timeout: Duration::from_secs(1),
        negotiation_timeout: Duration::from_secs(5),
        buffer_size: 1024,
        connection_limit: limit.clone(),
      },
      connector,
      metrics.clone(),
      reporter,
      shutdown_rx,
    ));

    let mut clients = Vec::new();
    clients.push(TcpStream::connect(http_addr).await.unwrap());
    clients.push(TcpStream::connect(socks_addr).await.unwrap());
    clients.push(TcpStream::connect(http_addr).await.unwrap());
    clients.push(TcpStream::connect(socks_addr).await.unwrap());
    wait_for_active(&metrics, 4).await;

    // These connections complete the TCP handshake but must remain queued because
    // the aggregate permit pool is exhausted across both protocol listeners.
    let extra_http = TcpStream::connect(http_addr).await.unwrap();
    let extra_socks = TcpStream::connect(socks_addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let full = metrics.snapshot();
    assert_eq!(full.http.active + full.socks5.active, 4);

    // Closing any accepted client returns its shared permit, allowing one queued
    // connection from either listener to proceed without exceeding the cap.
    drop(clients.remove(0));
    wait_for_total(&metrics, 5).await;
    wait_for_active(&metrics, 4).await;

    drop(clients);
    drop(extra_http);
    drop(extra_socks);
    wait_for_active(&metrics, 0).await;

    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
      let (http_result, socks_result) = tokio::join!(http_server, socks_server);
      http_result.unwrap();
      socks_result.unwrap();
    })
    .await
    .expect("both listeners should drain and release all connection permits");
    assert_eq!(limit.available_permits(), 4);
  }
}
