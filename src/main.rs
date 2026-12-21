mod async_close;
mod capture;
mod cli;
mod config;
mod connect_log;
mod connector;
mod deserializers;
mod inet_addr;
mod init;
mod log_throttle;
mod logging;
mod metrics;
mod proxy_http;
mod proxy_listener;
mod proxy_socks5;
mod ssh_connector;
mod trace;
mod tunnel;
mod ui;

use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use env_logger::{Target, WriteStyle};
use log::Level;
use russh::keys::PrivateKey as SSHPrivateKey;
use russh::keys::PublicKey as SSHPublicKey;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::{net, task};
use tracing_appender::non_blocking::WorkerGuard;

use crate::cli::{Args, LogFormat};
use crate::logging::{TeeLogWriter, report_dropped_log_lines, rolling_log_appender};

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

const MAX_TUNNEL_BUFFER_BUDGET: usize = 512 * 1024 * 1024;
const SSH_CHANNEL_STATE_BUDGET: usize = 32 * 1024;
const JUMP_CHANNEL_WINDOW_BUDGET: usize = 8 * 1024 * 1024;
const RESERVED_FILE_DESCRIPTORS: usize = 32;

/// SSH private keys must not be readable or writable by group/other users.
/// Match OpenSSH's strict private-key permission policy on Unix. Other platforms
/// rely on their native ACL model and leave this check to the OS administrator.
#[cfg(unix)]
fn validate_private_key_permissions(path: &std::path::Path) -> Result<(), String> {
  use std::os::unix::fs::PermissionsExt;

  let metadata = std::fs::metadata(path).map_err(|error| format!("cannot inspect permissions: {error}"))?;
  let mode = metadata.permissions().mode();
  if mode & 0o077 != 0 {
    return Err(format!(
      "SSH private key has insecure permissions ({:04o}); remove all group/other permissions with `chmod 600 {}`",
      mode & 0o7777,
      path.display()
    ));
  }
  Ok(())
}

#[cfg(not(unix))]
fn validate_private_key_permissions(_path: &std::path::Path) -> Result<(), String> {
  Ok(())
}

/// Config files contain SSH endpoints, account names and key paths. They are not
/// private keys, so permissive modes are a warning rather than a startup blocker.
#[cfg(unix)]
fn config_permissions_warning(path: &std::path::Path) -> Option<String> {
  use std::os::unix::fs::PermissionsExt;

  let metadata = std::fs::metadata(path).ok()?;
  let mode = metadata.permissions().mode();
  (mode & 0o077 != 0).then(|| {
    format!(
      "config file permissions are {:04o}; consider `chmod 600 {}` because it contains SSH endpoint and account metadata",
      mode & 0o7777,
      path.display()
    )
  })
}

#[cfg(not(unix))]
fn config_permissions_warning(_path: &std::path::Path) -> Option<String> {
  None
}

/// Reserves descriptors for SSH, listeners, metrics, logs and runtime internals.
fn connection_capacity_from_nofile(soft_limit: usize) -> usize {
  soft_limit.saturating_sub(RESERVED_FILE_DESCRIPTORS)
}

/// Reads the process soft RLIMIT_NOFILE on Linux without spawning a shell.
/// Other platforms retain OS-level EMFILE recovery rather than guessing a limit.
#[cfg(target_os = "linux")]
fn available_connection_descriptors() -> Option<usize> {
  let limits = std::fs::read_to_string("/proc/self/limits").ok()?;
  let line = limits.lines().find(|line| line.starts_with("Max open files"))?;
  let soft = line.split_whitespace().nth(3)?;
  Some(connection_capacity_from_nofile(soft.parse::<usize>().ok()?))
}

#[cfg(not(target_os = "linux"))]
fn available_connection_descriptors() -> Option<usize> {
  None
}

/// Checks copy buffers, the per-channel SSH receive window, channel/task state,
/// and the single shared Jump Host transport window against the memory budget.
/// Overflow is rejected rather than wrapping into an apparently safe budget.
fn buffer_budget_within_limit(
  max_connections: usize,
  buffer_size: usize,
  ssh_window_size: u32,
  jump_window_size: u32,
) -> bool {
  // The SSH receive window bounds payload the peer may have in flight per
  // direct-tcpip channel. Add both application copy buffers and a conservative
  // allowance for channel/task/queue state. The Jump Host transport uses one
  // outer channel shared by all proxied channels, so account for it once.
  buffer_size
    .checked_mul(2)
    .and_then(|bytes| bytes.checked_add(ssh_window_size as usize))
    .and_then(|bytes| bytes.checked_add(SSH_CHANNEL_STATE_BUDGET))
    .and_then(|per_connection| max_connections.checked_mul(per_connection))
    .and_then(|bytes| bytes.checked_add(jump_window_size as usize))
    .is_some_and(|bytes| bytes <= MAX_TUNNEL_BUFFER_BUDGET)
}

#[derive(Clone, Copy)]
enum ShutdownCause {
  Signal,
  ListenerExit,
}

impl ShutdownCause {
  fn listener_failure_message(self) -> &'static str {
    match self {
      Self::Signal => "Listener task failed during shutdown",
      Self::ListenerExit => "Listener task failed while stopping after an unexpected exit",
    }
  }
}

/// Shared graceful drain sequence for both a handled shutdown signal and an
/// unexpected listener exit. The caller owns the graceful and forced-cleanup deadlines.
async fn drain_runtime(
  connector: &ssh_connector::Connector,
  metrics: &metrics::Metrics,
  servers: &mut JoinSet<()>,
  cause: ShutdownCause,
) {
  // This barrier ensures every channel-open/reconnect operation admitted before
  // shutdown has finished before the proxy listeners and established tunnels drain.
  connector.wait_for_tunnel_setups().await;
  while let Some(result) = servers.join_next().await {
    if let Err(error) = result {
      log::error!("{}: {error}", cause.listener_failure_message());
    }
  }
  connector.shutdown().await;
  let snapshot = metrics.snapshot();
  log::info!(
    "Shutdown resource accounting: http_active={} socks5_active={} ssh_channel_open_in_flight={} ssh_channel_close_in_flight={} ssh_channel_close_completed={} ssh_channel_close_errors={} ssh_channel_close_timeouts={} ssh_session_up={}",
    snapshot.http.active,
    snapshot.socks5.active,
    snapshot.ssh_channel_open_in_flight,
    snapshot.ssh_channel_close_in_flight,
    snapshot.ssh_channel_close_completed,
    snapshot.ssh_channel_close_errors,
    snapshot.ssh_channel_close_timeouts,
    snapshot.ssh_up,
  );
}

async fn main_with_result() -> Result<(), ExitCode> {
  let args = Args::parse();
  let config = task::block_in_place(|| config::Config::read_from_file(args.config_path.as_path())).map_err(|e| {
    let path = args.config_path.as_path().to_string_lossy();
    eprintln!("Failed to open config file `{path}`: {e}");
    ExitCode::from(3)
  })?;

  if let Some(warning) = config_permissions_warning(args.config_path.as_path()) {
    eprintln!("Warning: {warning}");
  }

  // Resolve every proxy default once at the configuration boundary. Runtime code
  // receives complete settings and never repeats fallback logic.
  let proxy_config = config.proxy.resolve();
  let allow_unauthenticated_remote = proxy_config.allow_unauthenticated_remote;
  let connect_timeouts = proxy_config.connect_timeouts;
  let buffer_size = proxy_config.buffer_size;
  let configured_max_connections = proxy_config.max_connections;
  let max_connections = match available_connection_descriptors() {
    Some(0) => {
      eprintln!(
        "RLIMIT_NOFILE leaves no descriptors for proxy connections after reserving {RESERVED_FILE_DESCRIPTORS}"
      );
      return Err(ExitCode::from(3));
    }
    Some(available) if available < configured_max_connections => {
      eprintln!(
        "Warning: proxy.max_connections={configured_max_connections} exceeds RLIMIT_NOFILE capacity; reserving {RESERVED_FILE_DESCRIPTORS} descriptors and capping active connections at {available}"
      );
      available
    }
    _ => configured_max_connections,
  };
  let ssh_window_size = config.ssh.window_size.unwrap_or(config::DEFAULT_SSH_WINDOW_SIZE);
  let jump_window_size = ssh_window_size.saturating_mul(4).max(JUMP_CHANNEL_WINDOW_BUDGET as u32);
  if !buffer_budget_within_limit(max_connections, buffer_size, ssh_window_size, jump_window_size) {
    eprintln!("proxy connection, copy-buffer, SSH receive-window and channel-state budget exceeds 512 MiB");
    return Err(ExitCode::from(3));
  }
  let connection_limit = Arc::new(Semaphore::new(max_connections));

  if proxy_config.http.is_none() && proxy_config.socks5.is_none() {
    eprintln!("No listening addresses configured");
    return Err(ExitCode::from(3));
  }

  validate_private_key_permissions(config.ssh.identity_file.as_path()).map_err(|error| {
    eprintln!("SSH identity file `{}`: {error}", config.ssh.identity_file.display());
    ExitCode::from(3)
  })?;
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

  let http_listener = match &proxy_config.http {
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
  let socks5_listener = match &proxy_config.socks5 {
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
  logger_builder.filter_level(log::LevelFilter::Trace).parse_default_env();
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
    // Render wall-clock time in the machine's configured local timezone. If the
    // platform cannot determine its offset, retain an explicit UTC timestamp.
    logger_builder.format(move |f, record| {
      let level_style = f.default_level_style(record.level());
      let result = writeln!(
        f,
        "[{} {level_style}{:<5}{level_style:#} {}] {}",
        time::OffsetDateTime::now_local()
          .unwrap_or_else(|_| time::OffsetDateTime::now_utc())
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
  // Keep the logger capable of emitting diagnostics, but default to INFO until D is pressed.
  log::set_max_level(if std::env::var_os("RUST_LOG").is_some() {
    log::LevelFilter::Trace
  } else {
    log::LevelFilter::Info
  });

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

  let ssh_tuning = config.ssh.resolve_tuning();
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
      validate_private_key_permissions(key_path).map_err(|error| {
        eprintln!("SSH identity file for the jump host `{}`: {error}", key_path.display());
        ExitCode::from(3)
      })?;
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
  let reporter = Arc::new(connect_log::ConnectReporter::new(ssh_tuning.log_repeat_interval));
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
    backoff_min_delay: ssh_tuning.backoff_min_delay,
    backoff_max_delay: ssh_tuning.backoff_max_delay,
    backoff_factor: ssh_tuning.backoff_factor,
    keepalive_interval: ssh_tuning.keepalive_interval,
    keepalive_threshold: ssh_tuning.keepalive_threshold,
    log_repeat_interval: ssh_tuning.log_repeat_interval,
    preferred,
    window_size: ssh_tuning.window_size,
    max_packet_size: ssh_tuning.max_packet_size,
    health: ssh_tuning.health.clone(),
    metrics: metrics.clone(),
  };
  let connector = Arc::new(ssh_connector::Connector::new(ssh_config).await);
  let (shutdown_tx, shutdown_rx) = watch::channel(false);
  let force_cancel = tokio_util::sync::CancellationToken::new();
  let mut servers = JoinSet::new();
  if let Some(listener) = http_listener {
    let listener_config = proxy_config.http.expect("HTTP listener config must exist");
    let http_runtime_config = proxy_http::Config {
      connect_timeouts,
      client_header_timeout: listener_config.client_header_timeout,
      request_send_timeout: listener_config.request_send_timeout,
      response_header_timeout: listener_config.response_header_timeout,
      buffer_size,
      connection_limit: connection_limit.clone(),
    };
    servers.spawn(proxy_http::serve_requests(
      listener,
      http_runtime_config,
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
      force_cancel.clone(),
    ));
  }
  if let Some(listener) = socks5_listener {
    let listener_config = proxy_config.socks5.expect("SOCKS5 listener config must exist");
    let socks5_runtime_config = proxy_socks5::Config {
      connect_timeouts,
      negotiation_timeout: listener_config.negotiation_timeout,
      buffer_size,
      connection_limit: connection_limit.clone(),
    };
    servers.spawn(proxy_socks5::serve_requests(
      listener,
      socks5_runtime_config,
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
      force_cancel.clone(),
    ));
  }
  if let Some(listener) = metrics_listener {
    servers.spawn(metrics::serve(listener, metrics.clone(), shutdown_rx.clone()));
  }

  let shutdown = ui::wait_for_shutdown();
  tokio::select! {
    code = shutdown => {
      log::info!("Shutting down; stopping listeners and draining active connections (30s deadline)");
      connector.begin_shutdown();
      let _ = shutdown_tx.send(true);
      let drained = tokio::time::timeout(
        Duration::from_secs(30),
        drain_runtime(&connector, &metrics, &mut servers, ShutdownCause::Signal),
      )
      .await;
      if drained.is_err() {
        report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
        log::warn!("Graceful drain deadline exceeded; cancelling remaining HTTP/SOCKS5 connections");
        force_cancel.cancel();
        let forced = tokio::time::timeout(
          Duration::from_secs(5),
          drain_runtime(&connector, &metrics, &mut servers, ShutdownCause::Signal),
        ).await;
        if forced.is_ok() {
          report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
          drop(_ui_guard);
          return Err(ExitCode::from(code));
        }
        log::warn!("Forced connection cleanup did not finish within 5s; exiting process");
        // Some detached russh/Tokio tasks may not finish cooperatively when their
        // transport is wedged. Waiting for cancellation or runtime destruction
        // here would turn the 30-second deadline into an unbounded best-effort
        // timeout. The log call above is synchronous; exit now and let the OS
        // reclaim every remaining descriptor and task at this hard boundary.
        // `process::exit` skips Drop, so restore the user's terminal explicitly first.
        drop(_ui_guard);
        std::process::exit(i32::from(code));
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
      connector.begin_shutdown();
      let _ = shutdown_tx.send(true);
      // Remaining listeners use the same graceful connection-drain path as a
      // handled signal. Aborting their parent tasks would detach HTTP upgrade tasks
      // from their TaskTracker and bypass the process-wide drain deadline.
      let drained = tokio::time::timeout(
        Duration::from_secs(30),
        drain_runtime(&connector, &metrics, &mut servers, ShutdownCause::ListenerExit),
      )
      .await;
      if drained.is_err() {
        report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
        log::warn!("Shutdown after an unexpected listener exit exceeded 30s; cancelling remaining connections");
        force_cancel.cancel();
        let forced = tokio::time::timeout(
          Duration::from_secs(5),
          drain_runtime(&connector, &metrics, &mut servers, ShutdownCause::ListenerExit),
        ).await;
        if forced.is_ok() {
          report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
          drop(_ui_guard);
          return Err(ExitCode::from(5));
        }
        log::warn!("Forced connection cleanup did not finish within 5s; exiting process");
        drop(_ui_guard);
        std::process::exit(5);
      }
      report_dropped_log_lines(log_drop_counter.as_ref(), ui.as_ref());
      Err(ExitCode::from(5))
    }
  }
}

#[cfg(test)]
#[path = "tests/main.rs"]
mod tests;
