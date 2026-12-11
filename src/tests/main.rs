use super::*;
use clap::Parser;
use std::path::{Path, PathBuf};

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

mod production_safety_tests {
  use super::*;
  use std::net::SocketAddr;
  use std::sync::Arc;
  use std::time::Duration;

  use crate::connect_log::ConnectReporter;
  use crate::connector::{ConnectError, ConnectTimeouts, Connector};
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
      _timeouts: ConnectTimeouts,
    ) -> Result<Self::Connection, ConnectError> {
      Err(ConnectError::NoSession { waited: Duration::ZERO })
    }
  }

  #[cfg(unix)]
  #[test]
  fn config_permissions_warn_when_readable_by_group_or_other() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};

    let unique = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let path = std::env::temp_dir().join(format!("sshproxy-config-perms-{}-{unique}", std::process::id()));
    std::fs::write(&path, "proxy: {}\n").unwrap();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(config_permissions_warning(&path).is_none());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(config_permissions_warning(&path).unwrap().contains("chmod 600"));
    std::fs::remove_file(path).unwrap();
  }

  #[cfg(unix)]
  #[test]
  fn ssh_private_key_permissions_reject_group_or_other_access() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};

    let unique = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let path = std::env::temp_dir().join(format!("sshproxy-key-perms-{}-{unique}", std::process::id()));
    std::fs::write(&path, b"not a real key; only file metadata is inspected").unwrap();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(validate_private_key_permissions(&path).is_ok());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    assert!(validate_private_key_permissions(&path).is_ok());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let error = validate_private_key_permissions(&path).unwrap_err();
    assert!(error.contains("chmod 600"));
    std::fs::remove_file(path).unwrap();
  }

  #[test]
  fn file_descriptor_capacity_reserves_runtime_descriptors() {
    assert_eq!(connection_capacity_from_nofile(1024), 992);
    assert_eq!(connection_capacity_from_nofile(64), 32);
    assert_eq!(connection_capacity_from_nofile(16), 0);
  }

  #[test]
  fn default_connection_and_buffer_limits_fit_the_memory_budget() {
    assert!(buffer_budget_within_limit(
      1024,
      32 * 1024,
      crate::config::DEFAULT_SSH_WINDOW_SIZE,
      8 * 1024 * 1024
    ));
  }

  #[test]
  fn memory_budget_supports_two_thousand_forty_eight_default_sized_tunnels() {
    assert!(buffer_budget_within_limit(2048, 32 * 1024, 128 * 1024, 8 * 1024 * 1024));
    assert!(!buffer_budget_within_limit(
      4096,
      32 * 1024,
      128 * 1024,
      8 * 1024 * 1024
    ));
  }

  #[test]
  fn rejects_a_large_per_connection_memory_budget() {
    assert!(!buffer_budget_within_limit(
      1024,
      256 * 1024,
      crate::config::DEFAULT_SSH_WINDOW_SIZE,
      8 * 1024 * 1024
    ));
  }

  #[test]
  fn rejects_memory_budget_overflow_and_excessive_capacity() {
    assert!(!buffer_budget_within_limit(
      1024,
      256 * 1024 + 1,
      crate::config::DEFAULT_SSH_WINDOW_SIZE,
      8 * 1024 * 1024
    ));
    assert!(!buffer_budget_within_limit(usize::MAX, usize::MAX, u32::MAX, u32::MAX));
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
        connect_timeouts: ConnectTimeouts {
          session_ready: Duration::from_secs(1),
          channel_open: Duration::from_secs(1),
          total: Duration::from_secs(3),
        },
        client_header_timeout: Duration::from_secs(30),
        request_send_timeout: Duration::from_secs(5),
        response_header_timeout: Duration::from_secs(5),
        buffer_size: 1024,
        connection_limit: limit.clone(),
      },
      connector.clone(),
      metrics.clone(),
      reporter.clone(),
      shutdown_rx.clone(),
      tokio_util::sync::CancellationToken::new(),
    ));
    let socks_server = tokio::spawn(crate::proxy_socks5::serve_requests(
      socks_listener,
      crate::proxy_socks5::Config {
        connect_timeouts: ConnectTimeouts {
          session_ready: Duration::from_secs(1),
          channel_open: Duration::from_secs(1),
          total: Duration::from_secs(3),
        },
        negotiation_timeout: Duration::from_secs(5),
        buffer_size: 1024,
        connection_limit: limit.clone(),
      },
      connector,
      metrics.clone(),
      reporter,
      shutdown_rx,
      tokio_util::sync::CancellationToken::new(),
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
