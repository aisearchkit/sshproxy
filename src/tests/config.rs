use super::*;

mod config_duration_tests {
  use super::*;

  #[test]
  fn parse_config_duration() {
    let result = ConfigDuration::from_str("10s").map(|value| value.value);
    assert_eq!(result, Ok(Duration::from_secs(10)))
  }

  /// Regression test: `SshKeepaliveConfig.interval` (and friends) are plain
  /// `Duration` fields deserialized via `deserialize_duration`, not `ConfigDuration`
  /// directly -- this broke in practice ("expected mapping start") before
  /// `deserialize_with` was wired up, because bare `Duration` has no human-friendly
  /// `Deserialize` impl of its own.
  #[test]
  fn keepalive_interval_accepts_duration_string() {
    let yaml = "interval: 37s\nthreshold: 3\n";
    let config: SshKeepaliveConfig = serde_saphyr::from_reader(yaml.as_bytes()).unwrap();
    assert_eq!(config.interval, Duration::from_secs(37));
    assert_eq!(config.threshold, 3);
  }
  #[test]
  fn keepalive_rejects_disabled_or_excessive_values() {
    for yaml in [
      "interval: 0s\nthreshold: 3\n",
      "interval: 6m\nthreshold: 3\n",
      "interval: 5s\nthreshold: 0\n",
      "interval: 5s\nthreshold: 11\n",
    ] {
      let config: Result<SshKeepaliveConfig, _> = serde_saphyr::from_reader(yaml.as_bytes());
      assert!(config.is_err(), "accepted invalid keepalive config: {yaml}");
    }
  }
}

mod config_bytes_tests {
  use super::*;

  #[test]
  fn parse_config_bytes() {
    for (input, expected) in [
      ("8K", 8 * 1024),
      ("8k", 8 * 1024),
      ("8M", 8 * 1024 * 1024),
      ("8m", 8 * 1024 * 1024),
      ("2G", 2 * 1024 * 1024 * 1024),
      ("2g", 2 * 1024 * 1024 * 1024),
      ("128", 128),
    ] {
      let result = ConfigBytes::from_str(input).map(|value| value.value);
      assert_eq!(result, Ok(expected), "failed to parse {input}");
    }
  }

  #[test]
  fn parse_config_bytes_rejects_invalid_suffixes_and_overflow() {
    for input in ["", "K", "8KB", "8b", "-8k", "18446744073709551615g"] {
      assert!(ConfigBytes::from_str(input).is_err(), "accepted {input}");
    }
  }
}

mod ssh_tuning_tests {
  use super::*;

  #[test]
  fn window_size_parses_and_enforces_bounds() {
    let ok: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nwindow_size: 8M\n".as_bytes(),
    )
    .unwrap();
    assert_eq!(ok.window_size, Some(8 * 1024 * 1024));

    let lowercase: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nwindow_size: 128k\n".as_bytes(),
    )
    .unwrap();
    assert_eq!(lowercase.window_size, Some(128 * 1024));

    let too_big: Result<SshConfig, _> = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nwindow_size: 512M\n".as_bytes(),
    );
    assert!(too_big.is_err());
  }

  #[test]
  fn remote_proxy_binding_is_disabled_by_default_and_explicit_when_enabled() {
    let safe: ProxyConfig = serde_saphyr::from_reader("http:\n  listen: 127.0.0.1:2080\n".as_bytes()).unwrap();
    assert!(!safe.allow_unauthenticated_remote);

    let enabled: ProxyConfig = serde_saphyr::from_reader("allow_unauthenticated_remote: true\n".as_bytes()).unwrap();
    assert!(enabled.allow_unauthenticated_remote);
  }

  #[test]
  fn ssh_health_probe_parses_and_validates_configuration() {
    let yaml = "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\nhealth:\n  probe: 192.168.3.20:443\n  interval: 10s\n  timeout: 2s\n  failure_threshold: 2\n";
    let config: SshConfig = serde_saphyr::from_reader(yaml.as_bytes()).unwrap();
    let health = config.health.unwrap();
    assert_eq!(health.probe.to_string(), "192.168.3.20:443");
    assert_eq!(health.interval, Duration::from_secs(10));
    assert_eq!(health.timeout, Duration::from_secs(2));
    assert_eq!(health.failure_threshold, 2);

    let defaults: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\nhealth:\n  probe: 10.0.0.10:443\n".as_bytes(),
    ).unwrap();
    let defaults = defaults.health.unwrap();
    assert_eq!(defaults.interval, DEFAULT_SSH_HEALTH_INTERVAL);
    assert_eq!(defaults.timeout, DEFAULT_SSH_HEALTH_TIMEOUT);
    assert_eq!(defaults.failure_threshold, 3);

    for health in [
      "probe: 192.168.3.20\n",   // a port is required
      "probe: 192.168.3.20:0\n", // port zero is not a connectable service
      "probe: 192.168.3.20:443\ninterval: 1s\n",
      "probe: 192.168.3.20:443\ntimeout: 20s\ninterval: 5s\n",
      "probe: 192.168.3.20:443\nfailure_threshold: 0\n",
    ] {
      let yaml =
        format!("user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\nhealth:\n  {health}");
      let parsed: Result<SshConfig, _> = serde_saphyr::from_reader(yaml.as_bytes());
      assert!(parsed.is_err(), "accepted invalid health config: {yaml}");
    }
  }

  #[test]
  fn resolved_ssh_tuning_applies_defaults_once() {
    let raw: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\n".as_bytes(),
    )
    .unwrap();
    let resolved = raw.resolve_tuning();
    assert_eq!(resolved.backoff_min_delay, DEFAULT_SSH_BACKOFF_MIN_DELAY);
    assert_eq!(resolved.backoff_max_delay, DEFAULT_SSH_BACKOFF_MAX_DELAY);
    assert_eq!(resolved.backoff_factor, DEFAULT_SSH_BACKOFF_FACTOR);
    assert_eq!(resolved.keepalive_interval, DEFAULT_SSH_KEEPALIVE_INTERVAL);
    assert_eq!(resolved.keepalive_threshold, DEFAULT_SSH_KEEPALIVE_THRESHOLD);
    assert_eq!(resolved.log_repeat_interval, DEFAULT_SSH_LOG_REPEAT_INTERVAL);
    assert_eq!(resolved.window_size, DEFAULT_SSH_WINDOW_SIZE);
    assert_eq!(resolved.max_packet_size, DEFAULT_SSH_MAX_PACKET_SIZE);
  }

  #[test]
  fn resolved_ssh_tuning_preserves_explicit_values() {
    let raw: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nbackoff:\n  min_delay: 200ms\n  max_delay: 4s\n  factor: 1.5\nkeepalive:\n  interval: 17s\n  threshold: 4\nlog_repeat_interval: 2m\nwindow_size: 8M\nmax_packet_size: 60K\n".as_bytes(),
    )
    .unwrap();
    let resolved = raw.resolve_tuning();
    assert_eq!(resolved.backoff_min_delay, Duration::from_millis(200));
    assert_eq!(resolved.backoff_max_delay, Duration::from_secs(4));
    assert_eq!(resolved.backoff_factor, 1.5);
    assert_eq!(resolved.keepalive_interval, Duration::from_secs(17));
    assert_eq!(resolved.keepalive_threshold, 4);
    assert_eq!(resolved.log_repeat_interval, Duration::from_secs(120));
    assert_eq!(resolved.window_size, 8 * 1024 * 1024);
    assert_eq!(resolved.max_packet_size, 60 * 1024);
  }

  #[test]
  fn reconnect_backoff_rejects_invalid_bounds_and_non_finite_factors() {
    for yaml in [
      "min_delay: 0s\nmax_delay: 10s\nfactor: 2.0\n",
      "min_delay: 10s\nmax_delay: 1s\nfactor: 2.0\n",
      "min_delay: 1s\nmax_delay: 16m\nfactor: 2.0\n",
      "min_delay: 1s\nmax_delay: 10s\nfactor: .nan\n",
    ] {
      let config: Result<SshBackoffConfig, _> = serde_saphyr::from_reader(yaml.as_bytes());
      assert!(config.is_err(), "accepted invalid backoff config: {yaml}");
    }
  }

  #[test]
  fn unknown_configuration_keys_are_rejected() {
    let config: Result<ProxyConfig, _> = serde_saphyr::from_reader("max_connection: 10\n".as_bytes());
    assert!(config.is_err());
  }

  #[test]
  fn max_connections_has_safe_bounds() {
    let valid: ProxyConfig = serde_saphyr::from_reader("max_connections: 2048\n".as_bytes()).unwrap();
    assert_eq!(valid.max_connections, Some(2048));

    let zero: Result<ProxyConfig, _> = serde_saphyr::from_reader("max_connections: 0\n".as_bytes());
    assert!(zero.is_err());
    let excessive: Result<ProxyConfig, _> = serde_saphyr::from_reader("max_connections: 65537\n".as_bytes());
    assert!(excessive.is_err());
  }

  #[test]
  fn max_packet_size_rejects_below_protocol_minimum() {
    let too_small: Result<SshConfig, _> = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nmax_packet_size: 1K\n".as_bytes(),
    );
    assert!(too_small.is_err());
  }

  #[test]
  fn max_packet_size_rejects_values_russh_would_log_as_invalid() {
    let config: Result<SshConfig, _> = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nmax_packet_size: 66K\n".as_bytes(),
    );
    assert!(config.is_err());
  }

  #[test]
  fn ciphers_and_kex_default_to_none_when_omitted() {
    let config: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\n".as_bytes(),
    )
    .unwrap();
    assert!(config.ciphers.is_none());
    assert!(config.kex.is_none());
    assert!(!config.compression);
  }

  #[test]
  fn ciphers_list_parses_in_order() {
    let config: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: 127.0.0.1\nserver_public_key_file: /p\nciphers: [a, b, c]\n".as_bytes(),
    )
    .unwrap();
    assert_eq!(
      config.ciphers,
      Some(vec!["a".to_owned(), "b".to_owned(), "c".to_owned()])
    );
  }

  #[test]
  fn jump_is_optional_and_its_user_and_key_default_to_none() {
    let none: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\n".as_bytes(),
    )
    .unwrap();
    assert!(none.jump.is_none());

    let config: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\njump:\n  server: jump.example.net\n  server_public_key_file: /jp\n".as_bytes(),
    )
    .unwrap();
    let jump = config.jump.unwrap();
    assert!(jump.user.is_none());
    assert!(jump.identity_file.is_none());
    assert_eq!(jump.server_public_key_file, PathBuf::from("/jp"));
    assert_eq!(
      jump.server_addr.with_default_port(22).to_string(),
      "jump.example.net:22"
    );
  }

  #[test]
  fn optional_jump_identity_path_rejects_empty_string() {
    let config: Result<SshConfig, _> = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\njump:\n  server: jump.example.net\n  server_public_key_file: /jp\n  identity_file: ''\n".as_bytes(),
    );
    assert!(config.is_err());
  }

  #[test]
  fn jump_host_requires_its_own_host_key_pin() {
    let missing: Result<SshConfig, _> = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\njump:\n  server: jump.example.net\n"
        .as_bytes(),
    );
    assert!(missing.is_err());
  }

  #[test]
  fn rejects_ssh_config_without_host_key_pin() {
    let missing: Result<SshConfig, _> =
      serde_saphyr::from_reader("user: u\nidentity_file: /k\nserver: ssh.example.com\n".as_bytes());
    assert!(missing.is_err());
  }

  #[test]
  fn jump_accepts_its_own_user_key_and_port() {
    let config: SshConfig = serde_saphyr::from_reader(
      "user: u\nidentity_file: /k\nserver: ssh.example.com\nserver_public_key_file: /p\njump:\n  user: j\n  identity_file: /jk\n  server: jump.example.net:2222\n  server_public_key_file: /jp\n"
        .as_bytes(),
    )
    .unwrap();
    let jump = config.jump.unwrap();
    assert_eq!(jump.user.as_deref(), Some("j"));
    assert_eq!(jump.identity_file, Some(PathBuf::from("/jk")));
    assert_eq!(jump.server_public_key_file, PathBuf::from("/jp"));
    assert_eq!(
      jump.server_addr.with_default_port(22).to_string(),
      "jump.example.net:2222"
    );
  }
}

mod proxy_timeout_tests {
  use super::*;

  #[test]
  fn protocol_timeouts_are_independently_configurable() {
    let config: ProxyConfig = serde_saphyr::from_reader(
      "session_ready_timeout: 4s\nchannel_open_timeout: 6s\ntunnel_setup_timeout: 20s\nhttp:\n  listen: 127.0.0.1:2080\n  client_header_timeout: 45s\n  request_send_timeout: 60s\n  response_header_timeout: 15s\nsocks5:\n  listen: 127.0.0.1:3080\n  negotiation_timeout: 8s\n".as_bytes(),
    )
    .unwrap();
    let http = config.http.unwrap();
    let socks5 = config.socks5.unwrap();
    assert_eq!(http.client_header_timeout, Some(Duration::from_secs(45)));
    assert_eq!(http.request_send_timeout, Some(Duration::from_secs(60)));
    assert_eq!(http.response_header_timeout, Some(Duration::from_secs(15)));
    assert_eq!(socks5.negotiation_timeout, Some(Duration::from_secs(8)));
    assert_eq!(config.session_ready_timeout, Some(Duration::from_secs(4)));
    assert_eq!(config.channel_open_timeout, Some(Duration::from_secs(6)));
    assert_eq!(config.tunnel_setup_timeout, Some(Duration::from_secs(20)));
  }

  #[test]
  fn removed_legacy_timeout_keys_are_rejected() {
    for key in [
      "request_timeout",
      "http_request_body_timeout",
      "http_response_timeout",
      "upstream_handshake_timeout",
      "connect_timeout",
    ] {
      let yaml = format!("{key}: 10s\n");
      let config: Result<ProxyConfig, _> = serde_saphyr::from_reader(yaml.as_bytes());
      assert!(
        config.is_err(),
        "removed legacy key {key} must not be silently accepted"
      );
    }
    for key in ["upstream_handshake_timeout", "request_body_timeout"] {
      let yaml = format!("http:\n  listen: 127.0.0.1:2080\n  {key}: 10s\n");
      let config: Result<ProxyConfig, _> = serde_saphyr::from_reader(yaml.as_bytes());
      assert!(
        config.is_err(),
        "removed nested HTTP key {key} must not be silently accepted"
      );
    }
  }

  #[test]
  fn resolved_proxy_config_applies_defaults_once() {
    let raw: ProxyConfig =
      serde_saphyr::from_reader("http:\n  listen: 127.0.0.1:2080\nsocks5:\n  listen: 127.0.0.1:3080\n".as_bytes())
        .unwrap();
    let resolved = raw.resolve();
    let http = resolved.http.unwrap();
    let socks5 = resolved.socks5.unwrap();

    assert_eq!(http.client_header_timeout, DEFAULT_HTTP_CLIENT_HEADER_TIMEOUT);
    assert_eq!(http.request_send_timeout, DEFAULT_HTTP_REQUEST_SEND_TIMEOUT);
    assert_eq!(http.response_header_timeout, DEFAULT_HTTP_RESPONSE_HEADER_TIMEOUT);
    assert_eq!(socks5.negotiation_timeout, DEFAULT_SOCKS5_NEGOTIATION_TIMEOUT);
    assert_eq!(
      resolved.connect_timeouts.session_ready,
      DEFAULT_SSH_SESSION_READY_TIMEOUT
    );
    assert_eq!(resolved.connect_timeouts.channel_open, DEFAULT_SSH_CHANNEL_OPEN_TIMEOUT);
    assert_eq!(resolved.connect_timeouts.total, DEFAULT_TUNNEL_SETUP_TIMEOUT);
    assert_eq!(resolved.buffer_size, DEFAULT_PROXY_BUFFER_SIZE);
    assert_eq!(resolved.max_connections, DEFAULT_PROXY_MAX_CONNECTIONS);
    assert!(!resolved.allow_unauthenticated_remote);
  }

  #[test]
  fn resolved_proxy_config_preserves_explicit_values() {
    let raw: ProxyConfig = serde_saphyr::from_reader(
      "session_ready_timeout: 4s\nchannel_open_timeout: 6s\ntunnel_setup_timeout: 20s\nbuffer_size: 64K\nmax_connections: 2048\nallow_unauthenticated_remote: true\nhttp:\n  listen: 127.0.0.1:2080\n  client_header_timeout: 45s\n  request_send_timeout: 60s\n  response_header_timeout: 15s\nsocks5:\n  listen: 127.0.0.1:3080\n  negotiation_timeout: 8s\n".as_bytes(),
    )
    .unwrap();
    let resolved = raw.resolve();
    let http = resolved.http.unwrap();
    let socks5 = resolved.socks5.unwrap();

    assert_eq!(http.client_header_timeout, Duration::from_secs(45));
    assert_eq!(http.request_send_timeout, Duration::from_secs(60));
    assert_eq!(http.response_header_timeout, Duration::from_secs(15));
    assert_eq!(socks5.negotiation_timeout, Duration::from_secs(8));
    assert_eq!(resolved.connect_timeouts.session_ready, Duration::from_secs(4));
    assert_eq!(resolved.connect_timeouts.channel_open, Duration::from_secs(6));
    assert_eq!(resolved.connect_timeouts.total, Duration::from_secs(20));
    assert_eq!(resolved.buffer_size, 64 * 1024);
    assert_eq!(resolved.max_connections, 2048);
    assert!(resolved.allow_unauthenticated_remote);
  }

  #[test]
  fn protocol_timeouts_default_independently() {
    let config: ProxyConfig =
      serde_saphyr::from_reader("http:\n    listen: 127.0.0.1:2080\nsocks5:\n  listen: 127.0.0.1:3080\n".as_bytes())
        .unwrap();
    let http = config.http.unwrap();
    let socks5 = config.socks5.unwrap();
    assert_eq!(http.client_header_timeout, None);
    assert_eq!(http.request_send_timeout, None);
    assert_eq!(http.response_header_timeout, None);
    assert_eq!(socks5.negotiation_timeout, None);
    assert_eq!(config.session_ready_timeout, None);
    assert_eq!(config.channel_open_timeout, None);
    assert_eq!(config.tunnel_setup_timeout, None);
    assert_eq!(DEFAULT_SSH_SESSION_READY_TIMEOUT, Duration::from_secs(10));
    assert_eq!(DEFAULT_SSH_CHANNEL_OPEN_TIMEOUT, Duration::from_secs(10));
    assert_eq!(DEFAULT_TUNNEL_SETUP_TIMEOUT, Duration::from_secs(30));
    assert_eq!(DEFAULT_HTTP_CLIENT_HEADER_TIMEOUT, Duration::from_secs(30));
    assert_eq!(DEFAULT_HTTP_REQUEST_SEND_TIMEOUT, Duration::from_secs(60));
    assert_eq!(DEFAULT_HTTP_RESPONSE_HEADER_TIMEOUT, Duration::from_secs(10));
    assert_eq!(DEFAULT_SOCKS5_NEGOTIATION_TIMEOUT, Duration::from_secs(10));
  }
}

mod expand_path_tests {
  use super::*;

  #[test]
  fn expands_home_and_env_vars() {
    unsafe {
      std::env::set_var("SSHPROXY_TEST_HOME", "/home/example");
    }
    assert_eq!(expand_path("/etc/sshproxy").unwrap(), PathBuf::from("/etc/sshproxy"));
    assert_eq!(
      expand_path("$SSHPROXY_TEST_HOME/.ssh/id_ed25519").unwrap(),
      PathBuf::from("/home/example/.ssh/id_ed25519")
    );
    assert_eq!(
      expand_path("${SSHPROXY_TEST_HOME}/.ssh/id_ed25519").unwrap(),
      PathBuf::from("/home/example/.ssh/id_ed25519")
    );
    unsafe {
      std::env::remove_var("SSHPROXY_TEST_HOME");
    }
  }

  #[test]
  fn rejects_malformed_braced_variable_expansion() {
    assert!(expand_path("${SSHPROXY_TEST_HOME/.ssh/key").is_err());
    assert!(expand_path("${}/.ssh/key").is_err());
  }

  #[test]
  fn rejects_unset_variable() {
    assert!(expand_path("$SSHPROXY_DEFINITELY_UNSET_VAR/foo").is_err());
  }
}
