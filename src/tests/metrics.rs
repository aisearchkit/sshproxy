use super::*;
use tokio::net::TcpListener;

#[tokio::test]
async fn channel_close_tracker_waits_for_cleanup_and_exports_counters() {
  let metrics = Metrics::new();
  metrics.spawn_channel_close(
    async move {
      tokio::time::sleep(Duration::from_millis(20)).await;
      Ok(())
    },
    false,
  );
  assert!(metrics.wait_for_channel_closes().await);
  assert!(metrics.render().contains("sshproxy_ssh_channel_close_in_flight 0"));
  assert!(
    metrics
      .render()
      .contains("sshproxy_ssh_channel_close_completed_total 1")
  );
}

#[test]
fn poisoned_destination_callback_runs_without_holding_registration_lock() {
  let metrics = Metrics::new();
  let weak = Arc::downgrade(&metrics);
  metrics.set_poisoned_destinations_source(move || {
    // Re-registering from inside the callback would deadlock if Metrics invoked it
    // while holding the registration mutex.
    if let Some(metrics) = weak.upgrade() {
      metrics.set_poisoned_destinations_source(|| 7);
    }
    3
  });

  assert_eq!(metrics.snapshot().ssh_poisoned, 3);
  assert!(metrics.render().contains("sshproxy_ssh_poisoned_destinations 7"));
  assert_eq!(metrics.snapshot().ssh_poisoned, 7);
}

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
  async fn shutdown_closes_idle_keep_alive_metrics_connection() {
    let metrics = Metrics::new();
    let (addr, shutdown, server) = start_metrics_server(metrics).await;
    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
    client
      .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
      .await
      .unwrap();

    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
      let mut buffer = [0; 1];
      loop {
        let n = client.read(&mut buffer).await.unwrap();
        assert!(n > 0, "metrics response closed before headers completed");
        response.push(buffer[0]);
        if response.ends_with(b"ok\n") {
          break;
        }
        assert!(response.len() < 4096, "metrics response unexpectedly large");
      }
    })
    .await
    .expect("health response should complete");
    assert!(response.starts_with(b"HTTP/1.1 200"));

    shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(1), server)
      .await
      .expect("idle metrics keep-alive connection must not hold shutdown open")
      .unwrap();
    let mut remaining = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut remaining))
      .await
      .expect("metrics server should close the idle client socket")
      .unwrap();
    assert!(remaining.is_empty());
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

  #[test]
  fn ssh_network_probe_status_and_counters_are_exported() {
    let metrics = Metrics::new();
    assert_eq!(metrics.set_ssh_network_probe_status(2), 0);
    metrics.record_ssh_network_probe(true);
    metrics.record_ssh_network_probe(false);
    assert_eq!(metrics.set_ssh_network_probe_status(3), 2);
    let rendered = metrics.render();
    assert!(rendered.contains("sshproxy_ssh_network_probe_status 3"));
    assert!(rendered.contains("sshproxy_ssh_network_probe_success_total 1"));
    assert!(rendered.contains("sshproxy_ssh_network_probe_failure_total 1"));
    metrics.record_ssh_lost();
    assert_eq!(metrics.ssh_network_probe_status(), 1);
    metrics.record_ssh_established();
    assert_eq!(metrics.ssh_network_probe_status(), 2);
  }

  #[tokio::test]
  async fn channel_open_metrics_distinguish_timeout_from_late_server_response() {
    let metrics = Metrics::new();
    metrics.record_ssh_channel_open_started();
    metrics.record_ssh_channel_open_timed_out();
    metrics.record_ssh_channel_open_late_response();
    metrics.record_ssh_session_ready_timeout();
    metrics.record_ssh_tunnel_setup_timeout();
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
      response.contains("sshproxy_ssh_session_ready_timeouts_total 1"),
      "{response}"
    );
    assert!(
      response.contains("sshproxy_ssh_tunnel_setup_timeouts_total 1"),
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

#[test]
#[ignore = "standalone release-mode multi-threaded metrics hot-path benchmark"]
fn benchmark_global_byte_counter_contention() {
  const THREADS: usize = 8;
  const ITERATIONS: usize = 1_000_000;
  let metrics = Metrics::new();
  let started = std::time::Instant::now();
  std::thread::scope(|scope| {
    for _ in 0..THREADS {
      let metrics = metrics.clone();
      scope.spawn(move || {
        for _ in 0..ITERATIONS {
          metrics.record_tx(128);
          metrics.record_rx(128);
        }
      });
    }
  });
  let elapsed = started.elapsed();
  let operations = (THREADS * ITERATIONS * 2) as f64;
  eprintln!(
    "metrics byte-counter benchmark: threads={THREADS} updates={} elapsed={elapsed:?} ns/update={:.1} Mupdates/s={:.2}",
    operations as u64,
    elapsed.as_nanos() as f64 / operations,
    operations / elapsed.as_secs_f64() / 1_000_000.0,
  );
}
