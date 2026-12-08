use super::*;
use crate::inet_addr::InetAddr;
use crate::metrics::Metrics;
use crate::ssh_connector::health::next_probe_state;
use crate::ssh_connector::{Config, Connector};
use russh::keys::ssh_key::PrivateKey;
use russh::{Channel, server};
use std::sync::Arc;
use tokio::io;
use tokio::net::{TcpListener, TcpStream};

#[test]
fn transient_probe_failures_are_unknown_until_the_threshold_is_reached() {
  let (failures, status) = next_probe_state(true, 0, 3);
  assert_eq!(failures, 0);
  assert_eq!(status, crate::metrics::SSH_NETWORK_PROBE_REACHABLE);

  let (failures, status) = next_probe_state(false, failures, 3);
  assert_eq!(failures, 1);
  assert_eq!(status, crate::metrics::SSH_NETWORK_PROBE_UNKNOWN);

  let (failures, status) = next_probe_state(false, failures, 3);
  assert_eq!(failures, 2);
  assert_eq!(status, crate::metrics::SSH_NETWORK_PROBE_UNKNOWN);

  let (failures, status) = next_probe_state(false, failures, 3);
  assert_eq!(failures, 3);
  assert_eq!(status, crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE);
}

#[test]
fn a_successful_probe_recovers_immediately_and_resets_the_failure_streak() {
  let (failures, status) = next_probe_state(true, 5, 3);
  assert_eq!(failures, 0);
  assert_eq!(status, crate::metrics::SSH_NETWORK_PROBE_REACHABLE);
}

#[test]
fn connect_failed_is_enriched_with_the_independent_probe_state() {
  let reason = enrich_destination_rejection(
    &russh::ChannelOpenFailure::ConnectFailed,
    "destination unreachable or refusing connections (connect failed)".to_owned(),
    crate::metrics::SSH_NETWORK_PROBE_REACHABLE,
  );
  assert!(reason.contains("private-network probe is healthy"));
  assert!(reason.contains("destination-specific failure"));

  let reason = enrich_destination_rejection(
    &russh::ChannelOpenFailure::ConnectFailed,
    "destination unreachable or refusing connections (connect failed)".to_owned(),
    crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE,
  );
  assert!(reason.contains("private-network probe is also unavailable"));
  assert!(reason.contains("may be down"));
}

#[test]
fn administrative_rejections_are_not_misclassified_as_destination_connect_failures() {
  let original = "forwarding prohibited by the SSH server".to_owned();
  assert_eq!(
    enrich_destination_rejection(
      &russh::ChannelOpenFailure::AdministrativelyProhibited,
      original.clone(),
      crate::metrics::SSH_NETWORK_PROBE_REACHABLE,
    ),
    original
  );
}

#[derive(Clone, Copy)]
enum ServerBehavior {
  Forward,
  ProhibitForwarding,
}

struct ProbeServerHandler {
  behavior: ServerBehavior,
}

impl server::Handler for ProbeServerHandler {
  type Error = russh::Error;

  async fn auth_publickey(
    &mut self,
    _user: &str,
    _key: server::VerifiedPublicKey<'_>,
  ) -> Result<server::Auth, Self::Error> {
    Ok(server::Auth::Accept)
  }

  async fn channel_open_direct_tcpip(
    &mut self,
    channel: Channel<server::Msg>,
    host: &str,
    port: u32,
    _originator_address: &str,
    _originator_port: u32,
    reply: server::ChannelOpenHandle,
    _session: &mut server::Session,
  ) -> Result<(), Self::Error> {
    if matches!(self.behavior, ServerBehavior::ProhibitForwarding) {
      reply
        .reject(russh::ChannelOpenFailure::AdministrativelyProhibited)
        .await;
      return Ok(());
    }
    match TcpStream::connect(format!("{host}:{port}")).await {
      Ok(mut target) => {
        reply.accept().await;
        tokio::spawn(async move {
          let mut stream = channel.into_stream();
          let _ = io::copy_bidirectional(&mut stream, &mut target).await;
        });
      }
      Err(_) => reply.reject(russh::ChannelOpenFailure::ConnectFailed).await,
    }
    Ok(())
  }
}

async fn start_connector(
  target: InetAddr,
  behavior: ServerBehavior,
) -> (Connector, Arc<Metrics>, tokio::task::JoinHandle<()>) {
  let server_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
  let client_key = PrivateKey::random(&mut rand::rng(), russh::keys::ssh_key::Algorithm::Ed25519).unwrap();
  let server_public_key = server_key.public_key().clone();
  let mut server_config = server::Config {
    inactivity_timeout: None,
    auth_rejection_time: Duration::ZERO,
    ..server::Config::default()
  };
  server_config.keys.push(server_key);
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let ssh_addr = listener.local_addr().unwrap();
  let server_task = tokio::spawn(async move {
    let (socket, _) = listener.accept().await.unwrap();
    server::run_stream(Arc::new(server_config), socket, ProbeServerHandler { behavior })
      .await
      .unwrap()
      .await
      .unwrap();
  });
  let metrics = Metrics::new();
  let connector = Connector::new(Config {
    user: "health-test".to_owned(),
    client_key,
    server_addr: ssh_addr.to_string().parse().unwrap(),
    server_key: server_public_key,
    jump: None,
    backoff_min_delay: Duration::from_secs(1),
    backoff_max_delay: Duration::from_secs(1),
    backoff_factor: 2.0,
    keepalive_interval: Duration::from_secs(1),
    keepalive_threshold: 3,
    log_repeat_interval: Duration::from_secs(60),
    preferred: russh::Preferred::DEFAULT,
    window_size: 2 * 1024 * 1024,
    max_packet_size: 32 * 1024,
    health: Some(crate::config::ResolvedSshHealthConfig {
      probe: target,
      interval: Duration::from_secs(2),
      timeout: Duration::from_secs(1),
      failure_threshold: 2,
    }),
    metrics: metrics.clone(),
  })
  .await;
  (connector, metrics, server_task)
}

async fn wait_for_status(metrics: &Metrics, expected: u8) {
  tokio::time::timeout(Duration::from_secs(8), async {
    loop {
      if metrics.ssh_network_probe_status() == expected {
        return;
      }
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .unwrap_or_else(|_| {
    panic!(
      "probe status did not become {expected}; got {}",
      metrics.ssh_network_probe_status()
    )
  });
}

#[tokio::test]
async fn real_ssh_probe_reaches_private_tcp_target_without_polluting_proxy_metrics() {
  let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let target_addr = target_listener.local_addr().unwrap();
  let target_task = tokio::spawn(async move {
    loop {
      let (stream, _) = target_listener.accept().await.unwrap();
      drop(stream);
    }
  });
  let (connector, metrics, server_task) =
    start_connector(target_addr.to_string().parse().unwrap(), ServerBehavior::Forward).await;

  wait_for_status(&metrics, crate::metrics::SSH_NETWORK_PROBE_REACHABLE).await;
  let rendered = metrics.render();
  assert!(rendered.contains("sshproxy_ssh_session_up 1"));
  assert!(rendered.contains("sshproxy_ssh_network_probe_success_total 1"));
  assert!(rendered.contains("sshproxy_ssh_channel_open_started_total 0"));

  connector.shutdown().await;
  server_task.abort();
  target_task.abort();
}

#[tokio::test]
async fn real_ssh_probe_reports_private_path_failure_while_session_stays_up() {
  let unused_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let target_addr = unused_listener.local_addr().unwrap();
  drop(unused_listener);
  let (connector, metrics, server_task) =
    start_connector(target_addr.to_string().parse().unwrap(), ServerBehavior::Forward).await;

  wait_for_status(&metrics, crate::metrics::SSH_NETWORK_PROBE_UNAVAILABLE).await;
  let rendered = metrics.render();
  assert!(rendered.contains("sshproxy_ssh_session_up 1"));
  assert!(rendered.contains("sshproxy_ssh_network_probe_failure_total 2"));
  assert!(rendered.contains("sshproxy_ssh_channel_open_started_total 0"));

  connector.shutdown().await;
  server_task.abort();
}

#[tokio::test]
async fn real_ssh_probe_distinguishes_server_forwarding_policy_from_network_failure() {
  let unused_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let target_addr = unused_listener.local_addr().unwrap();
  drop(unused_listener);
  let (connector, metrics, server_task) = start_connector(
    target_addr.to_string().parse().unwrap(),
    ServerBehavior::ProhibitForwarding,
  )
  .await;

  wait_for_status(&metrics, crate::metrics::SSH_NETWORK_PROBE_REJECTED).await;
  let rendered = metrics.render();
  assert!(rendered.contains("sshproxy_ssh_session_up 1"));
  assert!(rendered.contains("sshproxy_ssh_network_probe_failure_total 1"));

  connector.shutdown().await;
  server_task.abort();
}
