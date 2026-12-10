use super::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Create a real loopback TCP connection pair. Unlike `DuplexStream`, this
/// exercises the operating system's FIN and socket half-close semantics.
async fn tcp_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
  let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
    .await
    .unwrap();
  let address = listener.local_addr().unwrap();
  let connect = tokio::net::TcpStream::connect(address);
  let accept = listener.accept();
  let (client, accepted) = tokio::join!(connect, accept);
  (client.unwrap(), accepted.unwrap().0)
}

#[tokio::test]
async fn real_tcp_upstream_fin_preserves_client_upload_half() {
  let (mut client, mut proxy_client) = tcp_pair().await;
  let (mut upstream, mut proxy_upstream) = tcp_pair().await;
  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  let client_task = tokio::spawn(async move {
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    assert_eq!(response, b"early-upstream-response");

    // Receiving FIN from the proxy must not prevent sending on the other
    // half of the same TCP connection.
    let payload: Vec<u8> = (0..512 * 1024).map(|n| ((n * 23 + 11) % 251) as u8).collect();
    client.write_all(&payload).await.unwrap();
    client.shutdown().await.unwrap();
    (payload, client)
  });

  upstream.write_all(b"early-upstream-response").await.unwrap();
  upstream.shutdown().await.unwrap();
  let mut request = Vec::new();
  tokio::time::timeout(Duration::from_secs(10), upstream.read_to_end(&mut request))
    .await
    .expect("upstream must receive client data after sending FIN")
    .unwrap();

  let (payload, _client) = tokio::time::timeout(Duration::from_secs(10), client_task)
    .await
    .expect("client upload after upstream FIN must complete")
    .unwrap();
  let stats = tokio::time::timeout(Duration::from_secs(10), proxy)
    .await
    .expect("both TCP copy directions must finish")
    .unwrap()
    .unwrap();

  assert_eq!(request, payload);
  assert_eq!(stats.client_to_upstream, payload.len() as u64);
  assert_eq!(stats.upstream_to_client, b"early-upstream-response".len() as u64);
  assert_eq!(stats.first_eof, Direction::UpstreamToClient);
}

#[tokio::test]
async fn real_tcp_client_fin_propagates_without_truncating_upstream_response() {
  let (mut client, mut proxy_client) = tcp_pair().await;
  let (mut upstream, mut proxy_upstream) = tcp_pair().await;
  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 1021).await });

  let client_task = tokio::spawn(async move {
    client.write_all(b"complete-client-request").await.unwrap();
    client.shutdown().await.unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    response
  });

  let mut request = Vec::new();
  upstream.read_to_end(&mut request).await.unwrap();
  assert_eq!(request, b"complete-client-request");
  upstream.write_all(b"complete-upstream-response").await.unwrap();
  upstream.shutdown().await.unwrap();

  let response = tokio::time::timeout(Duration::from_secs(10), client_task)
    .await
    .expect("client must receive the complete response after its write half closes")
    .unwrap();
  let stats = tokio::time::timeout(Duration::from_secs(10), proxy)
    .await
    .expect("both TCP copy directions must finish")
    .unwrap()
    .unwrap();

  assert_eq!(response, b"complete-upstream-response");
  assert_eq!(stats.client_to_upstream, b"complete-client-request".len() as u64);
  assert_eq!(stats.upstream_to_client, b"complete-upstream-response".len() as u64);
  assert_eq!(stats.first_eof, Direction::ClientToUpstream);
}

#[tokio::test]
async fn real_tcp_client_rst_after_upstream_fin_is_classified_as_read_reset() {
  let (client, mut proxy_client) = tcp_pair().await;
  let (mut upstream, mut proxy_upstream) = tcp_pair().await;
  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  upstream.write_all(b"server-closed-response").await.unwrap();
  upstream.shutdown().await.unwrap();

  // The client first observes the upstream FIN, then aborts its socket. This
  // reproduces the ordering in the field logs: upstream EOF precedes local
  // client-side ECONNRESET while the opposite copy direction is still alive.
  let mut response = Vec::new();
  let mut client = client;
  tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
    .await
    .expect("client must observe upstream FIN")
    .unwrap();
  assert_eq!(response, b"server-closed-response");

  // Match the observed production pattern more closely: the client has
  // already received upstream EOF but still has request bytes to send.
  let trailing_upload: Vec<u8> = (0..7_779).map(|n| ((n * 37 + 5) % 251) as u8).collect();
  client.write_all(&trailing_upload).await.unwrap();
  let mut received_upload = vec![0; trailing_upload.len()];
  tokio::time::timeout(Duration::from_secs(5), upstream.read_exact(&mut received_upload))
    .await
    .expect("proxy must forward client bytes after upstream EOF")
    .unwrap();
  assert_eq!(received_upload, trailing_upload);

  let std_client = client.into_std().unwrap();
  let reset_client = socket2::Socket::from(std_client);
  reset_client
    .set_linger(Some(Duration::ZERO))
    .expect("SO_LINGER(0) must be available for TCP reset injection");
  drop(reset_client);

  let error = tokio::time::timeout(Duration::from_secs(5), proxy)
    .await
    .expect("proxy must observe client reset")
    .unwrap()
    .unwrap_err();
  assert_eq!(error.source.kind(), io::ErrorKind::ConnectionReset);
  assert_eq!(error.direction, Some(Direction::ClientToUpstream));
  assert_eq!(error.operation, Some(IoOperation::Read));
  assert_eq!(error.first_eof, Some(Direction::UpstreamToClient));
  assert_eq!(error.client_to_upstream, trailing_upload.len() as u64);
  assert_eq!(error.upstream_to_client, b"server-closed-response".len() as u64);

  // The read reset terminates the tunnel task; dropping its upstream writer
  // must close the upstream TCP send half as part of connection cleanup.
  let mut trailing_upstream_data = Vec::new();
  tokio::time::timeout(
    Duration::from_secs(5),
    upstream.read_to_end(&mut trailing_upstream_data),
  )
  .await
  .expect("upstream must observe proxy cleanup after client RST")
  .unwrap();
  assert!(trailing_upstream_data.is_empty());
}

#[tokio::test]
async fn real_tcp_client_fin_after_upstream_eof_completes_cleanly_and_in_order() {
  let (mut client, mut proxy_client) = tcp_pair().await;
  let (mut upstream, mut proxy_upstream) = tcp_pair().await;
  let mut proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  upstream.write_all(b"response-before-client-fin").await.unwrap();
  upstream.shutdown().await.unwrap();

  let mut response = Vec::new();
  tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
    .await
    .expect("client must observe upstream EOF propagated by proxy")
    .unwrap();
  assert_eq!(response, b"response-before-client-fin");

  // Upstream EOF only closes the proxy's client-facing write half. The tunnel
  // must remain alive until the client closes its own sending half.
  assert!(
    tokio::time::timeout(Duration::from_millis(50), &mut proxy)
      .await
      .is_err()
  );
  let mut upstream_after_client_fin = Vec::new();
  assert!(
    tokio::time::timeout(
      Duration::from_millis(50),
      upstream.read_to_end(&mut upstream_after_client_fin)
    )
    .await
    .is_err(),
    "proxy must not propagate client FIN before the client sends it"
  );

  let trailing_upload: Vec<u8> = (0..4093).map(|n| ((n * 29 + 3) % 251) as u8).collect();
  client.write_all(&trailing_upload).await.unwrap();
  client.shutdown().await.unwrap();
  tokio::time::timeout(
    Duration::from_secs(5),
    upstream.read_to_end(&mut upstream_after_client_fin),
  )
  .await
  .expect("client FIN must be propagated after all trailing bytes")
  .unwrap();
  assert_eq!(upstream_after_client_fin, trailing_upload);

  let stats = tokio::time::timeout(Duration::from_secs(5), proxy)
    .await
    .expect("proxy must finish after both TCP directions reach EOF")
    .unwrap()
    .unwrap();
  assert_eq!(stats.client_to_upstream, trailing_upload.len() as u64);
  assert_eq!(stats.upstream_to_client, b"response-before-client-fin".len() as u64);
  assert_eq!(stats.first_eof, Direction::UpstreamToClient);
  let timeline = stats.timeline;
  assert!(timeline.upstream_eof_observed_after.is_some());
  assert!(timeline.upstream_eof_forwarded_after.is_some());
  assert!(timeline.client_eof_observed_after.is_some());
  assert!(timeline.client_eof_forwarded_after.is_some());
  assert!(
    timeline.upstream_eof_observed_after <= timeline.upstream_eof_forwarded_after,
    "upstream EOF must be observed before it is propagated"
  );
  assert!(
    timeline.client_eof_observed_after <= timeline.client_eof_forwarded_after,
    "client EOF must be observed before it is propagated"
  );
}

#[tokio::test]
async fn real_tcp_client_rst_immediately_after_upstream_eof_is_classified_as_read_reset() {
  let (client, mut proxy_client) = tcp_pair().await;
  let (mut upstream, mut proxy_upstream) = tcp_pair().await;
  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  upstream.write_all(b"immediate-reset-response").await.unwrap();
  upstream.shutdown().await.unwrap();

  let mut response = Vec::new();
  let mut client = client;
  tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut response))
    .await
    .expect("client must observe upstream EOF before resetting")
    .unwrap();
  assert_eq!(response, b"immediate-reset-response");

  // Abort immediately after observing EOF, without sending any more bytes.
  let reset_client = socket2::Socket::from(client.into_std().unwrap());
  reset_client
    .set_linger(Some(Duration::ZERO))
    .expect("SO_LINGER(0) must be available for TCP reset injection");
  drop(reset_client);

  let error = tokio::time::timeout(Duration::from_secs(5), proxy)
    .await
    .expect("proxy must observe immediate client reset")
    .unwrap()
    .unwrap_err();
  assert_eq!(error.source.kind(), io::ErrorKind::ConnectionReset);
  assert_eq!(error.direction, Some(Direction::ClientToUpstream));
  assert_eq!(error.operation, Some(IoOperation::Read));
  assert_eq!(error.first_eof, Some(Direction::UpstreamToClient));
  assert_eq!(error.client_to_upstream, 0);
  assert_eq!(error.upstream_to_client, b"immediate-reset-response".len() as u64);
  assert!(error.timeline.upstream_eof_observed_after.is_some());
  assert!(error.timeline.upstream_eof_forwarded_after.is_some());
  assert!(error.timeline.io_error_observed_after.is_some());
  assert!(error.timeline.client_eof_observed_after.is_none());
  assert!(
    error.timeline.upstream_eof_forwarded_after <= error.timeline.io_error_observed_after,
    "client reset must be timestamped after upstream EOF propagation"
  );

  let mut remaining_upstream_data = Vec::new();
  tokio::time::timeout(
    Duration::from_secs(5),
    upstream.read_to_end(&mut remaining_upstream_data),
  )
  .await
  .expect("upstream must observe proxy cleanup after immediate client RST")
  .unwrap();
  assert!(remaining_upstream_data.is_empty());
}
