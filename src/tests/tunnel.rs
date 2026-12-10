use super::*;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn preserves_half_close_and_counts_both_directions() {
  let (mut client, mut proxy_client) = tokio::io::duplex(128);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(128);

  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 32 * 1024).await });
  let client_task = tokio::spawn(async move {
    client.write_all(b"request-body").await.unwrap();
    client.shutdown().await.unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    response
  });
  let upstream_task = tokio::spawn(async move {
    let mut request = Vec::new();
    upstream.read_to_end(&mut request).await.unwrap();
    upstream.write_all(b"response-body").await.unwrap();
    upstream.shutdown().await.unwrap();
    request
  });

  let stats = proxy.await.unwrap().unwrap();
  assert_eq!(stats.client_to_upstream, 12);
  assert_eq!(stats.upstream_to_client, 13);
  assert_eq!(stats.first_eof, Direction::ClientToUpstream);
  assert_eq!(client_task.await.unwrap(), b"response-body");
  assert_eq!(upstream_task.await.unwrap(), b"request-body");
}

#[tokio::test]
async fn preserves_partial_byte_counts_when_upstream_write_fails() {
  let (mut client, mut proxy_client) = tokio::io::duplex(32);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(4);
  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 4).await });
  let upstream_reader = tokio::spawn(async move {
    let mut first = [0_u8; 4];
    upstream.read_exact(&mut first).await.unwrap();
    drop(upstream);
  });
  let _ = client.write_all(b"abcdefghijkl").await;
  let _ = client.shutdown().await;
  let error = proxy.await.unwrap().unwrap_err();
  assert!(matches!(
    error.source.kind(),
    io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
  ));
  assert!(error.client_to_upstream > 0);
  assert_eq!(error.direction, Some(Direction::ClientToUpstream));
  assert_eq!(error.operation, Some(IoOperation::Write));
  upstream_reader.await.unwrap();
}

#[tokio::test]
async fn preserves_large_full_duplex_payloads_under_backpressure() {
  // Small duplex capacities force both directions through repeated partial
  // reads/writes. Exercise tiny, odd, page-sized and production-sized copy buffers.
  for buffer_size in [1, 7, 4096, 32 * 1024] {
    let client_payload: Vec<u8> = (0..256 * 1024).map(|n| ((n * 31 + 17) % 251) as u8).collect();
    let upstream_payload: Vec<u8> = (0..192 * 1024).map(|n| ((n * 47 + 29) % 253) as u8).collect();
    let expected_client = client_payload.clone();
    let expected_upstream = upstream_payload.clone();
    let (client, mut proxy_client) = tokio::io::duplex(1024);
    let (upstream, mut proxy_upstream) = tokio::io::duplex(1024);

    let proxy =
      tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, buffer_size).await });
    let client_task = tokio::spawn(async move {
      let (mut reader, mut writer) = tokio::io::split(client);
      let write = async move {
        writer.write_all(&client_payload).await.unwrap();
        writer.shutdown().await.unwrap();
      };
      let read = async move {
        let mut received = Vec::new();
        reader.read_to_end(&mut received).await.unwrap();
        received
      };
      let (_, received) = tokio::join!(write, read);
      received
    });
    let upstream_task = tokio::spawn(async move {
      let (mut reader, mut writer) = tokio::io::split(upstream);
      let write = async move {
        writer.write_all(&upstream_payload).await.unwrap();
        writer.shutdown().await.unwrap();
      };
      let read = async move {
        let mut received = Vec::new();
        reader.read_to_end(&mut received).await.unwrap();
        received
      };
      let (_, received) = tokio::join!(write, read);
      received
    });

    let stats = tokio::time::timeout(Duration::from_secs(10), proxy)
      .await
      .expect("full-duplex copy must not deadlock under backpressure")
      .unwrap()
      .unwrap();
    assert_eq!(stats.client_to_upstream, expected_client.len() as u64);
    assert_eq!(stats.upstream_to_client, expected_upstream.len() as u64);
    assert_eq!(client_task.await.unwrap(), expected_upstream);
    assert_eq!(upstream_task.await.unwrap(), expected_client);
  }
}

struct FailingReader;

impl tokio::io::AsyncRead for FailingReader {
  fn poll_read(self: Pin<&mut Self>, _: &mut Context<'_>, _: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
    Poll::Ready(Err(io::Error::new(
      io::ErrorKind::ConnectionReset,
      "injected read reset",
    )))
  }
}

#[tokio::test]
async fn identifies_direction_and_operation_for_read_errors() {
  let mut reader = FailingReader;
  let mut writer = tokio::io::sink();
  let first_eof = AtomicU8::new(0);
  let byte_count = AtomicU64::new(0);
  let timeline = TimelineRecorder::new();
  let error = copy_and_shutdown(
    &mut reader,
    &mut writer,
    &first_eof,
    Direction::UpstreamToClient,
    16,
    &byte_count,
    &timeline,
  )
  .await
  .unwrap_err();

  assert_eq!(error.source.kind(), io::ErrorKind::ConnectionReset);
  assert_eq!(error.direction, Direction::UpstreamToClient);
  assert_eq!(error.operation, IoOperation::Read);
}

struct FailingWriter {
  fail_on: IoOperation,
}

impl tokio::io::AsyncWrite for FailingWriter {
  fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, buffer: &[u8]) -> Poll<io::Result<usize>> {
    if self.fail_on == IoOperation::Write {
      Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "injected write failure")))
    } else {
      Poll::Ready(Ok(buffer.len()))
    }
  }

  fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
    if self.fail_on == IoOperation::Flush {
      Poll::Ready(Err(io::Error::other("injected flush failure")))
    } else {
      Poll::Ready(Ok(()))
    }
  }

  fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
    if self.fail_on == IoOperation::Shutdown {
      Poll::Ready(Err(io::Error::other("injected shutdown failure")))
    } else {
      Poll::Ready(Ok(()))
    }
  }
}

#[tokio::test]
async fn identifies_flush_and_shutdown_errors() {
  for operation in [IoOperation::Flush, IoOperation::Shutdown] {
    let mut reader = tokio::io::empty();
    let mut writer = FailingWriter { fail_on: operation };
    let first_eof = AtomicU8::new(0);
    let byte_count = AtomicU64::new(0);
    let timeline = TimelineRecorder::new();
    let error = copy_and_shutdown(
      &mut reader,
      &mut writer,
      &first_eof,
      Direction::ClientToUpstream,
      16,
      &byte_count,
      &timeline,
    )
    .await
    .unwrap_err();

    assert_eq!(error.direction, Direction::ClientToUpstream);
    assert_eq!(error.operation, operation);
  }
}

#[tokio::test]
async fn rejects_a_zero_sized_copy_buffer() {
  let (client, mut proxy_client) = tokio::io::duplex(8);
  let (upstream, mut proxy_upstream) = tokio::io::duplex(8);
  let error = copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 0)
    .await
    .unwrap_err();
  assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
  assert_eq!(error.direction, None);
  assert_eq!(error.operation, None);
  drop(client);
  drop(upstream);
}

#[tokio::test]
async fn identifies_upstream_eof_before_client_finishes_sending() {
  let (mut client, mut proxy_client) = tokio::io::duplex(128);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(128);

  let proxy = tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 32 * 1024).await });
  let client_task = tokio::spawn(async move {
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    client.shutdown().await.unwrap();
    response
  });
  let upstream_task = tokio::spawn(async move {
    upstream.write_all(b"partial-tls").await.unwrap();
    upstream.shutdown().await.unwrap();
  });

  let stats = proxy.await.unwrap().unwrap();
  assert_eq!(stats.first_eof, Direction::UpstreamToClient);
  assert_eq!(stats.upstream_to_client, 11);
  assert_eq!(client_task.await.unwrap(), b"partial-tls");
  upstream_task.await.unwrap();
}
#[tokio::test]
async fn upstream_eof_does_not_stop_later_client_uploads() {
  let (client, mut proxy_client) = tokio::io::duplex(1024);
  let (mut upstream, mut proxy_upstream) = tokio::io::duplex(1024);
  let proxy = tokio::spawn(async move { super::copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 257).await });

  let client_task = tokio::spawn(async move {
    let (mut reader, mut writer) = tokio::io::split(client);
    let mut response = Vec::new();
    reader.read_to_end(&mut response).await.unwrap();
    let payload: Vec<u8> = (0..256 * 1024).map(|n| ((n * 19 + 7) % 251) as u8).collect();
    writer.write_all(&payload).await.unwrap();
    writer.shutdown().await.unwrap();
    (response, payload)
  });

  upstream.write_all(b"response-before-eof").await.unwrap();
  upstream.shutdown().await.unwrap();
  let mut request = Vec::new();
  upstream.read_to_end(&mut request).await.unwrap();

  let (response, payload) = tokio::time::timeout(Duration::from_secs(10), client_task)
    .await
    .expect("client must be able to upload after observing upstream EOF")
    .unwrap();
  let stats = tokio::time::timeout(Duration::from_secs(10), proxy)
    .await
    .expect("both directional copies must finish")
    .unwrap()
    .unwrap();

  assert_eq!(response, b"response-before-eof");
  assert_eq!(request, payload);
  assert_eq!(stats.client_to_upstream, payload.len() as u64);
  assert_eq!(stats.upstream_to_client, response.len() as u64);
  assert_eq!(stats.first_eof, super::Direction::UpstreamToClient);
}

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

async fn copy_and_shutdown_without_timeline<R, W>(
  reader: &mut R,
  writer: &mut W,
  first_eof: &AtomicU8,
  direction: Direction,
  buffer_size: usize,
  byte_count: &AtomicU64,
) -> io::Result<u64>
where
  R: tokio::io::AsyncRead + Unpin,
  W: tokio::io::AsyncWrite + Unpin,
{
  let mut buffer = vec![0; buffer_size];
  let mut copied = 0_u64;
  loop {
    let n = reader.read(&mut buffer).await?;
    if n == 0 {
      let direction_code = match direction {
        Direction::ClientToUpstream => 1,
        Direction::UpstreamToClient => 2,
      };
      let _ = first_eof.compare_exchange(0, direction_code, Ordering::Relaxed, Ordering::Relaxed);
      break;
    }
    let mut offset = 0;
    while offset < n {
      let written = writer.write(&buffer[offset..n]).await?;
      if written == 0 {
        return Err(io::Error::new(
          io::ErrorKind::WriteZero,
          "tunnel writer returned zero bytes",
        ));
      }
      offset += written;
      copied = copied.saturating_add(written as u64);
      byte_count.fetch_add(written as u64, Ordering::Relaxed);
    }
  }
  writer.flush().await?;
  writer.shutdown().await?;
  Ok(copied)
}

async fn copy_bidirectional_without_timeline<C, U>(
  client: &mut C,
  upstream: &mut U,
  buffer_size: usize,
) -> io::Result<()>
where
  C: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
  U: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
  let client_to_upstream = AtomicU64::new(0);
  let upstream_to_client = AtomicU64::new(0);
  let first_eof = AtomicU8::new(0);
  let (mut client_reader, mut client_writer) = tokio::io::split(client);
  let (mut upstream_reader, mut upstream_writer) = tokio::io::split(upstream);
  tokio::try_join!(
    copy_and_shutdown_without_timeline(
      &mut client_reader,
      &mut upstream_writer,
      &first_eof,
      Direction::ClientToUpstream,
      buffer_size,
      &client_to_upstream,
    ),
    copy_and_shutdown_without_timeline(
      &mut upstream_reader,
      &mut client_writer,
      &first_eof,
      Direction::UpstreamToClient,
      buffer_size,
      &upstream_to_client,
    ),
  )?;
  Ok(())
}

async fn benchmark_endpoint(mut stream: tokio::net::TcpStream, payload: std::sync::Arc<Vec<u8>>) -> usize {
  let (mut reader, mut writer) = stream.split();
  let send = async {
    writer.write_all(&payload).await.unwrap();
    writer.shutdown().await.unwrap();
  };
  let receive = async {
    let mut received = Vec::with_capacity(payload.len());
    reader.read_to_end(&mut received).await.unwrap();
    assert_eq!(received.len(), payload.len());
    received.len()
  };
  let (_, received) = tokio::join!(send, receive);
  received
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "standalone release-mode throughput benchmark; run in separate processes"]
async fn standalone_tunnel_timeline_overhead_benchmark() {
  use std::sync::Arc;
  use std::time::Instant;
  use tokio::net::TcpListener;

  const CONCURRENCY: usize = 32;
  const PAYLOAD_BYTES: usize = 1024 * 1024;
  const ROUNDS: usize = 15;
  const WARMUP_ROUNDS: usize = 2;
  let payload = Arc::new(vec![0x5a; PAYLOAD_BYTES]);
  let mode = std::env::var("SSHPROXY_BENCH_MODE").unwrap_or_else(|_| "timeline_on".to_string());
  assert!(
    mode == "timeline_on" || mode == "timeline_off",
    "SSHPROXY_BENCH_MODE must be timeline_on or timeline_off"
  );
  let mut throughputs = Vec::new();
  let mut latencies = Vec::new();

  for round in 0..(ROUNDS + WARMUP_ROUNDS) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut tunnels = Vec::with_capacity(CONCURRENCY);
    for _ in 0..CONCURRENCY {
      let client = tokio::net::TcpStream::connect(address);
      let upstream = tokio::net::TcpStream::connect(address);
      let (client, upstream) = tokio::join!(client, upstream);
      let (client, upstream) = (client.unwrap(), upstream.unwrap());
      let (proxy_client, _) = listener.accept().await.unwrap();
      let (proxy_upstream, _) = listener.accept().await.unwrap();
      for stream in [&client, &upstream, &proxy_client, &proxy_upstream] {
        stream.set_nodelay(true).unwrap();
      }
      tunnels.push((client, upstream, proxy_client, proxy_upstream));
    }
    drop(listener);

    let started = Instant::now();
    let mut proxy_tasks = Vec::with_capacity(CONCURRENCY);
    let mut endpoint_tasks = Vec::with_capacity(CONCURRENCY * 2);
    for (client, upstream, mut proxy_client, mut proxy_upstream) in tunnels {
      let payload = Arc::clone(&payload);
      let tunnel_started = Instant::now();
      let mode = mode.clone();
      proxy_tasks.push(tokio::spawn(async move {
        if mode == "timeline_on" {
          copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 16 * 1024)
            .await
            .unwrap();
        } else {
          copy_bidirectional_without_timeline(&mut proxy_client, &mut proxy_upstream, 16 * 1024)
            .await
            .unwrap();
        }
        tunnel_started.elapsed()
      }));
      let client_payload = Arc::clone(&payload);
      endpoint_tasks.push(tokio::spawn(benchmark_endpoint(client, client_payload)));
      endpoint_tasks.push(tokio::spawn(benchmark_endpoint(upstream, payload)));
    }
    for task in endpoint_tasks {
      task.await.unwrap();
    }
    let mut round_latencies = Vec::with_capacity(CONCURRENCY);
    for task in proxy_tasks {
      round_latencies.push(task.await.unwrap());
    }
    let elapsed = started.elapsed();
    if round >= WARMUP_ROUNDS {
      latencies.extend(round_latencies);
      let mib = (CONCURRENCY * PAYLOAD_BYTES * 2) as f64 / (1024.0 * 1024.0);
      let throughput = mib / elapsed.as_secs_f64();
      throughputs.push(throughput);
      println!(
        "BENCH mode={mode} round={} throughput_mib_s={throughput:.2} elapsed_ms={:.2}",
        round - WARMUP_ROUNDS + 1,
        elapsed.as_secs_f64() * 1000.0
      );
    }
  }

  throughputs.sort_by(f64::total_cmp);
  latencies.sort();
  let percentile =
    |values: &[Duration], p: f64| values[((values.len() - 1) as f64 * p).ceil() as usize].as_secs_f64() * 1000.0;
  let median_throughput = throughputs[throughputs.len() / 2];
  println!(
    "BENCH_SUMMARY mode={mode} concurrency={CONCURRENCY} payload_bytes={PAYLOAD_BYTES} rounds={ROUNDS} throughput_median_mib_s={median_throughput:.2} tunnel_p50_ms={:.2} tunnel_p95_ms={:.2}",
    percentile(&latencies, 0.50),
    percentile(&latencies, 0.95),
  );
}
