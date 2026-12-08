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
  let error = copy_and_shutdown(
    &mut reader,
    &mut writer,
    &first_eof,
    Direction::UpstreamToClient,
    16,
    &byte_count,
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
    let error = copy_and_shutdown(
      &mut reader,
      &mut writer,
      &first_eof,
      Direction::ClientToUpstream,
      16,
      &byte_count,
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
}
