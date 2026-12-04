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
