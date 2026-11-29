//! Bounded, directional bidirectional stream copying with TCP half-close semantics.
//!
//! `tokio::io::copy_bidirectional` is correct for byte forwarding, but it only exposes
//! byte counts after both directions finish. We need the first EOF direction as well:
//! it distinguishes a client that finished sending from an upstream that closed its
//! response side early (a common reason TLS clients report `UNEXPECTED_EOF`).

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
  ClientToUpstream,
  UpstreamToClient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
  pub client_to_upstream: u64,
  pub upstream_to_client: u64,
  pub first_eof: Direction,
}

#[derive(Debug)]
pub struct CopyError {
  pub source: io::Error,
  pub client_to_upstream: u64,
  pub upstream_to_client: u64,
  pub first_eof: Option<Direction>,
}

impl fmt::Display for CopyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}", self.source)
  }
}

impl std::error::Error for CopyError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    Some(&self.source)
  }
}

async fn copy_and_shutdown<R, W>(
  reader: &mut R,
  writer: &mut W,
  first_eof: &AtomicU8,
  direction: u8,
  buffer_size: usize,
  byte_count: &AtomicU64,
) -> io::Result<u64>
where
  R: AsyncRead + Unpin,
  W: AsyncWrite + Unpin,
{
  let mut buffer = vec![0; buffer_size];
  let mut copied = 0_u64;
  loop {
    let n = reader.read(&mut buffer).await?;
    if n == 0 {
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
  let _ = first_eof.compare_exchange(0, direction, Ordering::Relaxed, Ordering::Relaxed);
  writer.flush().await?;
  writer.shutdown().await?;
  Ok(copied)
}

pub async fn copy_bidirectional<C, U>(client: &mut C, upstream: &mut U, buffer_size: usize) -> Result<Stats, CopyError>
where
  C: AsyncRead + AsyncWrite + Unpin,
  U: AsyncRead + AsyncWrite + Unpin,
{
  let client_to_upstream = AtomicU64::new(0);
  let upstream_to_client = AtomicU64::new(0);
  let first_eof = AtomicU8::new(0);
  let make_error = |source: io::Error| CopyError {
    source,
    client_to_upstream: client_to_upstream.load(Ordering::Relaxed),
    upstream_to_client: upstream_to_client.load(Ordering::Relaxed),
    first_eof: match first_eof.load(Ordering::Relaxed) {
      1 => Some(Direction::ClientToUpstream),
      2 => Some(Direction::UpstreamToClient),
      _ => None,
    },
  };
  if buffer_size == 0 {
    return Err(make_error(io::Error::new(
      io::ErrorKind::InvalidInput,
      "tunnel buffer size must be greater than zero",
    )));
  }
  let (mut client_reader, mut client_writer) = tokio::io::split(client);
  let (mut upstream_reader, mut upstream_writer) = tokio::io::split(upstream);
  let result = tokio::try_join!(
    copy_and_shutdown(
      &mut client_reader,
      &mut upstream_writer,
      &first_eof,
      1,
      buffer_size,
      &client_to_upstream
    ),
    copy_and_shutdown(
      &mut upstream_reader,
      &mut client_writer,
      &first_eof,
      2,
      buffer_size,
      &upstream_to_client
    ),
  );
  let (client_to_upstream, upstream_to_client) = result.map_err(make_error)?;
  let first_eof = match first_eof.load(Ordering::Relaxed) {
    1 => Direction::ClientToUpstream,
    2 => Direction::UpstreamToClient,
    _ => {
      return Err(make_error(io::Error::other(
        "bidirectional copy completed without observing EOF",
      )));
    }
  };
  Ok(Stats {
    client_to_upstream,
    upstream_to_client,
    first_eof,
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::time::Duration;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};

  #[tokio::test]
  async fn preserves_half_close_and_counts_both_directions() {
    let (mut client, mut proxy_client) = tokio::io::duplex(128);
    let (mut upstream, mut proxy_upstream) = tokio::io::duplex(128);

    let proxy =
      tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 32 * 1024).await });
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

  #[tokio::test]
  async fn rejects_a_zero_sized_copy_buffer() {
    let (client, mut proxy_client) = tokio::io::duplex(8);
    let (upstream, mut proxy_upstream) = tokio::io::duplex(8);
    let error = copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 0)
      .await
      .unwrap_err();
    assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
    drop(client);
    drop(upstream);
  }

  #[tokio::test]
  async fn identifies_upstream_eof_before_client_finishes_sending() {
    let (mut client, mut proxy_client) = tokio::io::duplex(128);
    let (mut upstream, mut proxy_upstream) = tokio::io::duplex(128);

    let proxy =
      tokio::spawn(async move { copy_bidirectional(&mut proxy_client, &mut proxy_upstream, 32 * 1024).await });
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
}
