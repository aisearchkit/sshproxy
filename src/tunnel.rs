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

impl fmt::Display for Direction {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::ClientToUpstream => "client->upstream",
      Self::UpstreamToClient => "upstream->client",
    })
  }
}

/// The operation that failed in one directional copy task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoOperation {
  Read,
  Write,
  Flush,
  Shutdown,
}

impl fmt::Display for IoOperation {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Read => "read",
      Self::Write => "write",
      Self::Flush => "flush",
      Self::Shutdown => "shutdown",
    })
  }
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
  /// Direction of the copy task that encountered the I/O error. `None` is used
  /// for failures that happen before either copy task starts.
  pub direction: Option<Direction>,
  /// Read/write/flush/shutdown operation that encountered the I/O error.
  pub operation: Option<IoOperation>,
}

#[derive(Debug)]
struct DirectionalIoError {
  source: io::Error,
  direction: Direction,
  operation: IoOperation,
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
  direction: Direction,
  buffer_size: usize,
  byte_count: &AtomicU64,
) -> Result<u64, DirectionalIoError>
where
  R: AsyncRead + Unpin,
  W: AsyncWrite + Unpin,
{
  let mut buffer = vec![0; buffer_size];
  let mut copied = 0_u64;
  loop {
    let n = reader.read(&mut buffer).await.map_err(|source| DirectionalIoError {
      source,
      direction,
      operation: IoOperation::Read,
    })?;
    if n == 0 {
      break;
    }
    let mut offset = 0;
    while offset < n {
      let written = writer
        .write(&buffer[offset..n])
        .await
        .map_err(|source| DirectionalIoError {
          source,
          direction,
          operation: IoOperation::Write,
        })?;
      if written == 0 {
        return Err(DirectionalIoError {
          source: io::Error::new(io::ErrorKind::WriteZero, "tunnel writer returned zero bytes"),
          direction,
          operation: IoOperation::Write,
        });
      }
      offset += written;
      copied = copied.saturating_add(written as u64);
      byte_count.fetch_add(written as u64, Ordering::Relaxed);
    }
  }
  let direction_code = match direction {
    Direction::ClientToUpstream => 1,
    Direction::UpstreamToClient => 2,
  };
  let _ = first_eof.compare_exchange(0, direction_code, Ordering::Relaxed, Ordering::Relaxed);
  writer.flush().await.map_err(|source| DirectionalIoError {
    source,
    direction,
    operation: IoOperation::Flush,
  })?;
  writer.shutdown().await.map_err(|source| DirectionalIoError {
    source,
    direction,
    operation: IoOperation::Shutdown,
  })?;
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
  let make_error = |source: io::Error, direction, operation| CopyError {
    source,
    client_to_upstream: client_to_upstream.load(Ordering::Relaxed),
    upstream_to_client: upstream_to_client.load(Ordering::Relaxed),
    first_eof: match first_eof.load(Ordering::Relaxed) {
      1 => Some(Direction::ClientToUpstream),
      2 => Some(Direction::UpstreamToClient),
      _ => None,
    },
    direction,
    operation,
  };
  if buffer_size == 0 {
    return Err(make_error(
      io::Error::new(
        io::ErrorKind::InvalidInput,
        "tunnel buffer size must be greater than zero",
      ),
      None,
      None,
    ));
  }
  let (mut client_reader, mut client_writer) = tokio::io::split(client);
  let (mut upstream_reader, mut upstream_writer) = tokio::io::split(upstream);
  let result = tokio::try_join!(
    copy_and_shutdown(
      &mut client_reader,
      &mut upstream_writer,
      &first_eof,
      Direction::ClientToUpstream,
      buffer_size,
      &client_to_upstream
    ),
    copy_and_shutdown(
      &mut upstream_reader,
      &mut client_writer,
      &first_eof,
      Direction::UpstreamToClient,
      buffer_size,
      &upstream_to_client
    ),
  );
  let (client_to_upstream, upstream_to_client) =
    result.map_err(|failure| make_error(failure.source, Some(failure.direction), Some(failure.operation)))?;
  let first_eof = match first_eof.load(Ordering::Relaxed) {
    1 => Direction::ClientToUpstream,
    2 => Direction::UpstreamToClient,
    _ => {
      return Err(make_error(
        io::Error::other("bidirectional copy completed without observing EOF"),
        None,
        None,
      ));
    }
  };
  Ok(Stats {
    client_to_upstream,
    upstream_to_client,
    first_eof,
  })
}

#[cfg(test)]
#[path = "tests/tunnel.rs"]
mod tests;
