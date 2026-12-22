//! Bounded, directional bidirectional stream copying with TCP half-close semantics.
//!
//! `tokio::io::copy_bidirectional` is correct for byte forwarding, but it only exposes
//! byte counts after both directions finish. We need the first EOF direction as well:
//! it distinguishes a client that finished sending from an upstream that closed its
//! response side early (a common reason TLS clients report `UNEXPECTED_EOF`).

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timeline {
  /// Time from tunnel-copy start until the local client's orderly EOF was read.
  pub client_eof_observed_after: Option<Duration>,
  /// Time until that EOF was propagated by shutting down the SSH channel send side.
  pub client_eof_forwarded_after: Option<Duration>,
  /// Time from tunnel-copy start until SSH channel EOF was read.
  pub upstream_eof_observed_after: Option<Duration>,
  /// Time until that EOF was propagated by shutting down the local client's send side.
  pub upstream_eof_forwarded_after: Option<Duration>,
  /// Time when a directional copy first observed an I/O error (including TCP RST).
  pub io_error_observed_after: Option<Duration>,
}

#[derive(Clone, Copy)]
enum TimelineEvent {
  ClientEofObserved,
  ClientEofForwarded,
  UpstreamEofObserved,
  UpstreamEofForwarded,
  IoErrorObserved,
}

#[derive(Debug)]
struct TimelineRecorder {
  started_at: Instant,
  client_eof_observed: AtomicU64,
  client_eof_forwarded: AtomicU64,
  upstream_eof_observed: AtomicU64,
  upstream_eof_forwarded: AtomicU64,
  io_error_observed: AtomicU64,
}

impl TimelineRecorder {
  const NOT_RECORDED: u64 = u64::MAX;

  fn new() -> Self {
    Self {
      started_at: Instant::now(),
      client_eof_observed: AtomicU64::new(Self::NOT_RECORDED),
      client_eof_forwarded: AtomicU64::new(Self::NOT_RECORDED),
      upstream_eof_observed: AtomicU64::new(Self::NOT_RECORDED),
      upstream_eof_forwarded: AtomicU64::new(Self::NOT_RECORDED),
      io_error_observed: AtomicU64::new(Self::NOT_RECORDED),
    }
  }

  fn elapsed_nanos(&self) -> u64 {
    self.started_at.elapsed().as_nanos().min((u64::MAX - 1) as u128) as u64
  }

  fn record(&self, event: TimelineEvent) {
    let slot = match event {
      TimelineEvent::ClientEofObserved => &self.client_eof_observed,
      TimelineEvent::ClientEofForwarded => &self.client_eof_forwarded,
      TimelineEvent::UpstreamEofObserved => &self.upstream_eof_observed,
      TimelineEvent::UpstreamEofForwarded => &self.upstream_eof_forwarded,
      TimelineEvent::IoErrorObserved => &self.io_error_observed,
    };
    let _ = slot.compare_exchange(
      Self::NOT_RECORDED,
      self.elapsed_nanos(),
      Ordering::Relaxed,
      Ordering::Relaxed,
    );
  }

  fn snapshot(&self) -> Timeline {
    let duration = |slot: &AtomicU64| {
      let nanos = slot.load(Ordering::Relaxed);
      (nanos != Self::NOT_RECORDED).then(|| Duration::from_nanos(nanos))
    };
    Timeline {
      client_eof_observed_after: duration(&self.client_eof_observed),
      client_eof_forwarded_after: duration(&self.client_eof_forwarded),
      upstream_eof_observed_after: duration(&self.upstream_eof_observed),
      upstream_eof_forwarded_after: duration(&self.upstream_eof_forwarded),
      io_error_observed_after: duration(&self.io_error_observed),
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
  pub client_to_upstream: u64,
  pub upstream_to_client: u64,
  pub first_eof: Direction,
  pub timeline: Timeline,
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
  pub timeline: Timeline,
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
  timeline: &TimelineRecorder,
) -> Result<u64, DirectionalIoError>
where
  R: AsyncRead + Unpin,
  W: AsyncWrite + Unpin,
{
  let mut buffer = vec![0; buffer_size];
  let mut copied = 0_u64;
  let trace_id = crate::trace::current().map_or(0, |trace| trace.id);
  loop {
    let n = reader.read(&mut buffer).await.map_err(|source| {
      timeline.record(TimelineEvent::IoErrorObserved);
      DirectionalIoError {
        source,
        direction,
        operation: IoOperation::Read,
      }
    })?;
    if n == 0 {
      timeline.record(match direction {
        Direction::ClientToUpstream => TimelineEvent::ClientEofObserved,
        Direction::UpstreamToClient => TimelineEvent::UpstreamEofObserved,
      });
      break;
    }
    let mut offset = 0;
    let mut chunk_copied = 0_u64;
    while offset < n {
      let written = match writer.write(&buffer[offset..n]).await {
        Ok(written) => written,
        Err(source) => {
          // Publish partial progress if a later write in this read chunk fails.
          byte_count.fetch_add(chunk_copied, Ordering::Relaxed);
          timeline.record(TimelineEvent::IoErrorObserved);
          return Err(DirectionalIoError {
            source,
            direction,
            operation: IoOperation::Write,
          });
        }
      };
      if written == 0 {
        byte_count.fetch_add(chunk_copied, Ordering::Relaxed);
        timeline.record(TimelineEvent::IoErrorObserved);
        return Err(DirectionalIoError {
          source: io::Error::new(io::ErrorKind::WriteZero, "tunnel writer returned zero bytes"),
          direction,
          operation: IoOperation::Write,
        });
      }
      let capture_direction = match direction {
        Direction::ClientToUpstream => crate::capture::Direction::ClientToUpstream,
        Direction::UpstreamToClient => crate::capture::Direction::UpstreamToClient,
      };
      crate::capture::record(
        trace_id,
        capture_direction,
        copied as u32,
        &buffer[offset..offset + written],
      );
      offset += written;
      copied = copied.saturating_add(written as u64);
      chunk_copied = chunk_copied.saturating_add(written as u64);
    }
    // The error path above still publishes partial writes, while the common path
    // performs one atomic update per read chunk rather than per partial write.
    byte_count.fetch_add(chunk_copied, Ordering::Relaxed);
  }
  let direction_code = match direction {
    Direction::ClientToUpstream => 1,
    Direction::UpstreamToClient => 2,
  };
  let _ = first_eof.compare_exchange(0, direction_code, Ordering::Relaxed, Ordering::Relaxed);
  writer.flush().await.map_err(|source| {
    timeline.record(TimelineEvent::IoErrorObserved);
    DirectionalIoError {
      source,
      direction,
      operation: IoOperation::Flush,
    }
  })?;
  writer.shutdown().await.map_err(|source| {
    timeline.record(TimelineEvent::IoErrorObserved);
    DirectionalIoError {
      source,
      direction,
      operation: IoOperation::Shutdown,
    }
  })?;
  timeline.record(match direction {
    Direction::ClientToUpstream => TimelineEvent::ClientEofForwarded,
    Direction::UpstreamToClient => TimelineEvent::UpstreamEofForwarded,
  });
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
  let timeline = TimelineRecorder::new();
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
    timeline: timeline.snapshot(),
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
      &client_to_upstream,
      &timeline
    ),
    copy_and_shutdown(
      &mut upstream_reader,
      &mut client_writer,
      &first_eof,
      Direction::UpstreamToClient,
      buffer_size,
      &upstream_to_client,
      &timeline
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
    timeline: timeline.snapshot(),
  })
}

/// Copies both tunnel directions until normal half-close completion, an I/O error,
/// or an explicit forced-shutdown cancellation. Cancellation drops both directional
/// copy futures together; callers retain ownership of the streams and can close the
/// upstream SSH channel with their normal bounded close path.
pub async fn copy_bidirectional_cancelable<C, U>(
  client: &mut C,
  upstream: &mut U,
  buffer_size: usize,
  cancel: &tokio_util::sync::CancellationToken,
) -> Result<Option<Stats>, CopyError>
where
  C: AsyncRead + AsyncWrite + Unpin,
  U: AsyncRead + AsyncWrite + Unpin,
{
  tokio::select! {
    biased;
    _ = cancel.cancelled() => Ok(None),
    result = copy_bidirectional(client, upstream, buffer_size) => result.map(Some),
  }
}

#[cfg(test)]
#[path = "tests/tunnel.rs"]
mod tests;
