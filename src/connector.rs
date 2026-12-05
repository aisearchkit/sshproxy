//! The `Connector` trait: turns a destination address into a bidirectional,
//! closeable byte stream. `ssh_connector::Connector` is the only implementation, but
//! keeping this as a trait is what lets `proxy_http`/`proxy_socks5` stay ignorant of
//! SSH entirely.

use std::fmt;
use std::time::Duration;
use std::{io, net::SocketAddr};

use tokio::io::{AsyncRead, AsyncWrite};

use crate::async_close::AsyncClose;
use crate::inet_addr::InetAddr;

/// Marker carried by `io::Error` when a live SSH generation is invalidated. Keeping
/// this typed (rather than matching an error-message string) lets tunnel diagnostics
/// reliably distinguish an SSH transport loss from a destination-side TCP reset.
#[derive(Debug)]
pub struct SshSessionInvalidated;

impl fmt::Display for SshSessionInvalidated {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Underlying SSH connection invalidated")
  }
}

impl std::error::Error for SshSessionInvalidated {}

pub fn is_ssh_session_invalidated(error: &io::Error) -> bool {
  error
    .get_ref()
    .and_then(|source| source.downcast_ref::<SshSessionInvalidated>())
    .is_some()
}

/// Independent limits for establishing one destination tunnel.
#[derive(Clone, Copy, Debug)]
pub struct ConnectTimeouts {
  /// Maximum time spent waiting for an active SSH Session (including recovery after
  /// a Session dies while opening a channel).
  pub session_ready: Duration,
  /// Maximum caller wait for one direct-tcpip open operation to complete, including
  /// local russh queue admission and the SSH server's response.
  pub channel_open: Duration,
  /// Hard wall-clock ceiling for the caller's complete establishment wait, including
  /// session waits, channel opens, and recovery retries. A channel-open can be
  /// cancelled while waiting for local russh queue admission; after it is enqueued,
  /// SSH has no remote cancellation message, so its bounded background task remains
  /// until the server replies or the Session dies and closes any late successful channel.
  /// The number of such outstanding tasks is bounded by the pending-open capacity.
  pub total: Duration,
}

pub trait Connector {
  type Connection: AsyncRead + AsyncWrite + AsyncClose + Unpin + Send + 'static;
  fn connect(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeouts: ConnectTimeouts,
  ) -> impl Future<Output = Result<Self::Connection, ConnectError>> + Send;
}

/// Why opening a tunnelled connection to one destination failed.
///
/// The important property of this type is that **no variant is ever a reason to drop
/// and re-establish the SSH session** (`SessionLost` merely *reports* that the session
/// died for its own reasons): a destination that refuses, filters or blackholes traffic
/// says something about that destination (or the network behind the SSH server), not
/// about the SSH link. Keeping the causes apart is what lets the proxies log, and
/// answer their clients, accurately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectError {
  /// The proxy is shutting down and no longer accepts new SSH tunnels.
  ShuttingDown,
  /// The destination is on the local block-list because a previous request for it
  /// crashed the SSH session (see `ssh_connector`'s `poison_destination`).
  Blocked { remaining: Duration },
  /// No SSH session became available within `proxy.session_ready_timeout` -- the SSH
  /// link is down and (re)connecting.
  NoSession { waited: Duration },
  /// The SSH session is up, but the direct-tcpip open operation did not complete
  /// within `proxy.channel_open_timeout` -- it may be waiting for local russh queue
  /// capacity or for the SSH server to answer (for example, a silent destination).
  OpenTimeout { waited: Duration },
  /// Not even attempted: an earlier open request for this destination got no answer
  /// and is still pending on the SSH server. sshd resolves and connects `direct-tcpip`
  /// destinations on the session's single thread of control, so piling more requests for a
  /// destination that is already stalling it can starve the whole session (including
  /// keepalive replies); one probe at a time is allowed instead.
  Suspended,
  /// Local cap reached for outstanding SSH channel-open operations. The remote
  /// server has not answered previous opens, so fail fast rather than accumulating
  /// unbounded tasks and per-destination state.
  CapacityExceeded { max_pending: usize },
  /// The SSH server answered, and refused to open the channel.
  Rejected { reason: String },
  /// The SSH session died while this request was in flight and recovery was
  /// deliberately abandoned (for example, repeated confirmed session-wide parse-bug
  /// failures).
  SessionLost { detail: String },
  /// The local background task that owns an SSH channel-open request ended without
  /// returning a result. This is a local task failure, not proof that the SSH Session
  /// itself is unhealthy.
  ChannelOpenTaskFailed { detail: String },
  /// The complete destination-tunnel establishment operation exceeded
  /// `proxy.tunnel_setup_timeout`, its hard wall-clock cap.
  SetupTimeout { waited: Duration },
}

impl fmt::Display for ConnectError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      ConnectError::ShuttingDown => f.write_str("proxy is shutting down; new tunnels are disabled"),
      ConnectError::Blocked { remaining } => write!(
        f,
        "destination temporarily blocked for {:.0}s: it previously crashed the SSH session \
         (non-UTF-8 rejection reason)",
        remaining.as_secs_f32()
      ),
      ConnectError::NoSession { waited } => write!(
        f,
        "no SSH session became ready within {:.0}s (SSH link is down, reconnecting; see proxy.session_ready_timeout)",
        waited.as_secs_f32()
      ),
      ConnectError::OpenTimeout { waited } => write!(
        f,
        "SSH channel-open did not complete within {:.0}s (SSH session is up; local queue or remote destination is slow/unresponsive; see proxy.channel_open_timeout)",
        waited.as_secs_f32()
      ),
      ConnectError::Suspended => write!(
        f,
        "not attempted: an earlier request to it got no answer and is still pending on the SSH server (SSH session is up)"
      ),
      ConnectError::CapacityExceeded { max_pending } => write!(
        f,
        "SSH channel-open backlog is full ({max_pending} unanswered requests); refusing new opens to keep resource use bounded"
      ),
      ConnectError::Rejected { reason } => write!(f, "SSH server refused: {reason}"),
      ConnectError::SessionLost { detail } => write!(f, "SSH session dropped while connecting ({detail})"),
      ConnectError::ChannelOpenTaskFailed { detail } => write!(f, "SSH channel-open background task failed ({detail})"),
      ConnectError::SetupTimeout { waited } => write!(
        f,
        "destination tunnel establishment exceeded {:.0}s (see proxy.tunnel_setup_timeout)",
        waited.as_secs_f32()
      ),
    }
  }
}

impl std::error::Error for ConnectError {}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn identifies_typed_ssh_session_invalidation_without_misclassifying_peer_resets() {
    let ssh_error = io::Error::new(io::ErrorKind::ConnectionReset, SshSessionInvalidated);
    assert!(is_ssh_session_invalidated(&ssh_error));

    let peer_error = io::Error::new(io::ErrorKind::ConnectionReset, "peer reset");
    assert!(!is_ssh_session_invalidated(&peer_error));
  }

  #[test]
  fn messages_say_whether_the_ssh_session_is_the_problem() {
    let open_timeout = ConnectError::OpenTimeout {
      waited: Duration::from_secs(10),
    }
    .to_string();
    assert!(open_timeout.contains("SSH session is up"), "{open_timeout}");
    assert!(open_timeout.contains("proxy.channel_open_timeout"), "{open_timeout}");
    let no_session = ConnectError::NoSession {
      waited: Duration::from_secs(10),
    }
    .to_string();
    assert!(no_session.contains("SSH link is down"), "{no_session}");
  }
}
