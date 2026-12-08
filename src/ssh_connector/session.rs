use std::future::Future;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use backon::{ExponentialBuilder, RetryableWithContext};
use russh::client::{self, Handle, Handler};
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::{PrivateKey, PublicKey};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, Semaphore, SetOnce, watch};
use tokio::time::{Instant, timeout};

use crate::inet_addr::{HostAddr, InetAddr};
use crate::log_throttle::{ALWAYS_LOG_FIRST_N, LogThrottle, human_duration};

use super::channel::describe_open_failure;
use super::{Config, JumpConfig};

mod lifecycle;
pub(super) use lifecycle::connector_loop;

pub(super) fn matches_pinned_host_key(presented: &PublicKey, pinned: &PublicKey) -> bool {
  // ssh-key's PublicKey equality includes the optional OpenSSH comment. Comments are
  // local labels, not part of the SSH key identity; compare only the wire key data.
  presented.key_data() == pinned.key_data()
}

pub(super) struct ClientHandler {
  /// Which hop this handler belongs to ("jump host" / "SSH server"), for debug logging.
  label: &'static str,
  server_key: PublicKey,
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
}

impl Handler for ClientHandler {
  type Error = russh::Error;

  fn check_server_key(
    &mut self,
    server_public_key: &russh::keys::PublicKeyOrCertificate,
  ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
    // `server_public_key_file` always pins a plain key, never a certificate -- so
    // whether the server presents one or the other, what matters here is just the
    // key material itself. `.public_key()` gives us that either way (for a
    // certificate, the key it certifies), which is exactly what a plain-key pin
    // should be compared against; verifying the certificate's own signature/CA
    // chain is not something this proxy does or claims to do.
    let presented_key = server_public_key.public_key();
    let same = matches_pinned_host_key(&presented_key, &self.server_key);
    if !same {
      let key_display = presented_key.to_openssh().unwrap_or("<UNDISPLAYABLE>".into());
      log::error!("Server public key \"{key_display}\" does not match the configured key");
    }
    std::future::ready(Ok(same))
  }

  async fn disconnected(&mut self, reason: client::DisconnectReason<Self::Error>) -> Result<(), Self::Error> {
    log::debug!("{} session ended: {}", self.label, describe_reason_brief(&reason));
    let _ = self.disconnected.set(reason);
    Ok(())
  }
}

/// Why a `HandleGeneration` died, as seen by anyone subscribed to `invalidated_tx`.
/// Distinguishing `ChannelRejectParseBug` from a plain `Dead` matters to
/// `Connector::connect`: only the former implicates *the destination that was being
/// opened* (see `describe_open_failure` / `connector_loop`'s handling of
/// `russh::Error::SshEncoding`), and is therefore worth poisoning. A plain `Dead`
/// (keepalive timeout, IO error, ...) says nothing about the destination that
/// happened to have a request in flight at the time -- poisoning it too would just
/// be punishing an innocent destination for bad timing.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SessionState {
  #[default]
  Alive,
  Dead,
  ChannelRejectParseBug,
  Stopping,
}

/// A single "generation" of SSH connection: the live `Handle`, plus a channel that
/// fires exactly once when this particular connection dies. `ChannelConn`s created
/// from this generation hold a subscription to `invalidated_tx` so they can notice
/// when their underlying SSH session goes away, without needing to touch the
/// `Connector`'s shared state at all.
pub(super) struct HandleGeneration {
  /// 1-based session number, for log correlation -- and for telling "a replacement
  /// session" from "the same dead one, not swapped out yet".
  pub(super) id: u64,
  pub(super) handle: Handle<ClientHandler>,
  invalidated_tx: watch::Sender<SessionState>,
}

impl HandleGeneration {
  pub(super) fn subscribe_invalidated(&self) -> watch::Receiver<SessionState> {
    self.invalidated_tx.subscribe()
  }

  /// Non-blocking peek at *why* this generation died, if it has.
  pub(super) fn state(&self) -> SessionState {
    *self.invalidated_tx.borrow()
  }
}

/// Upper bound on one complete SSH (re)connection attempt: TCP connect, key exchange
/// and authentication. Without it, a server that accepts the TCP connection but
/// never answers -- or a blackholed address, where the OS keeps retrying the SYN for
/// minutes -- would stall the reconnect loop for as long as the OS or server cares to
/// wait, with every proxy request failing in the meantime.
const SSH_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(20);
/// System DNS resolution cannot be forcibly cancelled when the outer SSH attempt
/// times out. Run it on dedicated detached threads, and keep their number bounded so
/// a persistently stalled resolver cannot consume Tokio's blocking pool or delay
/// Tokio runtime shutdown. A resolver thread may outlive its caller, but the OS
/// reclaims it when the process exits.
const MAX_CONCURRENT_DNS_LOOKUPS: usize = 4;
static DNS_LOOKUP_LIMIT: LazyLock<Arc<Semaphore>> =
  LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_DNS_LOOKUPS)));

/// A session that lived at least this long counts as having been healthy: whatever
/// ended it isn't evidence of an ongoing problem.
///
/// This needs to be generous: a link that's having a bad time doesn't fail with
/// perfect regularity -- it can easily string together a run of sub-second deaths
/// and then, still within the same episode, happen to survive a minute or two before
/// dying the same way again. A short threshold would treat that lucky interval as
/// "recovered" and throw away all the throttling progress made so far.
const MIN_HEALTHY_LIFETIME: Duration = Duration::from_secs(180);
/// Hard cap for unique destinations that triggered the russh channel-rejection bug.
pub(super) const MAX_POISONED_DESTINATIONS: usize = 4096;

/// A small, *fixed* pause before reconnecting after `channel_reject_parse_bug` -- not
/// the escalating `unstable_link_delay` curve, since this isn't evidence the link is
/// flaky. Just enough to avoid a bare-metal reconnect loop if the same unreachable
/// destination keeps getting requested.
const CHANNEL_REJECT_BUG_RECONNECT_DELAY: Duration = Duration::from_secs(1);

struct BackoffContext {
  config: Arc<Config>,
  ssh_config: Arc<client::Config>,
  /// SSH settings for the jump-host session (only used when `config.jump` is set). It
  /// differs from `ssh_config` only in its larger flow-control window: every channel
  /// of the real session shares the one jump channel that carries it, so that channel
  /// must not be a narrower pipe than the traffic it multiplexes.
  jump_ssh_config: Arc<client::Config>,
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
  failure_throttle: LogThrottle,
}

/// Which step of one connection attempt failed -- only used to say so accurately in the
/// log (a rejected key on the *jump host* and on the *target* call for different fixes).
enum Stage {
  /// The outer 20-second ceiling expired; the individual jump/target step is unknown.
  ConnectionAttempt,
  /// TCP connect, handshake or authentication with the jump host.
  Jump,
  /// The jump host would not open a connection to the target (forwarding disabled on
  /// it, or the target is unreachable *from it*).
  JumpForward,
  /// TCP connect, handshake or authentication with the target SSH server (through the
  /// jump host, if there is one).
  Target,
}

struct AttemptError {
  stage: Stage,
  error: russh::Error,
}

impl AttemptError {
  fn at(stage: Stage) -> impl FnOnce(russh::Error) -> AttemptError {
    move |error| AttemptError { stage, error }
  }
}

/// The jump-host half of an established session.
struct JumpSession {
  /// Never used after setup, but it must stay alive as long as the real session does:
  /// dropping the last handle closes the jump session, and with it the channel the real
  /// session runs in.
  _handle: Handle<ClientHandler>,
  /// Fires when the jump session itself ends, so the log can say which hop died.
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
}

struct Established {
  handle: Handle<ClientHandler>,
  /// For the "Established SSH session" line: who we are talking to, and via whom.
  remote: String,
  jump: Option<JumpSession>,
}

/// Wraps the channel the real SSH session runs in (when going through a jump host) so
/// that closing it never fails.
///
/// Why: when russh's session loop ends it first calls `shutdown()` on its transport and
/// bails out with `?` if that fails -- *before* telling the `Handler` it was
/// disconnected. A TCP socket's shutdown practically never fails, but a channel of
/// another SSH session fails the moment that channel (or the whole jump session) is
/// already gone, which is exactly when the real session is ending. The session would
/// then die without `Handler::disconnected` ever firing, and `connector_loop` would wait
/// on a dead session forever. Swallowing the error here restores the callback.
pub(super) struct TunnelStream<S>(pub(super) S);

impl<S: AsyncRead + Unpin> AsyncRead for TunnelStream<S> {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    Pin::new(&mut self.0).poll_read(cx, buf)
  }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TunnelStream<S> {
  fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    Pin::new(&mut self.0).poll_write(cx, buf)
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.0).poll_flush(cx)
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    match ready!(Pin::new(&mut self.0).poll_shutdown(cx)) {
      Ok(()) => Poll::Ready(Ok(())),
      Err(e) => {
        log::debug!("ignoring error while closing the tunnel to the SSH server: {e}");
        Poll::Ready(Ok(()))
      }
    }
  }
}

/// TCP connect to `addr`, resolving DNS names on a bounded dedicated thread.
async fn tcp_connect(addr: &InetAddr) -> Result<(TcpStream, SocketAddr), russh::Error> {
  let addrs = match &addr.host {
    HostAddr::V4(ip) => vec![SocketAddr::from((*ip, addr.port))],
    HostAddr::V6(ip) => vec![SocketAddr::from((*ip, addr.port))],
    HostAddr::Name(_) => {
      // The permit moves into the resolver thread, not this async future. If the SSH
      // attempt deadline cancels us while libc DNS is stuck, the detached thread still
      // consumes its permit until it exits; repeated retries cannot create unbounded
      // resolver threads, and Tokio runtime shutdown never waits for these lookups.
      let dns_permit = DNS_LOOKUP_LIMIT
        .clone()
        .acquire_owned()
        .await
        .map_err(|error| russh::Error::IO(io::Error::other(error)))?;
      let addr = addr.clone();
      let (resolved_tx, resolved_rx) = tokio::sync::oneshot::channel();
      std::thread::Builder::new()
        .name("sshproxy-dns-resolution".to_owned())
        .spawn(move || {
          let _dns_permit = dns_permit;
          let _ = resolved_tx.send(addr.to_socket_addrs().map(Iterator::collect::<Vec<_>>));
        })
        .map_err(russh::Error::IO)?;
      // Dropping the JoinHandle detaches the resolver thread. If this future is
      // cancelled, the receiver goes away but the thread retains its permit until
      // libc lookup returns.
      resolved_rx
        .await
        .map_err(|error| russh::Error::IO(io::Error::other(error)))?
        .map_err(russh::Error::IO)?
    }
  };
  let stream = TcpStream::connect(addrs.as_slice()).await.map_err(russh::Error::IO)?;
  stream.set_nodelay(true).map_err(russh::Error::IO)?;
  let remote_addr = stream.peer_addr().map_err(russh::Error::IO)?;
  Ok((stream, remote_addr))
}

/// SSH handshake over `stream` (a TCP socket, or a channel of another SSH session) plus
/// public-key authentication.
async fn handshake_and_authenticate<S>(
  label: &'static str,
  ssh_config: Arc<client::Config>,
  stream: S,
  user: &str,
  client_key: &PrivateKey,
  server_key: &PublicKey,
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
) -> Result<Handle<ClientHandler>, russh::Error>
where
  S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
  let mut handle = client::connect_stream(
    ssh_config,
    stream,
    ClientHandler {
      label,
      server_key: server_key.clone(),
      disconnected,
    },
  )
  .await?;
  let hash_alg = if client_key.algorithm().is_rsa() {
    handle.best_supported_rsa_hash().await?.flatten()
  } else {
    None
  };
  let private_key = PrivateKeyWithHashAlg::new(Arc::new(client_key.clone()), hash_alg);
  let auth_result = handle.authenticate_publickey(user.to_owned(), private_key).await?;
  if !auth_result.success() {
    return Err(russh::Error::NotAuthenticated);
  }
  Ok(handle)
}

/// One TCP connect + SSH handshake + public-key authentication -- twice, nested, when a
/// jump host is configured.
async fn try_connect(ctx: &BackoffContext) -> Result<Established, AttemptError> {
  let Config {
    user,
    client_key,
    server_addr,
    server_key,
    jump,
    ..
  } = &*ctx.config;
  // Logged from `connector_loop`, not here: whether this specific success is worth an
  // info-level line or should stay quiet depends on whether we're already in the
  // middle of a rapid connect/disconnect storm, which this function has no
  // visibility into.
  let Some(jump) = jump else {
    let (stream, remote_addr) = tcp_connect(server_addr)
      .await
      .map_err(AttemptError::at(Stage::Target))?;
    let handle = handshake_and_authenticate(
      "SSH server",
      ctx.ssh_config.clone(),
      stream,
      user,
      client_key,
      server_key,
      ctx.disconnected.clone(),
    )
    .await
    .map_err(AttemptError::at(Stage::Target))?;
    return Ok(Established {
      handle,
      remote: remote_addr.to_string(),
      jump: None,
    });
  };

  let (stream, jump_remote_addr) = tcp_connect(&jump.server_addr)
    .await
    .map_err(AttemptError::at(Stage::Jump))?;
  let jump_disconnected = Arc::new(SetOnce::<client::DisconnectReason<russh::Error>>::new());
  let jump_handle = handshake_and_authenticate(
    "jump host",
    ctx.jump_ssh_config.clone(),
    stream,
    &jump.user,
    &jump.client_key,
    &jump.server_key,
    jump_disconnected.clone(),
  )
  .await
  .map_err(AttemptError::at(Stage::Jump))?;
  // The originator address is informational only (it ends up in the jump host's log).
  let channel = jump_handle
    .channel_open_direct_tcpip(server_addr.host.to_string(), server_addr.port.into(), "127.0.0.1", 0)
    .await
    .map_err(AttemptError::at(Stage::JumpForward))?;
  let handle = handshake_and_authenticate(
    "SSH server",
    ctx.ssh_config.clone(),
    TunnelStream(channel.into_stream()),
    user,
    client_key,
    server_key,
    ctx.disconnected.clone(),
  )
  .await
  .map_err(AttemptError::at(Stage::Target))?;
  Ok(Established {
    handle,
    remote: format!("{server_addr} via jump host {} ({jump_remote_addr})", jump.server_addr),
    jump: Some(JumpSession {
      _handle: jump_handle,
      disconnected: jump_disconnected,
    }),
  })
}

async fn connect_attempt(ctx: &mut BackoffContext) -> (&mut BackoffContext, Result<Established, AttemptError>) {
  let result = match timeout(SSH_CONNECT_ATTEMPT_TIMEOUT, try_connect(ctx)).await {
    Ok(result) => result,
    Err(_) => Err(AttemptError {
      stage: Stage::ConnectionAttempt,
      error: russh::Error::ConnectionTimeout,
    }),
  };
  if let Err(e) = &result {
    ctx.disconnected = Arc::new(SetOnce::new());
    let server = &ctx.config.server_addr;
    let what = match (&ctx.config.jump, &e.stage, &e.error) {
      (Some(jump), Stage::ConnectionAttempt, _) => format!(
        "SSH connection attempt to {server} via jump host {} exceeded the {} overall deadline",
        jump.server_addr,
        human_duration(SSH_CONNECT_ATTEMPT_TIMEOUT)
      ),
      (None, Stage::ConnectionAttempt, _) => format!(
        "SSH connection attempt to {server} exceeded the {} overall deadline",
        human_duration(SSH_CONNECT_ATTEMPT_TIMEOUT)
      ),
      (Some(jump), Stage::Jump, russh::Error::NotAuthenticated) => format!(
        "SSH authentication as `{}` on jump host {} was rejected (check the identity file / authorized_keys there)",
        jump.user, jump.server_addr
      ),
      (Some(jump), Stage::Jump, e) => format!("Failed to connect to jump host {}: {e}", jump.server_addr),
      (Some(jump), Stage::JumpForward, russh::Error::ChannelOpenFailure(failure)) => format!(
        "Jump host {} could not open a connection to {server}: {}",
        jump.server_addr,
        describe_open_failure(failure)
      ),
      (Some(jump), Stage::JumpForward, e) => {
        format!(
          "Jump host {} could not open a connection to {server}: {e}",
          jump.server_addr
        )
      }
      (jump, _, russh::Error::NotAuthenticated) => format!(
        "SSH authentication as `{}` on {server}{} was rejected (check the identity file / authorized_keys)",
        ctx.config.user,
        via(jump)
      ),
      (jump, _, russh::Error::ConnectionTimeout) => format!(
        "Failed to connect to SSH server {server}{}: no response within {}",
        via(jump),
        human_duration(SSH_CONNECT_ATTEMPT_TIMEOUT)
      ),
      (jump, _, e) => format!("Failed to connect to SSH server {server}{}: {e}", via(jump)),
    };
    match ctx.failure_throttle.record() {
      Some((count, elapsed)) if count > 1 => {
        log::error!("{what} ({count} attempts over {}); retrying", human_duration(elapsed))
      }
      Some(_) => log::error!("{what}; retrying"),
      None => log::debug!("{what} (attempt #{})", ctx.failure_throttle.count()),
    }
    ctx
      .config
      .metrics
      .record_ssh_connect_failed(ctx.failure_throttle.count());
  }
  (ctx, result)
}

/// ` via jump host <addr>` when there is one, for log lines about the target.
fn via(jump: &Option<JumpConfig>) -> String {
  match jump {
    Some(jump) => format!(" via jump host {}", jump.server_addr),
    None => String::new(),
  }
}

fn describe_reason_brief(reason: &client::DisconnectReason<russh::Error>) -> String {
  match reason {
    client::DisconnectReason::ReceivedDisconnect(d) => format!("server disconnect {:?}", d.reason_code),
    client::DisconnectReason::Error(e) => e.to_string(),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tokio::net::TcpListener;

  #[tokio::test]
  async fn tcp_connect_resolves_a_dns_name_on_the_bounded_resolver_path() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let destination = InetAddr {
      host: HostAddr::Name("localhost".to_owned()),
      port,
    };

    let (stream, remote) = tokio::time::timeout(Duration::from_secs(3), tcp_connect(&destination))
      .await
      .expect("localhost resolution and TCP connect should be bounded")
      .expect("localhost should resolve and connect");
    assert!(remote.ip().is_loopback());
    assert_eq!(remote.port(), port);
    drop(stream);
  }

  mod tunnel_stream_tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// A transport whose `shutdown` always fails, like a channel of an SSH session that
    /// is already gone.
    struct BrokenOnShutdown;

    impl AsyncWrite for BrokenOnShutdown {
      fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
      }

      fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
      }

      fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
      }
    }

    impl AsyncRead for BrokenOnShutdown {
      fn poll_read(self: Pin<&mut Self>, _: &mut Context<'_>, _: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
      }
    }

    #[tokio::test]
    async fn closing_a_dead_tunnel_is_not_an_error() {
      // Without the wrapper russh would skip `Handler::disconnected` on this error.
      assert!(BrokenOnShutdown.shutdown().await.is_err());
      assert!(TunnelStream(BrokenOnShutdown).shutdown().await.is_ok());
    }
  }
}
