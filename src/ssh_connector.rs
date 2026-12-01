//! The SSH-backed `Connector` implementation.
//!
//! `Connector` owns a background task (`connector_loop`) that holds a single live SSH
//! session, reconnecting with exponential backoff whenever it drops. The current
//! session is published as a "generation" (`HandleGeneration`) through an
//! `ArcSwapOption`; each `ChannelConn` subscribes to that generation's `watch` channel
//! so it can tell, without touching shared state again, the moment its underlying SSH
//! session dies.
//!
//! # What does (and does not) cause a reconnect
//!
//! The SSH session is torn down and re-established **only when the SSH session itself
//! is unhealthy**: keepalive timeout, I/O error, the server disconnecting, or a
//! protocol error inside russh. That is all `connector_loop` waits for.
//!
//! Whether *destinations* are reachable is deliberately never an input to that
//! decision. A `direct-tcpip` channel-open that is refused (`ConnectFailed`) or that
//! never gets an answer (destination blackholes packets, or the network behind the SSH
//! server is down) is reported to the one caller that asked -- as a `ConnectError` --
//! and nothing else. Reconnecting cannot fix it (the same server just fails the same
//! way on the new session) and would only kill every healthy connection sharing the
//! session. A genuinely dead link is the keepalive's job to notice.

use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use backon::{ExponentialBuilder, RetryableWithContext};
use ouroboros::self_referencing;
use russh::client::{self, Handle, Handler};
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::{PrivateKey, PublicKey};
use russh::{ChannelReadHalf, ChannelWriteHalf};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, SetOnce, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};

use crate::async_close::AsyncClose;
use crate::connector::{self, ConnectError};
use crate::inet_addr::InetAddr;
use crate::log_throttle::{ALWAYS_LOG_FIRST_N, LogThrottle, human_duration};
use crate::metrics::ChannelOpenOutcome;

#[derive(Clone)]
pub struct Config {
  pub user: String,
  pub client_key: PrivateKey,
  pub server_addr: InetAddr,
  pub server_key: PublicKey,
  /// If set, `server_addr` is reached *through* this host -- see `JumpConfig`.
  pub jump: Option<JumpConfig>,
  pub backoff_min_delay: Duration,
  pub backoff_max_delay: Duration,
  pub backoff_factor: f32,
  pub keepalive_interval: Duration,
  pub keepalive_threshold: u16,
  pub log_repeat_interval: Duration,
  /// Already-validated/negotiation-ready algorithm preferences -- see
  /// `build_preferred` for how these get here from the raw config file.
  pub preferred: russh::Preferred,
  pub window_size: Option<u32>,
  pub max_packet_size: Option<u32>,
  pub metrics: Arc<crate::metrics::Metrics>,
}

/// A jump host, like OpenSSH's `ProxyJump`: we SSH to it first, ask it for a
/// `direct-tcpip` channel to `Config::server_addr` (which it resolves and dials, so the
/// address only has to make sense *from the jump host*), and run the real SSH session
/// inside that channel. Authentication and host-key pinning are independent per hop.
#[derive(Clone)]
pub struct JumpConfig {
  pub user: String,
  pub client_key: PrivateKey,
  pub server_addr: InetAddr,
  pub server_key: PublicKey,
}

/// Turns the raw, human-typed config (a `bool` and two optional lists of OpenSSH
/// algorithm names) into a russh `Preferred` ready to hand to `client::Config`.
/// Validated eagerly at startup (see `main.rs`) rather than left to fail deep inside
/// the first connection attempt, where a typo'd algorithm name would otherwise show
/// up as an opaque negotiation failure instead of a clear config error.
pub fn build_preferred(
  compression: bool,
  ciphers: &Option<Vec<String>>,
  kex: &Option<Vec<String>>,
) -> Result<russh::Preferred, String> {
  fn parse_list<T>(names: &[String], kind: &str) -> Result<Vec<T>, String>
  where
    T: for<'a> TryFrom<&'a str>,
  {
    if names.is_empty() {
      return Err(format!("SSH {kind} algorithm list must not be empty"));
    }
    names
      .iter()
      .map(|name| T::try_from(name.as_str()).map_err(|_| format!("Unknown SSH {kind} algorithm: `{name}`")))
      .collect()
  }

  let mut preferred = russh::Preferred::DEFAULT;
  if let Some(ciphers) = ciphers {
    preferred.cipher = parse_list::<russh::cipher::Name>(ciphers, "cipher")?.into();
  }
  if let Some(kex) = kex {
    preferred.kex = parse_list::<russh::kex::Name>(kex, "key exchange")?.into();
  }
  if compression {
    // `zlib@openssh.com` (the pre-standardisation, OpenSSH-only name) is listed as a
    // fallback after the standard `zlib`, for the sake of older servers that only
    // ever implemented the former; `none` stays as the last resort so a server that
    // supports neither doesn't fail the handshake outright.
    preferred.compression = vec![
      russh::compression::ZLIB,
      russh::compression::ZLIB_LEGACY,
      russh::compression::NONE,
    ]
    .into();
  }
  Ok(preferred)
}

#[cfg(test)]
mod build_preferred_tests {
  use super::*;

  #[test]
  fn defaults_to_russh_defaults_when_nothing_is_configured() {
    let preferred = build_preferred(false, &None, &None).unwrap();
    assert_eq!(preferred.cipher, russh::Preferred::DEFAULT.cipher);
    assert_eq!(preferred.kex, russh::Preferred::DEFAULT.kex);
    // Compression off by default means "none" stays first, i.e. never actually
    // negotiated unless the server refuses everything else -- this is what makes
    // `compression: false` a real no-op rather than a config field that lies.
    assert_eq!(preferred.compression.first(), Some(&russh::compression::NONE));
  }

  #[test]
  fn enabling_compression_prefers_zlib_over_none() {
    let preferred = build_preferred(true, &None, &None).unwrap();
    assert_eq!(preferred.compression.first(), Some(&russh::compression::ZLIB));
    assert!(preferred.compression.contains(&russh::compression::NONE));
  }

  #[test]
  fn accepts_a_valid_custom_cipher_list_in_the_given_order() {
    let ciphers = vec![
      "aes256-gcm@openssh.com".to_owned(),
      "chacha20-poly1305@openssh.com".to_owned(),
    ];
    let preferred = build_preferred(false, &Some(ciphers), &None).unwrap();
    assert_eq!(
      preferred.cipher.as_ref(),
      &[russh::cipher::AES_256_GCM, russh::cipher::CHACHA20_POLY1305]
    );
  }

  #[test]
  fn rejects_empty_cipher_and_kex_lists() {
    assert!(build_preferred(false, &Some(Vec::new()), &None).is_err());
    assert!(build_preferred(false, &None, &Some(Vec::new())).is_err());
  }

  #[test]
  fn rejects_an_unknown_cipher_name_instead_of_silently_dropping_it() {
    let err = build_preferred(false, &Some(vec!["not-a-real-cipher".to_owned()]), &None).unwrap_err();
    assert!(
      err.contains("not-a-real-cipher"),
      "error should name the bad value: {err}"
    );
  }

  #[test]
  fn rejects_an_unknown_kex_name() {
    let err = build_preferred(false, &None, &Some(vec!["not-a-real-kex".to_owned()])).unwrap_err();
    assert!(err.contains("not-a-real-kex"), "error should name the bad value: {err}");
  }
}

fn matches_pinned_host_key(presented: &PublicKey, pinned: &PublicKey) -> bool {
  // ssh-key's PublicKey equality includes the optional OpenSSH comment. Comments are
  // local labels, not part of the SSH key identity; compare only the wire key data.
  presented.key_data() == pinned.key_data()
}

struct ClientHandler {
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

#[cfg(test)]
mod host_key_pin_tests {
  use super::*;

  #[test]
  fn host_key_pin_ignores_openssh_comments_but_compares_key_material() {
    let key_a = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPX44Jg56bA4tMTLGPQfJZz/dwdVMXtAyhKzb9n5YgLT";
    let key_b = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEEH+gbj9XVeJMzmxNO2P5c74ZdG8Z4M5RthLw/dO8Mc";
    let pinned = PublicKey::from_openssh(&format!("{key_a} provisioned-on-host-a")).unwrap();
    let presented_same = PublicKey::from_openssh(&format!("{key_a} sshd-host-key")).unwrap();
    let presented_different = PublicKey::from_openssh(&format!("{key_b} sshd-host-key")).unwrap();

    assert!(matches_pinned_host_key(&presented_same, &pinned));
    assert!(!matches_pinned_host_key(&presented_different, &pinned));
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
enum SessionState {
  #[default]
  Alive,
  Dead,
  ChannelRejectParseBug,
}

/// A single "generation" of SSH connection: the live `Handle`, plus a channel that
/// fires exactly once when this particular connection dies. `ChannelConn`s created
/// from this generation hold a subscription to `invalidated_tx` so they can notice
/// when their underlying SSH session goes away, without needing to touch the
/// `Connector`'s shared state at all.
struct HandleGeneration {
  /// 1-based session number, for log correlation -- and for telling "a replacement
  /// session" from "the same dead one, not swapped out yet".
  id: u64,
  handle: Handle<ClientHandler>,
  invalidated_tx: watch::Sender<SessionState>,
}

impl HandleGeneration {
  fn subscribe_invalidated(&self) -> watch::Receiver<SessionState> {
    self.invalidated_tx.subscribe()
  }

  /// Non-blocking peek at *why* this generation died, if it has.
  fn state(&self) -> SessionState {
    *self.invalidated_tx.borrow()
  }
}

/// A destination's poison-list entry: it's blocked from the tunnel until `until`,
/// and `cooldown` is what that block's duration was (used to compute the *next*
/// one, if it reoffends). See `Connector::poison_destination`.
struct PoisonRecord {
  until: Instant,
  cooldown: Duration,
  last_poisoned_at: Instant,
  last_probe_at: Option<Instant>,
  /// Identity of the one in-flight recovery probe, if any. An identity (rather
  /// than a bool) lets its cancellation guard avoid clearing a newer probe after
  /// this record has been replaced by a concurrent re-poisoning event.
  probe_token: Option<Arc<()>>,
}

/// Owns a poisoned destination's recovery-probe slot across an async connect
/// attempt. If the caller future is cancelled, `Drop` releases the slot so a
/// recovered destination is not stuck until the entire cooldown expires.
struct PoisonProbeGuard {
  destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>,
  dst: InetAddr,
  token: Arc<()>,
  finished: bool,
}

impl PoisonProbeGuard {
  fn new(destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>, dst: InetAddr, token: Arc<()>) -> Self {
    Self {
      destinations,
      dst,
      token,
      finished: false,
    }
  }

  fn finish(&mut self, succeeded: bool) {
    if self.finished {
      return;
    }
    let mut destinations = self.destinations.lock().unwrap();
    let matches_probe = destinations
      .get(&self.dst)
      .and_then(|record| record.probe_token.as_ref())
      .is_some_and(|token| Arc::ptr_eq(token, &self.token));
    if matches_probe {
      if succeeded {
        destinations.remove(&self.dst);
      } else if let Some(record) = destinations.get_mut(&self.dst) {
        record.probe_token = None;
      }
    }
    self.finished = true;
  }

  fn complete(mut self, succeeded: bool) {
    self.finish(succeeded);
  }
}

impl Drop for PoisonProbeGuard {
  fn drop(&mut self) {
    // Cancellation is not evidence that the destination is still broken. Release
    // only this probe's slot; never touch a replacement record/probe.
    self.finish(false);
  }
}

/// How often, throughout however long a poisoned destination's (possibly
/// escalated, possibly many-minutes-long) cooldown runs, exactly one real
/// connection attempt is let through instead of rejecting locally. Without this, a
/// destination that recovers partway through a long cooldown (e.g. a VPN that
/// reconnects on its own schedule, unrelated to when this cooldown happens to
/// expire) stays rejected for however much of it is left, with no way to find out
/// sooner that it's fine again -- checking periodically throughout, rather than
/// only right before the cooldown would have expired anyway, is what actually
/// bounds that worst case to `POISON_PROBE_INTERVAL` instead of "however long is
/// left, could be minutes".
const POISON_PROBE_INTERVAL: Duration = Duration::from_secs(30);

/// Starting cooldown the first time a destination tears down a session, and the
/// ceiling it's capped at how ever many times it reoffends.
const POISON_COOLDOWN_MIN: Duration = Duration::from_secs(30);
const POISON_COOLDOWN_MAX: Duration = Duration::from_secs(60 * 60);
/// If a destination reoffends within this long of its last poisoning, that's the
/// same ongoing problem continuing, not a fresh unrelated one -- escalate the
/// cooldown instead of resetting back to `POISON_COOLDOWN_MIN`. Comfortably above
/// `POISON_COOLDOWN_MAX` so even a destination whose recurrence interval has grown
/// to match the current (capped) cooldown still reads as "the same problem".
const POISON_QUIET_RESET: Duration = Duration::from_secs(60 * 60);

pub struct Connector {
  current: Arc<ArcSwapOption<HandleGeneration>>,
  changed: Arc<Notify>,
  join: JoinHandle<()>,
  /// Destinations whose channel-open request coincided with russh tearing down the
  /// whole session because it couldn't parse the server's rejection (see
  /// `connector_loop`'s `SshEncoding` handling). Only that case -- a destination that
  /// is *proven* to kill the session -- puts a destination here; a destination that
  /// is merely unreachable or slow never does, because that says nothing about the
  /// SSH link. A poisoned destination is refused locally for a while rather than
  /// risk it happening again. That "a while" escalates (see
  /// `PoisonRecord`/`poison_destination`) because a destination doesn't stop being
  /// a problem just because our cooldown happened to be shorter than however often
  /// something keeps requesting it -- a fixed cooldown a repeat offender always
  /// outlasts (e.g. a health check hitting the same host every 5 minutes, against a
  /// flat 30s block) never actually suppresses it.
  poisoned_destinations: Arc<Mutex<HashMap<InetAddr, PoisonRecord>>>,
  metrics: Arc<crate::metrics::Metrics>,
  /// Channel-open requests currently waiting for the SSH server's answer, per
  /// destination (see `PendingOpens`).
  pending_opens: Arc<PendingOpens>,
}

/// Tracks `direct-tcpip` open requests that are still waiting for the SSH server, per
/// destination, so a destination that already failed to answer in time isn't
/// hammered with more requests while the earlier one is still stuck.
///
/// Why it matters: an abandoned (timed-out) open is *not* cancelled on the server --
/// sshd keeps resolving/connecting and answers whenever it is done, and name
/// resolution there is synchronous with the rest of the session. Clients retrying a
/// dead name every second therefore stack up work for sshd, and a session whose sshd
/// is busy that way stops answering keepalives and gets (correctly, but pointlessly)
/// torn down. Entries exist only while a request is in flight, so the map cannot grow
/// beyond the number of outstanding requests.
// Keep enough headroom for the validated 2048-channel burst, while bounding
// outstanding opens if a remote sshd stops answering.
const MAX_PENDING_OPEN_REQUESTS: usize = 4096;
const _: () = assert!(MAX_PENDING_OPEN_REQUESTS >= 2048);
static CHANNEL_OPEN_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct PendingOpenState {
  map: HashMap<InetAddr, OpenState>,
  total_in_flight: usize,
}

#[derive(Default)]
struct PendingOpens {
  state: Mutex<PendingOpenState>,
}

#[derive(Default)]
struct OpenState {
  in_flight: u32,
  /// An earlier request for this destination timed out and the server has not
  /// answered it since.
  timed_out: bool,
}

/// One in-flight open request; released when dropped (i.e. when the server finally
/// answered, or the session died -- *not* when the caller stopped waiting).
struct OpenSlot {
  pending: Arc<PendingOpens>,
  dst: InetAddr,
}

impl PendingOpens {
  fn with_state_mut(&self, dst: &InetAddr, mut f: impl FnMut(&mut OpenState)) {
    let mut state = self.state.lock().unwrap();
    if let Some(open) = state.map.get_mut(dst) {
      f(open);
    }
  }

  fn acquire(self: &Arc<Self>, dst: &InetAddr) -> Result<OpenSlot, ConnectError> {
    let mut state = self.state.lock().unwrap();
    if state
      .map
      .get(dst)
      .is_some_and(|open| open.timed_out && open.in_flight > 0)
    {
      return Err(ConnectError::Suspended);
    }
    if state.total_in_flight >= MAX_PENDING_OPEN_REQUESTS {
      return Err(ConnectError::CapacityExceeded {
        max_pending: MAX_PENDING_OPEN_REQUESTS,
      });
    }
    let open = state.map.entry(dst.clone()).or_default();
    open.in_flight += 1;
    state.total_in_flight += 1;
    Ok(OpenSlot {
      pending: self.clone(),
      dst: dst.clone(),
    })
  }

  fn in_flight_for(&self, dst: &InetAddr) -> u32 {
    self.state.lock().unwrap().map.get(dst).map_or(0, |open| open.in_flight)
  }

  fn mark_timed_out(&self, dst: &InetAddr) {
    self.with_state_mut(dst, |state| state.timed_out = true);
  }

  fn mark_answered(&self, dst: &InetAddr) {
    // A destination may have several opens in flight when the first one times
    // out. Do not clear the circuit-breaker flag when just one of those opens
    // answers: the other timed-out requests are still running remotely. The
    // current request is still counted here (its OpenSlot is dropped after this
    // method), so `in_flight == 1` means this answer drains the final outstanding
    // request. OpenSlot::drop then removes the entry before another request can
    // be admitted.
    self.with_state_mut(dst, |state| {
      if state.in_flight <= 1 {
        state.timed_out = false;
      }
    });
  }
}

impl Drop for OpenSlot {
  fn drop(&mut self) {
    let mut state = self.pending.state.lock().unwrap();
    let remove_entry = if let Some(open) = state.map.get_mut(&self.dst) {
      open.in_flight = open.in_flight.saturating_sub(1);
      open.in_flight == 0
    } else {
      false
    };
    if remove_entry {
      state.map.remove(&self.dst);
    }
    state.total_in_flight = state.total_in_flight.saturating_sub(1);
  }
}

/// Upper bound on one complete SSH (re)connection attempt: TCP connect, key exchange
/// and authentication. Without it, a server that accepts the TCP connection but
/// never answers -- or a blackholed address, where the OS keeps retrying the SYN for
/// minutes -- would stall the reconnect loop for as long as the OS or server cares to
/// wait, with every proxy request failing in the meantime.
const SSH_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(20);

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
const MAX_POISONED_DESTINATIONS: usize = 4096;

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
struct TunnelStream<S>(S);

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

/// TCP connect to `addr` (resolving it on a blocking thread).
async fn tcp_connect(addr: &InetAddr) -> Result<(TcpStream, SocketAddr), russh::Error> {
  let addr = addr.clone();
  let addrs = tokio::task::spawn_blocking(move || addr.to_socket_addrs())
    .await
    .map_err(io::Error::other)
    .and_then(|resolved| resolved)
    .map_err(russh::Error::IO)?;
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
      stage: Stage::Target,
      error: russh::Error::ConnectionTimeout,
    }),
  };
  if let Err(e) = &result {
    ctx.disconnected = Arc::new(SetOnce::new());
    let server = &ctx.config.server_addr;
    let what = match (&ctx.config.jump, &e.stage, &e.error) {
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

/// " via jump host <addr>" when there is one, for log lines about the target.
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

/// Human-readable reason an established session ended.
fn describe_disconnect(reason: &client::DisconnectReason<russh::Error>, config: &Config) -> String {
  match reason {
    client::DisconnectReason::ReceivedDisconnect(d) => {
      format!("server sent disconnect [{:?}] {}", d.reason_code, d.message)
    }
    client::DisconnectReason::Error(russh::Error::KeepaliveTimeout) => format!(
      "keepalive timeout, server silent for ~{}",
      human_duration(config.keepalive_interval * (u32::from(config.keepalive_threshold) + 1))
    ),
    client::DisconnectReason::Error(russh::Error::HUP) => "connection closed by the server".to_owned(),
    client::DisconnectReason::Error(russh::Error::IO(e)) => format!("I/O error: {e}"),
    client::DisconnectReason::Error(e) => e.to_string(),
  }
}

/// Owns the one live SSH session: connect (with backoff), publish it, wait until it
/// dies *for its own reasons*, repeat. See the module docs for why nothing about the
/// destinations being proxied is ever consulted here.
async fn connector_loop(config: Config, current: Arc<ArcSwapOption<HandleGeneration>>, changed: Arc<Notify>) {
  let backoff = ExponentialBuilder::new()
    .without_max_times()
    .with_min_delay(config.backoff_min_delay)
    .with_max_delay(config.backoff_max_delay)
    .with_factor(config.backoff_factor);
  // `client::Config` is not `Clone`, hence the closure.
  let make_ssh_config = |window_size: u32| {
    Arc::new(client::Config {
      keepalive_interval: if config.keepalive_interval.is_zero() {
        None
      } else {
        Some(config.keepalive_interval)
      },
      keepalive_max: config.keepalive_threshold.into(),
      preferred: config.preferred.clone(),
      window_size,
      maximum_packet_size: config.max_packet_size.unwrap_or(32 * 1024),
      ..Default::default()
    })
  };
  let window_size = config.window_size.unwrap_or(2 * 1024 * 1024);
  let ssh_config = make_ssh_config(window_size);
  // Same settings for the jump-host session, but a wider per-channel window (see
  // `BackoffContext::jump_ssh_config`).
  let jump_ssh_config = make_ssh_config(window_size.saturating_mul(4).max(8 * 1024 * 1024));
  let config = Arc::new(config);

  // A session that dies almost immediately after connecting (keepalive timeout,
  // protocol error, server dropping us, ...) means the network is still bad, not that
  // this particular reconnect attempt was unlucky. Without this, an unstable link
  // turns into a tight reconnect loop -- hammering the SSH server and flooding the log
  // every few seconds without ever actually recovering. `backon` already backs off
  // *failed connection attempts* (via `failure_throttle`); this backs off, and
  // throttles the logging for, *connections that succeeded but didn't last*, using
  // the same configured curve.
  let mut unstable_link_delay = config.backoff_min_delay;
  let mut quick_death_throttle = LogThrottle::new(config.log_repeat_interval);
  let mut channel_reject_bug_throttle = LogThrottle::new(config.log_repeat_interval);
  let mut session_nr: u64 = 0;

  loop {
    let mut ctx = BackoffContext {
      config: config.clone(),
      ssh_config: ssh_config.clone(),
      jump_ssh_config: jump_ssh_config.clone(),
      disconnected: Arc::new(SetOnce::<client::DisconnectReason<russh::Error>>::new()),
      failure_throttle: LogThrottle::new(config.log_repeat_interval),
    };
    let (_, result) = connect_attempt.retry(backoff).context(&mut ctx).await;
    let disconnected = ctx.disconnected;
    let Established { handle, remote, jump } = match result {
      Ok(established) => established,
      Err(_) => unreachable!("Backoff should be perpetual"),
    };
    let prior_connect_failures = ctx.failure_throttle.count();
    let prior_connect_failures_elapsed = ctx.failure_throttle.first_at().map(|t| t.elapsed());

    session_nr += 1;
    let (invalidated_tx, _) = watch::channel(SessionState::Alive);
    let generation = Arc::new(HandleGeneration {
      id: session_nr,
      handle,
      invalidated_tx,
    });
    current.store(Some(generation.clone()));
    changed.notify_waiters();

    // Whether *this* session will turn out to be another quick death isn't known yet,
    // but whether we're already in the middle of a string of them is -- use that as
    // the level for "we're back" too, so one connect/disconnect cycle during a storm
    // logs as a consistently quiet (or consistently visible) unit. Two independent
    // things can put us "in a storm": generic transport failures
    // (`quick_death_throttle`) and the known channel-reject-parse-bug
    // (`channel_reject_bug_throttle`), which bypasses `quick_death_throttle` entirely
    // -- so both have to be checked here.
    let in_storm =
      quick_death_throttle.count() >= ALWAYS_LOG_FIRST_N || channel_reject_bug_throttle.count() >= ALWAYS_LOG_FIRST_N;
    let after = match prior_connect_failures_elapsed {
      Some(elapsed) if prior_connect_failures > 0 => format!(
        " (after {prior_connect_failures} failed attempt{} over {})",
        if prior_connect_failures == 1 { "" } else { "s" },
        human_duration(elapsed)
      ),
      _ => String::new(),
    };
    let established_msg = format!("Established SSH session #{session_nr} with {remote}{after}; forwarding connections");
    if in_storm {
      log::debug!("{established_msg}");
    } else {
      log::info!("{established_msg}");
    }
    config.metrics.record_ssh_established();

    // Nothing but the session's own health ends this wait: the handler's
    // `disconnected` callback fires on keepalive timeout, I/O error, server
    // disconnect or protocol error. Proxy-side connect failures never reach it.
    //
    // With a jump host there are two sessions, and either one dying makes the other
    // useless (the real session runs inside a channel of the jump session; the jump
    // session exists only to carry it), so wait for whichever goes first.
    let established_at = Instant::now();
    let (disconnect_reason, jump_died_first) = match &jump {
      None => (disconnected.wait().await, false),
      Some(jump) => {
        tokio::select! {
          reason = disconnected.wait() => (reason, false),
          reason = jump.disconnected.wait() => (reason, true),
        }
      }
    };
    let lived = established_at.elapsed();
    config.metrics.record_ssh_lost();
    let is_channel_reject_bug = matches!(
      &disconnect_reason,
      client::DisconnectReason::Error(russh::Error::SshEncoding(_))
    );
    // Take the dead generation out of circulation, then let every ChannelConn (and
    // `Connector::connect`'s poisoning check) that subscribed to it find out on its
    // own, with the specific reason attached; no need to wait for them here.
    current.store(None);
    let _ = generation.invalidated_tx.send(if is_channel_reject_bug {
      SessionState::ChannelRejectParseBug
    } else {
      SessionState::Dead
    });

    // russh tears down the *entire session* when it can't parse a field inside a
    // per-channel message -- observed concretely for CHANNEL_OPEN_FAILURE, whose
    // "reason" text some servers (Win32-OpenSSH included) don't always send as valid
    // UTF-8. That's a business-level failure (this one forwarding request got
    // rejected) getting surfaced as a transport-level one (the whole session is dead)
    // -- a russh-internal coupling we can't undo from here.
    //
    // What we *can* fix on our side: not treating it like a real network problem. These
    // disconnects get their own throttle and a small fixed reconnect delay, and never
    // touch `quick_death_throttle` / `unstable_link_delay` -- so one destination that
    // needs a VPN nobody turned on can't be mistaken for the link being flaky.
    // `Connector::connect` additionally poisons the destination it was opening, so it
    // stops being able to take down session after session.
    if is_channel_reject_bug {
      match channel_reject_bug_throttle.record() {
        Some((count, elapsed)) => {
          let suffix = if count > 1 {
            format!(" ({count} times over {})", human_duration(elapsed))
          } else {
            String::new()
          };
          log::warn!(
            "SSH session #{session_nr} was torn down by russh because a forwarding request's rejection reason \
             from the SSH server wasn't valid UTF-8; reconnecting{suffix}. This is not link instability."
          );
        }
        None => log::debug!(
          "Forwarding-request-rejection parse failure again (#{}), reconnecting",
          channel_reject_bug_throttle.count()
        ),
      }
      tokio::time::sleep(CHANNEL_REJECT_BUG_RECONNECT_DELAY).await;
      continue;
    }

    let mut reason_text = if jump_died_first {
      format!(
        "SSH connection lost after {}: the jump host session ended: {}",
        human_duration(lived),
        describe_disconnect(disconnect_reason, &config)
      )
    } else {
      format!(
        "SSH connection lost after {}: {}",
        human_duration(lived),
        describe_disconnect(disconnect_reason, &config)
      )
    };
    // The real session runs inside a channel of the jump session, so when the jump
    // session goes at about the same time, all the real one saw was its transport
    // closing underneath it. Say what actually happened.
    if !jump_died_first && let Some(jump_reason) = jump.as_ref().and_then(|jump| jump.disconnected.get()) {
      reason_text.push_str(&format!(
        " (the jump host session had ended: {})",
        describe_disconnect(jump_reason, &config)
      ));
    }

    if lived >= MIN_HEALTHY_LIFETIME {
      // This session held up fine for a while; whatever ended it isn't evidence of an
      // ongoing problem, so it's always worth a visible line, and it shouldn't leave
      // the *next* cycle's storm detection or backoff inflated.
      log::error!("{reason_text}; reconnecting");
      quick_death_throttle.reset();
      unstable_link_delay = config.backoff_min_delay;
      continue;
    }

    // One line per quick death (this used to be an error line plus a warning line).
    match quick_death_throttle.record() {
      Some((count, elapsed)) => {
        let suffix = if count > 1 {
          format!(" ({count} quick disconnects over {})", human_duration(elapsed))
        } else {
          String::new()
        };
        log::error!(
          "{reason_text}{suffix}; link looks unstable, reconnecting in {}",
          human_duration(unstable_link_delay)
        );
      }
      None => log::debug!(
        "{reason_text} (quick disconnect #{}); reconnecting in {}",
        quick_death_throttle.count(),
        human_duration(unstable_link_delay)
      ),
    }
    tokio::time::sleep(unstable_link_delay).await;
    unstable_link_delay = unstable_link_delay
      .mul_f32(config.backoff_factor)
      .min(config.backoff_max_delay);
  }
}

impl Connector {
  pub async fn new(config: Config) -> Connector {
    let current = Arc::new(ArcSwapOption::from(None));
    let changed = Arc::new(Notify::new());
    let metrics = config.metrics.clone();
    let join = tokio::spawn(connector_loop(config, current.clone(), changed.clone()));
    let poisoned_destinations = Arc::new(Mutex::new(HashMap::<InetAddr, PoisonRecord>::new()));
    {
      let poisoned_destinations = poisoned_destinations.clone();
      metrics.set_poisoned_destinations_source(move || {
        let now = Instant::now();
        poisoned_destinations
          .lock()
          .unwrap()
          .values()
          .filter(|record| record.until > now)
          .count()
      });
    }
    Connector {
      current,
      changed,
      join,
      poisoned_destinations,
      pending_opens: Arc::new(PendingOpens::default()),
      metrics,
    }
  }

  /// Blocks `dst` -- a destination that has just been seen taking the whole session down
  /// -- from the tunnel for a cooldown that escalates each time it
  /// reoffends within `POISON_QUIET_RESET` of the last time (doubling, capped at
  /// `POISON_COOLDOWN_MAX`), or resets to `POISON_COOLDOWN_MIN` if it's been quiet
  /// longer than that. This is what lets a destination that recurs on *any* cadence
  /// -- once, or every few seconds, or (as observed in practice) every 5 minutes
  /// like clockwork -- eventually get a cooldown that outlasts its own recurrence
  /// interval, rather than a fixed cooldown it can just keep outlasting forever.
  fn poison_destination(&self, dst: &InetAddr, probe_token: Option<&Arc<()>>) {
    let mut poisoned = self.poisoned_destinations.lock().unwrap();
    let now = Instant::now();
    // Preserve the token only when this exact probe caused the re-poisoning. That
    // lets its eventual success clear the record, while an older concurrent request
    // cannot accidentally clear a newer failure's poison state.
    let owns_probe = poisoned
      .get(dst)
      .and_then(|record| record.probe_token.as_ref())
      .zip(probe_token)
      .is_some_and(|(current, expected)| Arc::ptr_eq(current, expected));
    let cooldown = next_poison_cooldown(
      poisoned.get(dst).map(|prev| (prev.cooldown, prev.last_poisoned_at)),
      now,
    );
    log::warn!(
      "{dst}: the SSH server's rejection reason for it wasn't valid UTF-8, which brought the whole SSH session down; \
       refusing it locally for {} to keep it from doing that again",
      human_duration(cooldown)
    );
    poisoned.insert(
      dst.clone(),
      PoisonRecord {
        until: now + cooldown,
        cooldown,
        last_poisoned_at: now,
        // The attempt that just failed and led here *was itself a probe* (either
        // the very first, unpoisoned attempt, or a later periodic one) -- record
        // it as such immediately. Leaving this `None` made every request that
        // happened to arrive right after this poisoning look "overdue" for a
        // probe of its own, letting a burst of near-simultaneous requests for a
        // chronically-bad destination each independently make a real attempt
        // (and each independently escalate the cooldown further) instead of the
        // first failure properly covering all of them.
        last_probe_at: Some(now),
        probe_token: if owns_probe { probe_token.cloned() } else { None },
      },
    );
    // The map only ever grows through this method, so pruning here is the only
    // pruning it needs -- without it, a long-running process that happens to see
    // many different one-off bad destinations over weeks/months would accumulate
    // an entry for every single one of them forever, even long after each one's
    // cooldown (and any realistic chance of it mattering again) has passed.
    poisoned.retain(|_, record| now.duration_since(record.last_poisoned_at) < POISON_QUIET_RESET);
    if poisoned.len() > MAX_POISONED_DESTINATIONS
      && let Some(oldest) = poisoned
        .iter()
        .min_by_key(|(_, record)| record.last_poisoned_at)
        .map(|(dst, _)| dst.clone())
    {
      poisoned.remove(&oldest);
    }
  }

  /// Checks whether `dst` is currently poisoned. Three outcomes:
  /// - `Ok(None)`: not poisoned (or the entry has fully expired) -- proceed as normal.
  /// - `Ok(Some(token))`: poisoned, but due for a periodic probe (see
  ///   `POISON_PROBE_INTERVAL`) -- proceed with a real attempt and hold this token
  ///   in a `PoisonProbeGuard` for cancellation-safe cleanup.
  /// - `Err(remaining)`: poisoned, not due for a probe yet (or another request is
  ///   already probing) -- reject locally without touching the tunnel.
  fn check_poison(&self, dst: &InetAddr) -> Result<Option<Arc<()>>, Duration> {
    let now = Instant::now();
    let mut poisoned = self.poisoned_destinations.lock().unwrap();
    let Some(record) = poisoned.get_mut(dst) else {
      return Ok(None);
    };
    if record.until <= now {
      // Expired naturally (e.g. nothing has asked for this destination since);
      // `poison_destination` will re-poison from scratch if it fails again.
      return Ok(None);
    }
    let remaining = record.until - now;
    // The probe window scales with *this cooldown's own length*, not a flat
    // timer: gating purely on "it's been a while since the last probe" turned out
    // to be no gate at all for a destination that's only ever requested every few
    // minutes -- by the time the next real request showed up, "a while" had
    // always passed, so every single request got treated as a fresh probe and the
    // destination kept tearing the session down on essentially every cycle
    // despite being "poisoned" continuously. Scaling to a fraction of the
    // cooldown means a destination that keeps reoffending and escalating still
    // spends most of *any* cooldown, however long it's grown, genuinely blocked.
    let probe_window = (record.cooldown / 10).max(POISON_PROBE_INTERVAL);
    let in_probe_window = remaining <= probe_window;
    let due_for_probe = record
      .last_probe_at
      .is_none_or(|last| now.duration_since(last) >= POISON_PROBE_INTERVAL);
    if in_probe_window && due_for_probe && record.probe_token.is_none() {
      let token = Arc::new(());
      record.probe_token = Some(token.clone());
      record.last_probe_at = Some(now);
      return Ok(Some(token));
    }
    Err(remaining)
  }
}

/// The pure escalation rule behind `Connector::poison_destination`, pulled out on
/// its own so it's directly unit-testable without spinning up a whole `Connector`
/// (which owns a background task and shared, `Arc`-wrapped state). `previous` is
/// this destination's last `(cooldown, last_poisoned_at)`, if it's been poisoned
/// before; `now` is when it's being poisoned again.
fn next_poison_cooldown(previous: Option<(Duration, Instant)>, now: Instant) -> Duration {
  match previous {
    Some((prev_cooldown, last_poisoned_at)) if now.duration_since(last_poisoned_at) < POISON_QUIET_RESET => {
      prev_cooldown.mul_f32(2.0).min(POISON_COOLDOWN_MAX)
    }
    _ => POISON_COOLDOWN_MIN,
  }
}

impl Drop for Connector {
  fn drop(&mut self) {
    self.join.abort();
  }
}

/// Waits (up to `deadline`) for a generation satisfying `is_ready` to be published.
/// The `Notified` future is explicitly enabled before the second state check: merely
/// constructing `Notify::notified()` does not register the waiter, so omitting
/// `enable()` leaves a lost-wakeup window with `notify_waiters()`.
async fn wait_for_generation<T>(
  current: &ArcSwapOption<T>,
  changed: &Notify,
  deadline: Instant,
  is_ready: impl Fn(&T) -> bool,
) -> Option<Arc<T>>
where
  T: Send + Sync + 'static,
{
  loop {
    if let Some(generation) = current.load_full()
      && is_ready(&generation)
    {
      return Some(generation);
    }

    let notified = changed.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    if let Some(generation) = current.load_full()
      && is_ready(&generation)
    {
      return Some(generation);
    }

    timeout_at(deadline, notified.as_mut()).await.ok()?;
  }
}

type ConnResult = Result<russh::Channel<russh::client::Msg>, russh::Error>;

impl connector::Connector for Connector {
  type Connection = ChannelConn;

  async fn connect(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeout: Duration,
  ) -> Result<Self::Connection, ConnectError> {
    let probe_guard = match self.check_poison(dst) {
      Ok(Some(token)) => Some(PoisonProbeGuard::new(
        self.poisoned_destinations.clone(),
        dst.clone(),
        token,
      )),
      Ok(None) => None,
      Err(remaining) => return Err(ConnectError::Blocked { remaining }),
    };

    let probe_token = probe_guard.as_ref().map(|guard| guard.token.clone());
    let result = self.connect_inner(dst, src, timeout, probe_token.as_ref()).await;

    // On cancellation, PoisonProbeGuard::drop releases the slot. On ordinary
    // completion, success clears the matching poison record and failure releases
    // the slot for a later probe. A stale guard cannot mutate a newer probe.
    if let Some(guard) = probe_guard {
      guard.complete(result.is_ok());
    }
    result
  }
}

impl Connector {
  async fn connect_inner(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeout: Duration,
    probe_token: Option<&Arc<()>>,
  ) -> Result<ChannelConn, ConnectError> {
    let started = Instant::now();
    let deadline = started + timeout;

    // Only one thing is retried here: *our own session dying mid-attempt*, in which
    // case the request is replayed once the replacement session is up (there's
    // nothing wrong with the destination, so the caller shouldn't see a failure).
    // Everything else -- the server refusing the destination, or not answering -- is
    // final for this request and is deliberately NOT treated as a sign that the SSH
    // session is unhealthy; see the module docs.
    let mut retried_once = false;
    let mut last_session_id = None;
    loop {
      let previous_session_id = last_session_id;
      let Some(generation) = wait_for_generation(&self.current, &self.changed, deadline, |generation| {
        generation.state() == SessionState::Alive
          && previous_session_id.is_none_or(|previous| generation.id != previous)
      })
      .await
      else {
        return Err(ConnectError::NoSession {
          waited: started.elapsed(),
        });
      };
      // Once an open attempt reports that its SSH session is gone, never issue
      // another open against that same generation. Wait for connector_loop to
      // publish a replacement; this bounds recovery traffic instead of repeatedly
      // spawning requests against a dead handle during the teardown window.
      last_session_id = Some(generation.id);

      let slot = self.pending_opens.acquire(dst)?;
      let admitted_at = Instant::now();
      let open_id = CHANNEL_OPEN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
      let trace = crate::trace::current().unwrap_or_else(crate::trace::TraceContext::new);
      let trace_id = trace.id;
      let trace_elapsed = trace.started_at.elapsed();
      let same_destination_in_flight = self.pending_opens.in_flight_for(dst);
      let connector_wait = admitted_at.duration_since(started);
      if connector_wait >= Duration::from_millis(500) {
        log::info!(
          "trace={trace_id} SSH channel-open #{open_id} admitted for {dst} on session #{} after connector_wait={}; request_elapsed={}; same-destination in-flight={same_destination_in_flight}",
          generation.id,
          human_duration(connector_wait),
          human_duration(trace_elapsed)
        );
      } else {
        log::debug!(
          "trace={trace_id} SSH channel-open #{open_id} admitted for {dst} on session #{}; connector_wait={}; request_elapsed={}; same-destination in-flight={same_destination_in_flight}",
          generation.id,
          human_duration(connector_wait),
          human_duration(trace_elapsed)
        );
      }
      match open_channel(
        &generation,
        slot,
        dst,
        src,
        deadline,
        OpenContext {
          proxy_started_at: started,
          admitted_at,
          open_id,
          trace_id,
          trace_started_at: trace.started_at,
          metrics: self.metrics.clone(),
        },
      )
      .await
      {
        Ok(channel) => {
          return Ok(ChannelConn::new(
            generation.subscribe_invalidated(),
            channel,
            Some(self.metrics.clone()),
          ));
        }
        Err(OpenError::Rejected(reason)) => return Err(ConnectError::Rejected { reason }),
        Err(OpenError::TaskFailed(detail)) => {
          log::error!("trace={trace_id} SSH channel-open #{open_id} background task failed for {dst}: {detail}");
          return Err(ConnectError::SessionLost { detail });
        }
        Err(OpenError::Timeout) => {
          self.metrics.record_ssh_channel_open_timed_out();
          self.pending_opens.mark_timed_out(dst);
          log::debug!(
            "trace={} SSH channel-open #{open_id} to {dst} timed out after {}; SSH session #{} is still up, not reconnecting",
            trace_id,
            human_duration(started.elapsed()),
            generation.id
          );
          return Err(ConnectError::OpenTimeout {
            waited: started.elapsed(),
          });
        }
        Err(OpenError::SessionGone(detail)) => {
          if generation.state() == SessionState::ChannelRejectParseBug {
            // Confirmed, not guessed: this generation died specifically because a
            // channel-open response couldn't be parsed. It's still not certain *this*
            // request was the one that triggered it, but it's the prime suspect, and
            // the cost of being wrong (skipping the tunnel for one destination for a
            // while) is far smaller than the cost of being right and not poisoning it
            // (another session-wide teardown).
            self.poison_destination(dst, probe_token);
            if retried_once {
              log::warn!("trace={trace_id} {dst} triggered a second SSH session teardown in a row; giving up");
              return Err(ConnectError::SessionLost { detail });
            }
          }
          if Instant::now() >= deadline {
            return Err(ConnectError::SessionLost { detail });
          }
          retried_once = true;
          log::debug!(
            "trace={trace_id} SSH session #{} died while opening {dst} ({detail}); retrying on the next session",
            generation.id
          );
        }
      }
    }
  }
}

/// How a single `direct-tcpip` channel-open attempt failed.
enum OpenError {
  /// The SSH server answered and refused (human-readable reason).
  Rejected(String),
  /// No answer before the deadline. The session may be perfectly healthy.
  Timeout,
  /// The detached task ended without delivering its result. This is not proof that
  /// the SSH session itself died, so do not wait for a replacement generation.
  TaskFailed(String),
  /// Our own session went away under the request (retryable on a new session).
  SessionGone(String),
}

/// Keeps the channel-open in-flight metric balanced even if the detached task
/// unwinds or is cancelled before russh returns a response.
struct ChannelOpenMetricGuard {
  metrics: Arc<crate::metrics::Metrics>,
  started_at: Instant,
  finished: bool,
}

impl ChannelOpenMetricGuard {
  fn new(metrics: Arc<crate::metrics::Metrics>) -> Self {
    metrics.record_ssh_channel_open_started();
    Self {
      metrics,
      started_at: Instant::now(),
      finished: false,
    }
  }

  fn finish(&mut self, elapsed: Duration, outcome: ChannelOpenOutcome) {
    if self.finished {
      return;
    }
    self.metrics.record_ssh_channel_open_finished(elapsed, outcome);
    self.finished = true;
  }
}

impl Drop for ChannelOpenMetricGuard {
  fn drop(&mut self) {
    if !self.finished {
      self
        .metrics
        .record_ssh_channel_open_finished(self.started_at.elapsed(), ChannelOpenOutcome::Error);
    }
  }
}

struct OpenContext {
  proxy_started_at: Instant,
  admitted_at: Instant,
  open_id: u64,
  trace_id: u64,
  trace_started_at: std::time::Instant,
  metrics: Arc<crate::metrics::Metrics>,
}

/// Opens a `direct-tcpip` channel on `generation`'s SSH session, spawned onto its own
/// task so that if we give up waiting (timeout, or the caller drops this future), the
/// open request still runs to completion and we can close whatever channel it
/// eventually produces instead of leaking it.
async fn open_channel(
  generation: &Arc<HandleGeneration>,
  slot: OpenSlot,
  dst: &InetAddr,
  src: &SocketAddr,
  deadline: Instant,
  context: OpenContext,
) -> Result<russh::Channel<russh::client::Msg>, OpenError> {
  // `Handle` itself isn't `Clone`, so we clone the surrounding `Arc<HandleGeneration>`
  // and call through that instead.
  let generation = generation.clone();
  let dst = dst.clone();
  let src = *src;
  let (tx, rx) = tokio::sync::oneshot::channel::<ConnResult>();
  tokio::spawn(async move {
    let slot = slot; // released only once the server has answered (or the session died)
    let submitted_at = Instant::now();
    let mut metric_guard = ChannelOpenMetricGuard::new(context.metrics.clone());
    log::debug!(
      "trace={} SSH channel-open #{} submitted for {dst} on session #{}; admission_to_submit={} connector_elapsed={} request_elapsed={}; same-destination in-flight={}",
      context.trace_id,
      context.open_id,
      generation.id,
      human_duration(submitted_at.duration_since(context.admitted_at)),
      human_duration(submitted_at.duration_since(context.proxy_started_at)),
      human_duration(context.trace_started_at.elapsed()),
      slot.pending.in_flight_for(&slot.dst)
    );
    let result = generation
      .handle
      .channel_open_direct_tcpip_with_diagnostics(
        dst.host.to_string(),
        dst.port.into(),
        src.ip().to_string(),
        src.port().into(),
        format!("trace-{}-open-{}", context.trace_id, context.open_id),
      )
      .await;
    let open_elapsed = submitted_at.elapsed();
    let (result_label, outcome) = match &result {
      Ok(_) => ("confirmed", ChannelOpenOutcome::Confirmed),
      Err(russh::Error::ChannelOpenFailure(_)) => ("rejected", ChannelOpenOutcome::Rejected),
      Err(_) => ("transport-error", ChannelOpenOutcome::Error),
    };
    metric_guard.finish(open_elapsed, outcome);
    let log_slow_open = open_elapsed >= Duration::from_millis(500) || !matches!(outcome, ChannelOpenOutcome::Confirmed);
    if log_slow_open {
      log::info!(
        "trace={} SSH channel-open #{} {result_label} for {dst} on session #{}; russh_round_trip={} connector_total={} request_total={}",
        context.trace_id,
        context.open_id,
        generation.id,
        human_duration(open_elapsed),
        human_duration(context.proxy_started_at.elapsed()),
        human_duration(context.trace_started_at.elapsed())
      );
    } else {
      log::debug!(
        "trace={} SSH channel-open #{} confirmed for {dst} on session #{} in {}",
        context.trace_id,
        context.open_id,
        generation.id,
        human_duration(open_elapsed)
      );
    }
    if matches!(&result, Ok(_) | Err(russh::Error::ChannelOpenFailure(_))) {
      // The server did answer (open or refusal), however late: the destination is
      // not stuck any more.
      slot.pending.mark_answered(&slot.dst);
    }
    if let Err(result) = tx.send(result) {
      context.metrics.record_ssh_channel_open_late_response();
      if let Ok(channel) = result {
        log::info!(
          "trace={} SSH channel-open #{} for {} was confirmed late after {}; nobody was waiting any more; closing orphan channel",
          context.trace_id,
          context.open_id,
          slot.dst,
          human_duration(submitted_at.elapsed())
        );
        let _ = channel.close().await;
      } else {
        log::info!(
          "trace={} SSH channel-open #{} for {} received a late rejection/error after caller cancellation/timeout ({})",
          context.trace_id,
          context.open_id,
          slot.dst,
          human_duration(submitted_at.elapsed())
        );
      }
    }
  });

  match timeout_at(deadline, rx).await {
    Err(_) => Err(OpenError::Timeout),
    Ok(Err(_)) => Err(OpenError::TaskFailed(
      "background channel-open task ended without a result (panic or cancellation)".to_owned(),
    )),
    Ok(Ok(result)) => result.map_err(classify_channel_open_error),
  }
}

/// `russh::Error::ChannelOpenFailure` means the *SSH server* refused the request on
/// behalf of the destination -- retrying against a different SSH session wouldn't
/// change that. Every other error here (`Disconnect`, `HUP`, `SendError`, the various
/// `*Timeout` variants, a broken `IO`, ...) means *our own session* died out from
/// under this specific attempt, which a fresh session might well fix.
fn classify_channel_open_error(e: russh::Error) -> OpenError {
  match e {
    russh::Error::ChannelOpenFailure(failure) => OpenError::Rejected(describe_open_failure(&failure)),
    russh::Error::SendError => OpenError::SessionGone("session closed".to_owned()),
    e => OpenError::SessionGone(e.to_string()),
  }
}

/// Plain-language version of the RFC 4254 §7.2 reason codes, including what usually
/// causes each one -- `ConnectFailed` in particular is what the server reports for
/// every kind of "couldn't reach it" (refused, no route, DNS failure, ...).
fn describe_open_failure(failure: &russh::ChannelOpenFailure) -> String {
  use russh::ChannelOpenFailure as F;
  match failure {
    F::ConnectFailed => "destination unreachable or refusing connections (connect failed)".to_owned(),
    F::AdministrativelyProhibited => {
      "forwarding prohibited by the SSH server (check AllowTcpForwarding / PermitOpen)".to_owned()
    }
    F::ResourceShortage => "SSH server is out of resources (too many channels / connections)".to_owned(),
    F::UnknownChannelType => "SSH server does not support direct-tcpip forwarding".to_owned(),
    F::Other { code, reason } => format!("rejected with code {code}: {reason}"),
  }
}

#[self_referencing]
struct ChannelReader {
  channel: ChannelReadHalf,
  #[borrows(mut channel)]
  #[covariant]
  reader: Pin<Box<dyn AsyncRead + Send + 'this>>,
}

#[self_referencing]
struct ChannelCloser {
  write_half: ChannelWriteHalf<russh::client::Msg>,
  #[borrows(mut write_half)]
  #[covariant]
  future: Pin<Box<dyn Future<Output = Result<(), russh::Error>> + Send + 'this>>,
}

impl Future for ChannelCloser {
  type Output = Result<(), russh::Error>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.with_future_mut(|future| future.as_mut().poll(cx))
  }
}

pub struct ChannelConn {
  invalidated_rx: watch::Receiver<SessionState>,
  reader: ChannelReader,
  closer: Option<ChannelCloser>,
  writer: Pin<Box<dyn AsyncWrite + Send>>,
  /// Where to account the payload bytes passing through (sent / received).
  metrics: Option<Arc<crate::metrics::Metrics>>,
}

impl ChannelConn {
  fn new(
    invalidated_rx: watch::Receiver<SessionState>,
    channel: russh::Channel<russh::client::Msg>,
    metrics: Option<Arc<crate::metrics::Metrics>>,
  ) -> ChannelConn {
    let (read_half, write_half) = channel.split();
    let writer = Box::pin(write_half.make_writer());
    ChannelConn {
      invalidated_rx,
      reader: ChannelReaderBuilder {
        channel: read_half,
        reader_builder: |channel: &mut ChannelReadHalf| Box::pin(channel.make_reader()),
      }
      .build(),
      closer: Option::Some(
        ChannelCloserBuilder {
          write_half,
          future_builder: |write_half: &mut ChannelWriteHalf<russh::client::Msg>| Box::pin(write_half.close()),
        }
        .build(),
      ),
      writer,
      metrics,
    }
  }

  /// Non-blocking check: has this connection's SSH session already been marked dead?
  fn already_invalidated(&self) -> bool {
    *self.invalidated_rx.borrow() != SessionState::Alive
  }

  /// Polls (without storing anything across calls) whether the underlying SSH
  /// session has *just now* become invalid. Because `watch::Receiver::changed()`
  /// borrows `&mut self`, we build and poll it fresh on the stack every call via
  /// `std::pin::pin!` instead of keeping a self-referential future around --
  /// `changed()` still registers our waker with the channel before returning
  /// `Pending`, so we get woken up the moment `invalidated_tx.send(..)` fires.
  fn check_invalidated(&mut self) -> io::Result<()> {
    if self.already_invalidated() {
      return Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        connector::SshSessionInvalidated,
      ));
    }
    Ok(())
  }

  /// Registers `cx`'s waker to be woken when the session is invalidated. Only needed
  /// when the operation about to be returned is `Pending` (otherwise the caller is
  /// polled again anyway), which keeps this off the hot path of a busy transfer.
  fn watch_invalidated(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
    let mut changed = std::pin::pin!(self.invalidated_rx.changed());
    match changed.as_mut().poll(cx) {
      Poll::Ready(_) => Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        connector::SshSessionInvalidated,
      )),
      Poll::Pending => Ok(()),
    }
  }
}

impl Drop for ChannelConn {
  fn drop(&mut self) {
    if let Some(closer) = self.closer.take()
      && let Ok(runtime) = tokio::runtime::Handle::try_current()
    {
      runtime.spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(3), closer).await;
      });
    }
  }
}

impl AsyncClose for ChannelConn {
  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    if conn.already_invalidated() {
      conn.closer = Option::None;
      return Poll::Ready(Result::Ok(()));
    }
    let result = if let Some(closer) = &mut conn.closer {
      ready!(closer.with_future_mut(|future| future.as_mut().poll(cx)))
    } else {
      return Poll::Ready(Ok(()));
    };
    conn.closer = Option::None;
    Poll::Ready(result.map_err(io::Error::other))
  }
}

impl AsyncRead for ChannelConn {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    let before = buf.filled().len();
    match conn.reader.with_reader_mut(|reader| reader.as_mut().poll_read(cx, buf)) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => {
        if let (Poll::Ready(Ok(())), Some(metrics)) = (&ready, &conn.metrics) {
          metrics.record_rx(buf.filled().len() - before);
        }
        ready
      }
    }
  }
}

impl AsyncWrite for ChannelConn {
  fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize, io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_write(cx, buf) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => {
        if let (Poll::Ready(Ok(n)), Some(metrics)) = (&ready, &conn.metrics) {
          metrics.record_tx(*n);
        }
        ready
      }
    }
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_flush(cx) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated()?;
    match conn.writer.as_mut().poll_shutdown(cx) {
      Poll::Pending => conn
        .watch_invalidated(cx)
        .map_or_else(|e| Poll::Ready(Err(e)), |()| Poll::Pending),
      ready => ready,
    }
  }
}

#[cfg(test)]
mod poison_cooldown_tests {
  use super::*;

  #[test]
  fn first_offense_gets_the_minimum_cooldown() {
    assert_eq!(next_poison_cooldown(None, Instant::now()), POISON_COOLDOWN_MIN);
  }

  #[test]
  fn reoffending_soon_after_escalates() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + Duration::from_secs(1);
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MIN, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MIN.mul_f32(2.0));
  }

  #[test]
  fn escalation_is_capped() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + Duration::from_secs(1);
    // Already at the ceiling -- reoffending again must not exceed it.
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MAX, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MAX);
  }

  #[test]
  fn a_recurring_offender_eventually_exceeds_any_fixed_recurrence_interval() {
    // Simulates exactly the reported scenario: a destination that gets requested
    // like clockwork every 5 minutes, forever. A flat cooldown shorter than that
    // never suppresses it; escalation must eventually catch up and overtake it.
    let recurrence_interval = Duration::from_secs(5 * 60);
    let mut last_poisoned_at = Instant::now();
    let mut cooldown = next_poison_cooldown(None, last_poisoned_at);
    for _ in 0..20 {
      if cooldown >= recurrence_interval {
        return; // caught up -- this offender would now be poisoned continuously.
      }
      let now = last_poisoned_at + recurrence_interval;
      cooldown = next_poison_cooldown(Some((cooldown, last_poisoned_at)), now);
      last_poisoned_at = now;
    }
    panic!("cooldown never caught up to a fixed {recurrence_interval:?} recurrence interval");
  }

  #[test]
  fn going_quiet_for_a_long_time_resets_back_to_the_minimum() {
    let last_poisoned_at = Instant::now();
    let now = last_poisoned_at + POISON_QUIET_RESET + Duration::from_secs(1);
    let next = next_poison_cooldown(Some((POISON_COOLDOWN_MAX, last_poisoned_at)), now);
    assert_eq!(next, POISON_COOLDOWN_MIN);
  }
}

#[cfg(test)]
mod open_error_tests {
  use super::*;

  #[test]
  fn a_server_refusal_is_final_not_a_session_failure() {
    let err = classify_channel_open_error(russh::Error::ChannelOpenFailure(
      russh::ChannelOpenFailure::ConnectFailed,
    ));
    match err {
      OpenError::Rejected(reason) => assert!(reason.contains("unreachable"), "{reason}"),
      _ => panic!("ConnectFailed must be reported as a rejection, never as a lost session"),
    }
  }

  #[test]
  fn transport_errors_mean_the_session_is_gone_and_are_retryable() {
    for e in [russh::Error::SendError, russh::Error::Disconnect, russh::Error::HUP] {
      assert!(matches!(classify_channel_open_error(e), OpenError::SessionGone(_)));
    }
  }

  #[test]
  fn every_rejection_reason_has_a_plain_language_description() {
    use russh::ChannelOpenFailure as F;
    for failure in [
      F::ConnectFailed,
      F::AdministrativelyProhibited,
      F::ResourceShortage,
      F::UnknownChannelType,
      F::Other {
        code: 99,
        reason: "x".into(),
      },
    ] {
      assert!(!describe_open_failure(&failure).is_empty());
    }
  }
}

#[cfg(test)]
mod channel_open_metric_guard_tests {
  use super::*;

  #[test]
  fn dropping_unfinished_guard_balances_in_flight_as_error() {
    let metrics = crate::metrics::Metrics::new();
    {
      let _guard = ChannelOpenMetricGuard::new(metrics.clone());
    }
    let rendered = metrics.render();
    assert!(rendered.contains("sshproxy_ssh_channel_open_in_flight 0"), "{rendered}");
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_errors_total 1"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_duration_seconds_count 1"),
      "{rendered}"
    );
  }

  #[test]
  fn completing_guard_records_once_and_drop_does_not_double_count() {
    let metrics = crate::metrics::Metrics::new();
    {
      let mut guard = ChannelOpenMetricGuard::new(metrics.clone());
      guard.finish(Duration::from_millis(7), ChannelOpenOutcome::Confirmed);
    }
    let rendered = metrics.render();
    assert!(rendered.contains("sshproxy_ssh_channel_open_in_flight 0"), "{rendered}");
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_confirmed_total 1"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_errors_total 0"),
      "{rendered}"
    );
    assert!(
      rendered.contains("sshproxy_ssh_channel_open_duration_seconds_count 1"),
      "{rendered}"
    );
  }
}

#[cfg(test)]
mod pending_open_tests {
  use super::*;
  use crate::inet_addr::HostAddr;

  fn dst(name: &str) -> InetAddr {
    InetAddr {
      host: HostAddr::Name(name.to_owned()),
      port: 443,
    }
  }

  #[test]
  fn healthy_destinations_are_never_limited() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let slots: Vec<_> = (0..20).map(|_| pending.acquire(&a).expect("allowed")).collect();
    drop(slots);
    assert!(pending.state.lock().unwrap().map.is_empty());
  }

  #[test]
  fn outstanding_open_requests_allow_2048_burst_and_remain_globally_bounded() {
    let pending = Arc::new(PendingOpens::default());
    let mut slots = Vec::new();
    for index in 0..MAX_PENDING_OPEN_REQUESTS {
      let dst = dst(&format!("host-{index}.example"));
      slots.push(pending.acquire(&dst).expect("capacity should remain available"));
    }
    assert_eq!(pending.state.lock().unwrap().total_in_flight, MAX_PENDING_OPEN_REQUESTS);
    assert!(matches!(
      pending.acquire(&dst("one-more.example")),
      Err(ConnectError::CapacityExceeded {
        max_pending: MAX_PENDING_OPEN_REQUESTS
      })
    ));
    slots.pop();
    assert!(pending.acquire(&dst("one-more.example")).is_ok());
  }

  #[test]
  fn a_timed_out_destination_gets_one_probe_at_a_time_until_the_server_answers() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let first = pending.acquire(&a).unwrap();
    pending.mark_timed_out(&a);
    assert_eq!(pending.acquire(&a).err(), Some(ConnectError::Suspended));
    // Other destinations are unaffected.
    assert!(pending.acquire(&dst("b.example")).is_ok());
    pending.mark_answered(&a);
    let second = pending.acquire(&a).expect("answered, so allowed again");
    drop((first, second));
  }

  #[test]
  fn one_late_answer_does_not_unblock_other_timed_out_opens() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let first = pending.acquire(&a).unwrap();
    let second = pending.acquire(&a).unwrap();

    pending.mark_timed_out(&a);
    assert_eq!(pending.acquire(&a).err(), Some(ConnectError::Suspended));

    // The first remote connect completes, but the second is still outstanding.
    pending.mark_answered(&a);
    drop(first);
    assert_eq!(pending.acquire(&a).err(), Some(ConnectError::Suspended));

    // Only the final outstanding open's answer releases the destination.
    pending.mark_answered(&a);
    drop(second);
    assert!(pending.acquire(&a).is_ok());
  }

  #[test]
  fn an_unanswered_request_that_ends_without_an_answer_frees_the_destination() {
    let pending = Arc::new(PendingOpens::default());
    let a = dst("a.example");
    let slot = pending.acquire(&a).unwrap();
    pending.mark_timed_out(&a);
    drop(slot); // e.g. the SSH session died: nothing is pending any more
    assert!(pending.acquire(&a).is_ok());
  }
}

#[cfg(test)]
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

#[cfg(test)]
mod poison_probe_guard_tests {
  use super::*;
  use crate::inet_addr::HostAddr;

  fn destination() -> InetAddr {
    InetAddr {
      host: HostAddr::Name("recovering.example".to_owned()),
      port: 443,
    }
  }

  fn record(token: Option<Arc<()>>) -> PoisonRecord {
    let now = Instant::now();
    PoisonRecord {
      until: now + POISON_COOLDOWN_MIN,
      cooldown: POISON_COOLDOWN_MIN,
      last_poisoned_at: now,
      last_probe_at: Some(now),
      probe_token: token,
    }
  }

  #[test]
  fn cancellation_releases_the_probe_slot() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    drop(PoisonProbeGuard::new(destinations.clone(), dst.clone(), token));

    let state = destinations.lock().unwrap();
    let record = state.get(&dst).expect("poison record must remain");
    assert!(record.probe_token.is_none(), "cancelled probe must release its slot");
  }

  #[test]
  fn successful_probe_clears_only_its_poison_record() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    PoisonProbeGuard::new(destinations.clone(), dst.clone(), token).complete(true);

    assert!(!destinations.lock().unwrap().contains_key(&dst));
  }

  #[test]
  fn failed_probe_releases_slot_but_keeps_cooldown() {
    let dst = destination();
    let token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(dst.clone(), record(Some(token.clone())))])));

    PoisonProbeGuard::new(destinations.clone(), dst.clone(), token).complete(false);

    let state = destinations.lock().unwrap();
    let record = state.get(&dst).expect("failed probe must keep poison record");
    assert!(record.probe_token.is_none());
    assert!(record.until > Instant::now());
  }

  #[test]
  fn cancelled_old_probe_cannot_release_a_newer_probe_slot() {
    let dst = destination();
    let old_token = Arc::new(());
    let new_token = Arc::new(());
    let destinations = Arc::new(Mutex::new(HashMap::from([(
      dst.clone(),
      record(Some(old_token.clone())),
    )])));
    let old_guard = PoisonProbeGuard::new(destinations.clone(), dst.clone(), old_token);

    // A concurrent re-poisoning/re-probe replaces the record's identity. The old
    // future may be cancelled later, but must not unlock the newer probe.
    destinations
      .lock()
      .unwrap()
      .insert(dst.clone(), record(Some(new_token.clone())));
    drop(old_guard);

    let state = destinations.lock().unwrap();
    let current = state.get(&dst).expect("replacement poison record must remain");
    assert!(
      current
        .probe_token
        .as_ref()
        .is_some_and(|token| Arc::ptr_eq(token, &new_token))
    );
  }
}

#[cfg(test)]
mod generation_wait_tests {
  use super::*;

  #[tokio::test]
  async fn waits_for_a_replacement_instead_of_returning_the_dead_generation() {
    let current = Arc::new(ArcSwapOption::from(Some(Arc::new(7_u64))));
    let changed = Arc::new(Notify::new());
    let publisher = current.clone();
    let notifier = changed.clone();
    tokio::spawn(async move {
      tokio::task::yield_now().await;
      publisher.store(Some(Arc::new(8)));
      notifier.notify_waiters();
    });

    let generation = wait_for_generation(&current, &changed, Instant::now() + Duration::from_secs(1), |id| {
      *id != 7
    })
    .await
    .expect("replacement session should be published");
    assert_eq!(*generation, 8);
  }

  #[tokio::test]
  async fn does_not_miss_a_notify_waiters_wakeup() {
    // Exercise the publish/notify race repeatedly. The waiter must either observe
    // the new value in its second check or already be registered for the wakeup.
    for value in 1..=100_u64 {
      let current = Arc::new(ArcSwapOption::from(Some(Arc::new(0_u64))));
      let changed = Arc::new(Notify::new());
      let publisher = current.clone();
      let notifier = changed.clone();
      tokio::spawn(async move {
        publisher.store(Some(Arc::new(value)));
        notifier.notify_waiters();
      });

      let generation = tokio::time::timeout(
        Duration::from_secs(1),
        wait_for_generation(&current, &changed, Instant::now() + Duration::from_secs(1), |id| {
          *id != 0
        }),
      )
      .await
      .expect("generation wait must not hang after publication")
      .expect("generation must be published");
      assert_eq!(*generation, value);
    }
  }

  #[tokio::test]
  async fn times_out_when_only_the_previous_generation_remains() {
    let current = ArcSwapOption::from(Some(Arc::new(3_u64)));
    let changed = Notify::new();
    let result = wait_for_generation(&current, &changed, Instant::now() + Duration::from_millis(5), |id| {
      *id != 3
    })
    .await;
    assert!(result.is_none());
  }
}
