//! SSH endpoint, jump-host, reconnect, keepalive, health and transport tuning schema.

use super::duration::{
  deserialize_duration, deserialize_duration_opt, deserialize_ssh_packet_size, deserialize_ssh_window_size,
};
use crate::inet_addr::{InetAddr, InetAddrOptPort};
use serde::{Deserialize, Deserializer, de::Error as DeError};
use std::{path::PathBuf, str::FromStr, time::Duration};

fn deserialize_ssh_backoff_factor<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f32, D::Error> {
  let value = f32::deserialize(deserializer)?;
  if !value.is_finite() || value <= 1.0 {
    return Err(D::Error::custom("Backoff factor must be finite and >1.0"));
  }
  Ok(value)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SshBackoffConfigRaw {
  #[serde(deserialize_with = "deserialize_duration")]
  min_delay: Duration,
  #[serde(deserialize_with = "deserialize_duration")]
  max_delay: Duration,
  #[serde(deserialize_with = "deserialize_ssh_backoff_factor")]
  factor: f32,
}

pub struct SshBackoffConfig {
  pub min_delay: Duration,
  pub max_delay: Duration,
  pub factor: f32,
}

impl<'de> Deserialize<'de> for SshBackoffConfig {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let raw = SshBackoffConfigRaw::deserialize(deserializer)?;
    if raw.min_delay.is_zero() {
      return Err(D::Error::custom("Backoff min_delay must be greater than zero"));
    }
    if raw.max_delay < raw.min_delay {
      return Err(D::Error::custom(
        "Backoff max_delay must be greater than or equal to min_delay",
      ));
    }
    if raw.max_delay > Duration::from_mins(15) {
      return Err(D::Error::custom("Backoff max_delay must not exceed 15m"));
    }
    Ok(Self {
      min_delay: raw.min_delay,
      max_delay: raw.max_delay,
      factor: raw.factor,
    })
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SshKeepaliveConfigRaw {
  #[serde(deserialize_with = "deserialize_duration")]
  interval: Duration,
  threshold: u16,
}

pub struct SshKeepaliveConfig {
  pub interval: Duration,
  pub threshold: u16,
}

pub const DEFAULT_SSH_BACKOFF_MIN_DELAY: Duration = Duration::from_secs(1);
pub const DEFAULT_SSH_BACKOFF_MAX_DELAY: Duration = Duration::from_secs(10);
pub const DEFAULT_SSH_BACKOFF_FACTOR: f32 = 2.0;
pub const DEFAULT_SSH_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_SSH_KEEPALIVE_THRESHOLD: u16 = 3;
pub const DEFAULT_SSH_LOG_REPEAT_INTERVAL: Duration = Duration::from_secs(60);
pub const DEFAULT_SSH_WINDOW_SIZE: u32 = 2 * 1024 * 1024;
pub const DEFAULT_SSH_MAX_PACKET_SIZE: u32 = 32 * 1024;
pub const DEFAULT_SSH_HEALTH_INTERVAL: Duration = Duration::from_secs(15);
pub const DEFAULT_SSH_HEALTH_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SshHealthConfigRaw {
  /// Stable TCP service reachable only through the VPN / private network behind the SSH server.
  probe: String,
  #[serde(default, deserialize_with = "deserialize_duration_opt")]
  interval: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_duration_opt")]
  timeout: Option<Duration>,
  #[serde(default)]
  failure_threshold: Option<u16>,
}

#[derive(Deserialize)]
#[serde(try_from = "SshHealthConfigRaw")]
pub struct SshHealthConfig {
  pub probe: InetAddr,
  pub interval: Duration,
  pub timeout: Duration,
  pub failure_threshold: u16,
}

impl TryFrom<SshHealthConfigRaw> for SshHealthConfig {
  type Error = String;
  fn try_from(raw: SshHealthConfigRaw) -> Result<Self, Self::Error> {
    let interval = raw.interval.unwrap_or(DEFAULT_SSH_HEALTH_INTERVAL);
    let timeout = raw.timeout.unwrap_or(DEFAULT_SSH_HEALTH_TIMEOUT);
    let failure_threshold = raw.failure_threshold.unwrap_or(3);
    if interval < Duration::from_secs(2) || interval > Duration::from_mins(10) {
      return Err("SSH health interval must be between 2s and 10m".into());
    }
    if timeout.is_zero() || timeout > interval {
      return Err("SSH health timeout must be greater than zero and no greater than interval".into());
    }
    if !(1..=10).contains(&failure_threshold) {
      return Err("SSH health failure_threshold must be between 1 and 10".into());
    }
    let probe = InetAddr::from_str(&raw.probe).map_err(|e| format!("invalid SSH health probe address: {e}"))?;
    if probe.port == 0 {
      return Err("SSH health probe port must be greater than zero".into());
    }
    Ok(Self {
      probe,
      interval,
      timeout,
      failure_threshold,
    })
  }
}

#[derive(Clone)]
pub struct ResolvedSshHealthConfig {
  pub probe: InetAddr,
  pub interval: Duration,
  pub timeout: Duration,
  pub failure_threshold: u16,
}

#[derive(Clone)]
pub struct ResolvedSshTuning {
  pub backoff_min_delay: Duration,
  pub backoff_max_delay: Duration,
  pub backoff_factor: f32,
  pub keepalive_interval: Duration,
  pub keepalive_threshold: u16,
  pub log_repeat_interval: Duration,
  pub window_size: u32,
  pub max_packet_size: u32,
  pub health: Option<ResolvedSshHealthConfig>,
}

impl SshConfig {
  pub fn resolve_tuning(&self) -> ResolvedSshTuning {
    let backoff = self.backoff.as_ref();
    let keepalive = self.keepalive.as_ref();
    ResolvedSshTuning {
      backoff_min_delay: backoff.map_or(DEFAULT_SSH_BACKOFF_MIN_DELAY, |value| value.min_delay),
      backoff_max_delay: backoff.map_or(DEFAULT_SSH_BACKOFF_MAX_DELAY, |value| value.max_delay),
      backoff_factor: backoff.map_or(DEFAULT_SSH_BACKOFF_FACTOR, |value| value.factor),
      keepalive_interval: keepalive.map_or(DEFAULT_SSH_KEEPALIVE_INTERVAL, |value| value.interval),
      keepalive_threshold: keepalive.map_or(DEFAULT_SSH_KEEPALIVE_THRESHOLD, |value| value.threshold),
      log_repeat_interval: self.log_repeat_interval.unwrap_or(DEFAULT_SSH_LOG_REPEAT_INTERVAL),
      window_size: self.window_size.unwrap_or(DEFAULT_SSH_WINDOW_SIZE),
      max_packet_size: self.max_packet_size.unwrap_or(DEFAULT_SSH_MAX_PACKET_SIZE),
      health: self.health.as_ref().map(|health| ResolvedSshHealthConfig {
        probe: health.probe.clone(),
        interval: health.interval,
        timeout: health.timeout,
        failure_threshold: health.failure_threshold,
      }),
    }
  }
}

impl<'de> Deserialize<'de> for SshKeepaliveConfig {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let raw = SshKeepaliveConfigRaw::deserialize(deserializer)?;
    if raw.interval.is_zero() || raw.interval > Duration::from_mins(5) {
      return Err(D::Error::custom(
        "Keepalive interval must be greater than zero and no more than 5m",
      ));
    }
    if raw.threshold == 0 || raw.threshold > 10 {
      return Err(D::Error::custom("Keepalive threshold must be between 1 and 10"));
    }
    Ok(Self {
      interval: raw.interval,
      threshold: raw.threshold,
    })
  }
}

use super::paths::{
  deserialize_expanded_path, deserialize_expanded_path_opt, deserialize_nonempty_string,
  deserialize_nonempty_string_opt,
};

/// The jump host of `ssh.jump`. `user` and `identity_file` fall back to the ones in
/// `ssh` when omitted, so a single key authorised on both hosts needs no repetition.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SshJumpConfig {
  #[serde(default, deserialize_with = "deserialize_nonempty_string_opt")]
  pub user: Option<String>,
  #[serde(default, deserialize_with = "deserialize_expanded_path_opt")]
  pub identity_file: Option<PathBuf>,
  #[serde(rename = "server")]
  pub server_addr: InetAddrOptPort,
  #[serde(deserialize_with = "deserialize_expanded_path")]
  pub server_public_key_file: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SshConfig {
  #[serde(deserialize_with = "deserialize_nonempty_string")]
  pub user: String,
  #[serde(deserialize_with = "deserialize_expanded_path")]
  pub identity_file: PathBuf,
  #[serde(rename = "server")]
  pub server_addr: InetAddrOptPort,
  #[serde(deserialize_with = "deserialize_expanded_path")]
  pub server_public_key_file: PathBuf,
  /// Optional jump host (like OpenSSH's `ProxyJump`): when set, `server` is resolved and
  /// dialled *from the jump host*, over a `direct-tcpip` channel opened on a first SSH
  /// session to it, and the real SSH session to `server` runs inside that channel. The
  /// whole thing is one unit as far as reconnection goes: if either hop dies, both are
  /// re-established.
  #[serde(default)]
  pub jump: Option<SshJumpConfig>,
  pub backoff: Option<SshBackoffConfig>,
  pub keepalive: Option<SshKeepaliveConfig>,
  /// Optional active probe through the SSH server to a stable private-network TCP service.
  #[serde(default)]
  pub health: Option<SshHealthConfig>,
  /// Base interval for repeated log lines about the same problem, so a long outage is
  /// a handful of lines rather than a flood. Applies to SSH reconnect failures and
  /// quick disconnects, and to proxied connections failing to reach a destination
  /// (tracked per destination: the first couple of failures are logged immediately,
  /// then the gap between lines starts at this interval and doubles up to 16x, each
  /// line carrying the running failure count). `0` logs every occurrence. Defaults
  /// to 60s.
  #[serde(default, deserialize_with = "deserialize_duration_opt")]
  pub log_repeat_interval: Option<Duration>,
  /// Prefer zlib compression over no compression when it's offered by the server
  /// (still falls back to no compression if the server doesn't support it). Off by
  /// default, matching OpenSSH's own default: most traffic this proxy forwards is
  /// already-encrypted TLS or otherwise incompressible, and compressing it costs
  /// CPU on every byte for no benefit. Worth turning on for plain, compressible
  /// traffic (e.g. plain HTTP, or a slow/metered link where CPU is cheaper than
  /// bandwidth).
  #[serde(default)]
  pub compression: bool,
  /// Overrides the preferred symmetric cipher order (OpenSSH algorithm names, e.g.
  /// `chacha20-poly1305@openssh.com`, `aes256-gcm@openssh.com`, `aes128-ctr`). The
  /// first entry both sides support wins the negotiation, so put the fastest one
  /// for your hardware first -- e.g. `aes256-gcm@openssh.com` on a CPU with
  /// AES-NI, `chacha20-poly1305@openssh.com` on one without. Defaults to russh's
  /// own list (already ChaCha20-Poly1305 first) if omitted.
  #[serde(default)]
  pub ciphers: Option<Vec<String>>,
  /// Overrides the preferred key-exchange algorithm order (e.g.
  /// `curve25519-sha256`, `diffie-hellman-group14-sha256`). Only affects how long
  /// the handshake takes on (re)connect, not ongoing throughput. Defaults to
  /// russh's own list if omitted.
  #[serde(default)]
  pub kex: Option<Vec<String>>,
  /// Per-channel SSH flow-control window. Defaults to russh's own 2MiB if omitted;
  /// raising it can help throughput on high-latency links carrying large
  /// transfers.
  #[serde(default, deserialize_with = "deserialize_ssh_window_size")]
  pub window_size: Option<u32>,
  /// Largest single SSH packet russh will emit. Defaults to russh's own 32KiB (the
  /// SSH-protocol-mandated minimum) if omitted; raising it trades a little latency
  /// for less per-packet framing/MAC overhead on bulk transfers.
  #[serde(default, deserialize_with = "deserialize_ssh_packet_size")]
  pub max_packet_size: Option<u32>,
}
