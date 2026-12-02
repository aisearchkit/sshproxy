//! YAML config file schema (via `serde-saphyr`) plus a couple of `FromStr`-based
//! newtypes (`ConfigDuration`, `ConfigBytes`) for human-friendly "10s" / "8K" values.

use std::{
  fs::File,
  io::Read,
  net::SocketAddr,
  path::{Path, PathBuf},
  str::FromStr,
  time::Duration,
};

use serde::{Deserialize, Deserializer, de::Error as DeError};

use crate::{connector::ConnectTimeouts, deserializers::FromStrVisitor, inet_addr::InetAddrOptPort};

struct ConfigDuration {
  value: Duration,
}

impl FromStr for ConfigDuration {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.is_empty() {
      return Err("Empty".into());
    }
    let bytes = s.as_bytes();
    let len = bytes.len();
    let (suffix_len, ms_in_unit) = match bytes[len - 1] {
      b's' if len == 1 => (1, 1_000_u64),
      b's' if bytes[len - 2] == b'm' => (2, 1_u64),
      b's' => (1, 1_000_u64),
      b'm' => (1, 60_000_u64),
      b'h' => (1, 60 * 60_000_u64),
      _ => return Err("Expected <NUMBER><UNIT> format".into()),
    };
    let number = u64::from_str(&s[..len - suffix_len]).map_err(|e| e.to_string())?;
    let millis = number.checked_mul(ms_in_unit).ok_or("Value overflow".to_owned())?;
    Ok(ConfigDuration {
      value: Duration::from_millis(millis),
    })
  }
}

impl<'de> Deserialize<'de> for ConfigDuration {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(FromStrVisitor::new("Duration"))
  }
}

struct ConfigBytes {
  value: usize,
}

impl FromStr for ConfigBytes {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.is_empty() {
      return Err("Empty".into());
    }
    let bytes = s.as_bytes();
    let len = bytes.len();
    let (suffix_len, bytes_in_unit) = match bytes[len - 1] {
      b'K' => (1, 1_024),
      b'M' => (1, 1_024 * 1_024),
      b'G' => (1, 1_024 * 1_024 * 1_024),
      b if b.is_ascii_digit() => (0, 1_usize),
      _ => return Err("Expected <NUMBER><UNIT> format".into()),
    };
    let number = usize::from_str(&s[..len - suffix_len]).map_err(|e| e.to_string())?;
    let result = number.checked_mul(bytes_in_unit).ok_or("Value overflow".to_owned())?;
    Ok(ConfigBytes { value: result })
  }
}

impl<'de> Deserialize<'de> for ConfigBytes {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(FromStrVisitor::new("Number of bytes"))
  }
}

fn deserialize_proxy_timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
  match Option::<ConfigDuration>::deserialize(deserializer)? {
    Some(value) if value.value.is_zero() => Err(D::Error::custom("Zero timeout")),
    Some(value) if value.value > Duration::from_mins(15) => Err(D::Error::custom("Timeout >15m")),
    Some(value) => Ok(Some(value.value)),
    None => Ok(None),
  }
}

/// Plain "10s"/"1m"/"2h"-style duration, no extra validation beyond what
/// `ConfigDuration::from_str` already does. Use this (or the `_opt` version below)
/// for any config field of type `Duration`/`Option<Duration>` -- `Duration` has no
/// human-friendly `Deserialize` impl of its own, so without this a plain `Duration`
/// field silently expects a `{secs: .., nanos: ..}` mapping instead and rejects the
/// "10s" syntax the rest of this config uses.
fn deserialize_duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
  ConfigDuration::deserialize(deserializer).map(|v| v.value)
}

fn deserialize_duration_opt<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
  Option::<ConfigDuration>::deserialize(deserializer).map(|opt| opt.map(|v| v.value))
}

fn deserialize_max_connections<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<usize>, D::Error> {
  match Option::<usize>::deserialize(deserializer)? {
    Some(0) => Err(D::Error::custom("max_connections must be greater than zero")),
    Some(value) if value > 65_536 => Err(D::Error::custom("max_connections must not exceed 65536")),
    value => Ok(value),
  }
}

fn deserialize_proxy_buffer_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<usize>, D::Error> {
  match Option::<ConfigBytes>::deserialize(deserializer)? {
    Some(value) if value.value == 0 => Err(D::Error::custom("Zero buffer size")),
    Some(value) if value.value > 1_024 * 1024 => Err(D::Error::custom("Buffer size >1M")),
    Some(value) => Ok(Some(value.value)),
    None => Ok(None),
  }
}

/// Per-channel SSH flow-control window: how much unacknowledged data the other side
/// is allowed to have in flight on one channel before it must stop and wait for us to
/// report we've consumed some. Too small a window caps a single tunnelled
/// connection's throughput on links with real latency (bandwidth × round-trip-time
/// worth of data has to fit in it, or the link sits idle waiting for window updates)
/// -- capped here well above that for any link this proxy is realistically run over.
fn deserialize_ssh_window_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
  match Option::<ConfigBytes>::deserialize(deserializer)? {
    Some(value) if value.value == 0 => Err(D::Error::custom("Zero window size")),
    Some(value) if value.value > 256 * 1_024 * 1_024 => Err(D::Error::custom("Window size >256M")),
    Some(value) => Ok(Some(value.value as u32)),
    None => Ok(None),
  }
}

/// Largest single SSH packet russh will emit on the wire. Larger packets mean fewer,
/// cheaper per-packet round trips through encryption/MAC for the same amount of
/// data; smaller ones interleave better with other channels sharing the same
/// session. The SSH RFCs require implementations to accept at least 32768 bytes, so
/// that's kept as the floor.
fn deserialize_ssh_packet_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
  match Option::<ConfigBytes>::deserialize(deserializer)? {
    Some(value) if value.value < 32 * 1_024 => Err(D::Error::custom("Packet size <32K")),
    Some(value) if value.value > 4 * 1_024 * 1_024 => Err(D::Error::custom("Packet size >4M")),
    Some(value) => Ok(Some(value.value as u32)),
    None => Ok(None),
  }
}

pub const DEFAULT_PROXY_BUFFER_SIZE: usize = 32 * 1024;
pub const DEFAULT_PROXY_MAX_CONNECTIONS: usize = 1024;
pub const DEFAULT_SSH_SESSION_READY_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_SSH_CHANNEL_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_TUNNEL_SETUP_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_HTTP_CLIENT_HEADER_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_HTTP_REQUEST_SEND_TIMEOUT: Duration = Duration::from_secs(60);
pub const DEFAULT_HTTP_RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_SOCKS5_NEGOTIATION_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpProxyConfig {
  #[serde(rename = "listen")]
  pub listen_addr: SocketAddr,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub client_header_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub request_send_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub response_header_timeout: Option<Duration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Socks5ProxyConfig {
  #[serde(rename = "listen")]
  pub listen_addr: SocketAddr,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub negotiation_timeout: Option<Duration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
  #[serde(rename = "listen")]
  pub listen_addr: SocketAddr,
}

#[derive(Clone, Copy)]
pub struct ResolvedHttpProxyConfig {
  pub listen_addr: SocketAddr,
  pub client_header_timeout: Duration,
  pub request_send_timeout: Duration,
  pub response_header_timeout: Duration,
}

#[derive(Clone, Copy)]
pub struct ResolvedSocks5ProxyConfig {
  pub listen_addr: SocketAddr,
  pub negotiation_timeout: Duration,
}

/// Fully resolved proxy settings. YAML deserialization deliberately preserves optional
/// values; defaults are applied exactly once here before any listener is created.
#[derive(Clone, Copy)]
pub struct ResolvedProxyConfig {
  pub http: Option<ResolvedHttpProxyConfig>,
  pub socks5: Option<ResolvedSocks5ProxyConfig>,
  pub connect_timeouts: ConnectTimeouts,
  pub buffer_size: usize,
  pub max_connections: usize,
  pub allow_unauthenticated_remote: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyConfig {
  pub http: Option<HttpProxyConfig>,
  pub socks5: Option<Socks5ProxyConfig>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub session_ready_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub channel_open_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub tunnel_setup_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_buffer_size")]
  pub buffer_size: Option<usize>,
  /// Maximum simultaneous client connections across HTTP and SOCKS5 listeners.
  /// Defaults to 1024; bounds task count and per-connection buffer memory.
  #[serde(default, deserialize_with = "deserialize_max_connections")]
  pub max_connections: Option<usize>,
  /// Explicitly allow proxy and metrics listeners on non-loopback addresses without
  /// client authentication. Keep false unless a firewall/private network controls access.
  #[serde(default)]
  pub allow_unauthenticated_remote: bool,
}

impl ProxyConfig {
  pub fn resolve(self) -> ResolvedProxyConfig {
    ResolvedProxyConfig {
      http: self.http.map(|http| ResolvedHttpProxyConfig {
        listen_addr: http.listen_addr,
        client_header_timeout: http.client_header_timeout.unwrap_or(DEFAULT_HTTP_CLIENT_HEADER_TIMEOUT),
        request_send_timeout: http.request_send_timeout.unwrap_or(DEFAULT_HTTP_REQUEST_SEND_TIMEOUT),
        response_header_timeout: http
          .response_header_timeout
          .unwrap_or(DEFAULT_HTTP_RESPONSE_HEADER_TIMEOUT),
      }),
      socks5: self.socks5.map(|socks5| ResolvedSocks5ProxyConfig {
        listen_addr: socks5.listen_addr,
        negotiation_timeout: socks5.negotiation_timeout.unwrap_or(DEFAULT_SOCKS5_NEGOTIATION_TIMEOUT),
      }),
      connect_timeouts: ConnectTimeouts {
        session_ready: self.session_ready_timeout.unwrap_or(DEFAULT_SSH_SESSION_READY_TIMEOUT),
        channel_open: self.channel_open_timeout.unwrap_or(DEFAULT_SSH_CHANNEL_OPEN_TIMEOUT),
        total: self.tunnel_setup_timeout.unwrap_or(DEFAULT_TUNNEL_SETUP_TIMEOUT),
      },
      buffer_size: self.buffer_size.unwrap_or(DEFAULT_PROXY_BUFFER_SIZE),
      max_connections: self.max_connections.unwrap_or(DEFAULT_PROXY_MAX_CONNECTIONS),
      allow_unauthenticated_remote: self.allow_unauthenticated_remote,
    }
  }
}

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

#[derive(Clone, Copy)]
pub struct ResolvedSshTuning {
  pub backoff_min_delay: Duration,
  pub backoff_max_delay: Duration,
  pub backoff_factor: f32,
  pub keepalive_interval: Duration,
  pub keepalive_threshold: u16,
  pub log_repeat_interval: Duration,
  pub window_size: u32,
  pub max_packet_size: u32,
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

/// Expands a leading `~` to `$HOME` and any `$VAR`/`${VAR}` references, the way a
/// shell would — but our config file values never actually pass through a shell, so
/// without this a path like `$HOME/.ssh/id_ed25519` in the config is taken completely
/// literally and fails to open.
fn expand_path(s: &str) -> Result<PathBuf, String> {
  fn expand_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("Environment variable `{name}` is not set"))
  }

  let mut result = String::with_capacity(s.len());
  let mut chars = s.chars().peekable();
  while let Some(c) = chars.next() {
    if c != '$' {
      result.push(c);
      continue;
    }
    if chars.peek() == Some(&'{') {
      chars.next();
      let mut name = String::new();
      let mut closed = false;
      for next in chars.by_ref() {
        if next == '}' {
          closed = true;
          break;
        }
        name.push(next);
      }
      if !closed || name.is_empty() {
        return Err("Invalid environment variable expansion; expected `${NAME}`".to_owned());
      }
      result.push_str(&expand_var(&name)?);
    } else {
      let mut name = String::new();
      while let Some(&c) = chars.peek() {
        if c.is_alphanumeric() || c == '_' {
          name.push(c);
          chars.next();
        } else {
          break;
        }
      }
      if name.is_empty() {
        result.push('$'); // a lone `$` with nothing that looks like a name after it
      } else {
        result.push_str(&expand_var(&name)?);
      }
    }
  }

  if result == "~" || result.starts_with("~/") {
    let home = expand_var("HOME").map_err(|_| "Cannot expand `~': `HOME' is not set".to_owned())?;
    result = if result == "~" {
      home
    } else {
      format!("{home}{}", &result[1..])
    };
  }

  Ok(PathBuf::from(result))
}

fn deserialize_nonempty_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
  let value = String::deserialize(deserializer)?;
  if value.trim().is_empty() {
    return Err(D::Error::custom("value must not be empty"));
  }
  Ok(value)
}

fn deserialize_nonempty_string_opt<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
  Option::<String>::deserialize(deserializer)?
    .map(|value| {
      if value.trim().is_empty() {
        Err(D::Error::custom("value must not be empty"))
      } else {
        Ok(value)
      }
    })
    .transpose()
}

fn deserialize_expanded_path<'de, D: Deserializer<'de>>(deserializer: D) -> Result<PathBuf, D::Error> {
  let raw = String::deserialize(deserializer)?;
  if raw.trim().is_empty() {
    return Err(D::Error::custom("path must not be empty"));
  }
  expand_path(&raw).map_err(D::Error::custom)
}

fn deserialize_expanded_path_opt<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<PathBuf>, D::Error> {
  match Option::<String>::deserialize(deserializer)? {
    Some(raw) if raw.trim().is_empty() => Err(D::Error::custom("path must not be empty")),
    Some(raw) => expand_path(&raw).map(Some).map_err(D::Error::custom),
    None => Ok(None),
  }
}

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
  pub proxy: ProxyConfig,
  pub ssh: SshConfig,
  pub metrics: Option<MetricsConfig>,
}

impl Config {
  pub fn read_from<R: Read>(r: R) -> Result<Config, serde_saphyr::Error> {
    serde_saphyr::from_reader(r)
  }

  pub fn read_from_file(path: &Path) -> Result<Config, serde_saphyr::Error> {
    let file = File::open(path).map_err(|e| serde_saphyr::Error::IOError { cause: e })?;
    Self::read_from(file)
  }
}

#[cfg(test)]
#[path = "config/tests.rs"]
mod tests;
