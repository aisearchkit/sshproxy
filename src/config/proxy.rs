//! Proxy listener schema and one-time runtime default resolution.

use super::duration::{deserialize_max_connections, deserialize_proxy_buffer_size, deserialize_proxy_timeout};
use crate::connector::ConnectTimeouts;
use serde::Deserialize;
use std::{net::SocketAddr, time::Duration};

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
