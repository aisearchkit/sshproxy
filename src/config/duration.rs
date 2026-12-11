//! Human-friendly duration/size parsing and shared YAML validation helpers.

use std::{str::FromStr, time::Duration};

use crate::deserializers::FromStrVisitor;
use serde::{Deserialize, Deserializer, de::Error as DeError};

pub(super) struct ConfigDuration {
  pub(super) value: Duration,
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

pub(super) struct ConfigBytes {
  pub(super) value: usize,
}

impl FromStr for ConfigBytes {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.is_empty() {
      return Err("Empty".into());
    }
    let bytes = s.as_bytes();
    let len = bytes.len();
    // Accept conventional unit suffixes in either case (e.g. 128K and 128k).
    // Keep the numeric portion unchanged so malformed values still fail parsing.
    let unit = bytes[len - 1].to_ascii_uppercase();
    let (suffix_len, bytes_in_unit) = match unit {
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

pub(super) fn deserialize_proxy_timeout<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<Duration>, D::Error> {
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
pub(super) fn deserialize_duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
  ConfigDuration::deserialize(deserializer).map(|v| v.value)
}

pub(super) fn deserialize_duration_opt<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<Duration>, D::Error> {
  Option::<ConfigDuration>::deserialize(deserializer).map(|opt| opt.map(|v| v.value))
}

pub(super) fn deserialize_max_connections<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<usize>, D::Error> {
  match Option::<usize>::deserialize(deserializer)? {
    Some(0) => Err(D::Error::custom("max_connections must be greater than zero")),
    Some(value) if value > 65_536 => Err(D::Error::custom("max_connections must not exceed 65536")),
    value => Ok(value),
  }
}

pub(super) fn deserialize_proxy_buffer_size<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<usize>, D::Error> {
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
pub(super) fn deserialize_ssh_window_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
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
pub(super) fn deserialize_ssh_packet_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
  match Option::<ConfigBytes>::deserialize(deserializer)? {
    Some(value) if value.value < 32 * 1_024 => Err(D::Error::custom("Packet size <32K")),
    Some(value) if value.value > 65_535 => Err(D::Error::custom(
      "Packet size >65535 (russh maximum_packet_size must fit in a TCP packet)",
    )),
    Some(value) => Ok(Some(value.value as u32)),
    None => Ok(None),
  }
}
