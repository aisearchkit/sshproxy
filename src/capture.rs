//! On-demand TCP stream capture for proxied tunnel payloads.
//!
//! Captures are written as synthetic Ethernet/IPv4/TCP packets in classic PCAP
//! format. Each proxy trace gets a stable synthetic TCP 4-tuple, allowing Wireshark
//! to reassemble the two byte streams without changing the forwarded payload.

use std::fs::OpenOptions;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_CAPTURE_BYTES: u64 = 256 * 1024 * 1024;
const LINKTYPE_ETHERNET: u32 = 1;

#[derive(Clone, Copy, Debug)]
pub enum Direction {
  ClientToUpstream,
  UpstreamToClient,
}

struct Capture {
  file: BufWriter<std::fs::File>,
  path: PathBuf,
  bytes: u64,
  stop_reason: Option<StopReason>,
}

static CAPTURE: OnceLock<Mutex<Option<Capture>>> = OnceLock::new();
static ENABLED: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
  SizeLimit,
  WriteError,
}

fn state() -> &'static Mutex<Option<Capture>> {
  CAPTURE.get_or_init(|| Mutex::new(None))
}

fn lock() -> std::sync::MutexGuard<'static, Option<Capture>> {
  state().lock().unwrap_or_else(|error| error.into_inner())
}

fn checksum(data: &[u8]) -> u16 {
  let mut sum = 0_u32;
  for pair in data.chunks(2) {
    let word = if pair.len() == 2 {
      u16::from_be_bytes([pair[0], pair[1]])
    } else {
      u16::from_be_bytes([pair[0], 0])
    };
    sum += u32::from(word);
  }
  while sum >> 16 != 0 {
    sum = (sum & 0xffff) + (sum >> 16);
  }
  !(sum as u16)
}

fn timestamp() -> (u32, u32) {
  let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
  (
    elapsed.as_secs().min(u64::from(u32::MAX)) as u32,
    elapsed.subsec_micros(),
  )
}

fn flow_endpoint(trace_id: u64) -> ([u8; 4], u16) {
  // Give each request a stable synthetic source address/port pair. Using only
  // trace_id % 20,000 reused TCP 4-tuples in longer captures and merged unrelated
  // connections in Wireshark. This mapping is collision-free for 2^38 trace IDs.
  let host = 1 + (trace_id / 16_384 % 0x0100_0000) as u32;
  let ip = [10, (host >> 16) as u8, (host >> 8) as u8, host as u8];
  let port = 49_152 + (trace_id % 16_384) as u16;
  (ip, port)
}

fn packet(trace_id: u64, direction: Direction, sequence: u32, payload: &[u8]) -> Vec<u8> {
  let (client_ip, client_port) = flow_endpoint(trace_id);
  let upstream_ip = [192, 0, 2, 1];
  let (source_ip, destination_ip, source_port, destination_port, source_mac, destination_mac) = match direction {
    Direction::ClientToUpstream => (
      client_ip,
      upstream_ip,
      client_port,
      443,
      [0x02, 0, 0, 0, 0, 1],
      [0x02, 0, 0, 0, 0, 2],
    ),
    Direction::UpstreamToClient => (
      upstream_ip,
      client_ip,
      443,
      client_port,
      [0x02, 0, 0, 0, 0, 2],
      [0x02, 0, 0, 0, 0, 1],
    ),
  };
  let mut frame = Vec::with_capacity(14 + 20 + 20 + payload.len());
  frame.extend_from_slice(&destination_mac);
  frame.extend_from_slice(&source_mac);
  frame.extend_from_slice(&0x0800_u16.to_be_bytes());

  let total_len = (20 + 20 + payload.len()).min(usize::from(u16::MAX)) as u16;
  let mut ip = vec![0x45, 0, 0, 0, 0, 0, 0x40, 0, 64, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
  ip[2..4].copy_from_slice(&total_len.to_be_bytes());
  ip[12..16].copy_from_slice(&source_ip);
  ip[16..20].copy_from_slice(&destination_ip);
  let ip_sum = checksum(&ip);
  ip[10..12].copy_from_slice(&ip_sum.to_be_bytes());
  frame.extend_from_slice(&ip);

  let mut tcp = vec![0_u8; 20];
  tcp[0..2].copy_from_slice(&source_port.to_be_bytes());
  tcp[2..4].copy_from_slice(&destination_port.to_be_bytes());
  tcp[4..8].copy_from_slice(&sequence.to_be_bytes());
  tcp[8..12].copy_from_slice(&0_u32.to_be_bytes());
  tcp[12] = 5 << 4;
  tcp[13] = 0x18; // PSH | ACK
  tcp[14..16].copy_from_slice(&65535_u16.to_be_bytes());
  let mut pseudo = Vec::with_capacity(12 + tcp.len() + payload.len());
  pseudo.extend_from_slice(&source_ip);
  pseudo.extend_from_slice(&destination_ip);
  pseudo.extend_from_slice(&[0, 6]);
  pseudo.extend_from_slice(&((20 + payload.len()) as u16).to_be_bytes());
  pseudo.extend_from_slice(&tcp);
  pseudo.extend_from_slice(payload);
  let tcp_sum = checksum(&pseudo);
  tcp[16..18].copy_from_slice(&tcp_sum.to_be_bytes());
  frame.extend_from_slice(&tcp);
  frame.extend_from_slice(payload);
  frame
}

fn write_pcap_header(file: &mut impl Write) -> io::Result<()> {
  file.write_all(&0xa1b2c3d4_u32.to_le_bytes())?;
  file.write_all(&2_u16.to_le_bytes())?;
  file.write_all(&4_u16.to_le_bytes())?;
  file.write_all(&0_i32.to_le_bytes())?;
  file.write_all(&0_u32.to_le_bytes())?;
  file.write_all(&262144_u32.to_le_bytes())?;
  file.write_all(&LINKTYPE_ETHERNET.to_le_bytes())
}

pub fn start() -> io::Result<PathBuf> {
  let mut active = lock();
  if let Some(capture) = active.as_ref() {
    return Ok(capture.path.clone());
  }
  let stamp = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis();
  let path = std::env::temp_dir().join(format!("sshproxy-capture-{stamp}.pcap"));
  let file = OpenOptions::new().write(true).create_new(true).open(&path)?;
  let mut file = BufWriter::new(file);
  if let Err(error) = write_pcap_header(&mut file) {
    drop(file);
    let _ = std::fs::remove_file(&path);
    return Err(error);
  }
  *active = Some(Capture {
    file,
    path: path.clone(),
    bytes: 24,
    stop_reason: None,
  });
  ENABLED.store(true, Ordering::Release);
  Ok(path)
}

pub fn stop() -> io::Result<Option<(PathBuf, Option<StopReason>)>> {
  let mut active = lock();
  let Some(mut capture) = active.take() else {
    return Ok(None);
  };
  ENABLED.store(false, Ordering::Release);
  if let Err(error) = capture.file.flush().and_then(|()| capture.file.get_ref().sync_all()) {
    return Err(io::Error::new(
      error.kind(),
      format!("failed to flush/sync capture {}: {error}", capture.path.display()),
    ));
  }
  Ok(Some((capture.path, capture.stop_reason)))
}

pub fn status() -> Option<(PathBuf, u64, Option<StopReason>)> {
  lock()
    .as_ref()
    .map(|capture| (capture.path.clone(), capture.bytes, capture.stop_reason))
}

pub fn record(trace_id: u64, direction: Direction, sequence: u32, payload: &[u8]) {
  if payload.is_empty() || !ENABLED.load(Ordering::Acquire) {
    return;
  }
  let mut active = lock();
  let Some(capture) = active.as_mut() else { return };
  if capture.stop_reason.is_some() {
    return;
  }
  // IPv4's total-length field limits each synthetic packet to 65,535 bytes.
  for (offset, chunk) in payload.chunks(65_495).enumerate() {
    let seq = sequence.wrapping_add((offset * 65_495) as u32);
    let frame = packet(trace_id, direction, seq, chunk);
    let record_size = 16_u64 + frame.len() as u64;
    if capture.bytes.saturating_add(record_size) > MAX_CAPTURE_BYTES {
      capture.stop_reason = Some(StopReason::SizeLimit);
      ENABLED.store(false, Ordering::Release);
      break;
    }
    let (seconds, micros) = timestamp();
    let len = frame.len() as u32;
    let result = (|| -> io::Result<()> {
      capture.file.write_all(&seconds.to_le_bytes())?;
      capture.file.write_all(&micros.to_le_bytes())?;
      capture.file.write_all(&len.to_le_bytes())?;
      capture.file.write_all(&len.to_le_bytes())?;
      capture.file.write_all(&frame)
    })();
    if result.is_ok() {
      capture.bytes += record_size;
    } else {
      capture.stop_reason = Some(StopReason::WriteError);
      ENABLED.store(false, Ordering::Release);
      break;
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn synthetic_packet_has_valid_ipv4_header_checksum() {
    let frame = packet(42, Direction::ClientToUpstream, 7, b"hello");
    assert_eq!(&frame[12..14], &[0x08, 0x00]);
    assert_eq!(checksum(&frame[14..34]), 0);
    assert_eq!(&frame[54..], b"hello");
  }

  #[test]
  fn packet_direction_reverses_endpoints() {
    let outgoing = packet(42, Direction::ClientToUpstream, 0, b"x");
    let incoming = packet(42, Direction::UpstreamToClient, 0, b"x");
    assert_eq!(&outgoing[26..30], &incoming[30..34]);
    assert_eq!(&outgoing[30..34], &incoming[26..30]);
  }

  #[test]
  fn distinct_trace_ids_get_distinct_tcp_four_tuples() {
    let first = packet(1, Direction::ClientToUpstream, 0, b"a");
    let second = packet(20_001, Direction::ClientToUpstream, 0, b"b");
    assert_ne!(&first[26..34], &second[26..34]);
  }

  #[test]
  fn synthetic_packet_has_valid_tcp_checksum_in_both_directions() {
    for direction in [Direction::ClientToUpstream, Direction::UpstreamToClient] {
      let frame = packet(42, direction, 7, b"hello");
      let mut pseudo = Vec::new();
      pseudo.extend_from_slice(&frame[26..34]);
      pseudo.extend_from_slice(&[0, 6]);
      pseudo.extend_from_slice(&((frame.len() - 34) as u16).to_be_bytes());
      pseudo.extend_from_slice(&frame[34..]);
      assert_eq!(checksum(&pseudo), 0, "invalid TCP checksum for {direction:?}");
    }
  }

  #[test]
  fn capture_file_contains_classic_pcap_header_and_payload_record() {
    let path = start().expect("start capture");
    record(77, Direction::ClientToUpstream, 0, b"capture-test");
    record(77, Direction::UpstreamToClient, 0, b"response");
    assert_eq!(stop().expect("stop capture"), Some((path.clone(), None)));
    let bytes = std::fs::read(&path).expect("read pcap");
    assert_eq!(&bytes[..4], &[0xd4, 0xc3, 0xb2, 0xa1]);
    assert_eq!(&bytes[24 + 16 + 54..24 + 16 + 54 + 12], b"capture-test");
    assert!(bytes.windows(8).any(|window| window == b"response"));
    std::fs::remove_file(path).expect("remove test capture");
  }
}
