#![allow(dead_code)]
//! Pure rendering functions for the terminal status bar. No terminal or shared state
//! is touched here; inputs are immutable snapshots assembled by the parent UI module.

use std::collections::VecDeque;
use std::time::Duration;

use log::Level;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::log_throttle::human_duration;
use crate::metrics::{ConnStats, Snapshot};

use super::{BAR_LINES, Info};

const RESET: &str = "\x1b[0m";
const BASE: &str = "\x1b[48;5;236m\x1b[38;5;252m";
const DIM: &str = "\x1b[38;5;245m";
const BOLD: &str = "\x1b[1m";
const GREEN: &str = "\x1b[92m";
const YELLOW: &str = "\x1b[93m";
const RED: &str = "\x1b[91m";
const CYAN: &str = "\x1b[96m";
const ALERT_WARN: &str = "\x1b[43m\x1b[30m";
const ALERT_ERROR: &str = "\x1b[41m\x1b[97m";
const GRAPH_CHARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

/// Escape sequences to print the tail of the log that fits in `rows` x `cols`, leaving
/// the cursor on the row after it (or on the last row, if it is full).
pub(super) fn replay(log: &VecDeque<String>, pending: &str, rows: u16, cols: u16) -> String {
  let cols = usize::from(cols).max(1);
  // One row stays free for the cursor's own line.
  let budget = usize::from(rows).saturating_sub(1);
  let height = |line: &str| strip_ansi(line).width().div_ceil(cols).max(1);
  let mut used = 0;
  let mut start = log.len();
  let has_pending = !pending.is_empty();
  if has_pending {
    used += height(pending);
  }
  while start > 0 {
    let h = height(&log[start - 1]);
    if used + h > budget {
      break;
    }
    used += h;
    start -= 1;
  }
  let mut out = String::new();
  for line in log.iter().skip(start) {
    out.push_str(line);
    out.push_str("\x1b[0m\r\n");
  }
  out.push_str(pending);
  out
}

pub(super) fn strip_ansi(s: &str) -> String {
  let mut out = String::new();
  let mut chars = s.chars();
  while let Some(c) = chars.next() {
    if c == '\x1b' {
      // CSI: ESC [ params final-byte
      if chars.next() == Some('[') {
        for c in chars.by_ref() {
          if ('@'..='~').contains(&c) {
            break;
          }
        }
      }
    } else {
      out.push(c);
    }
  }
  out
}

pub(super) struct ActiveAlert {
  pub(super) level: Level,
  pub(super) text: String,
  pub(super) remaining: Duration,
}

pub(super) struct View {
  pub(super) snap: Snapshot,
  pub(super) info: Info,
  pub(super) alert: Option<ActiveAlert>,
  pub(super) more_alerts: usize,
  pub(super) tx_rate: f64,
  pub(super) rx_rate: f64,
  pub(super) tx_graph: Vec<f64>,
  pub(super) rx_graph: Vec<f64>,
  pub(super) rss: Option<u64>,
  pub(super) debug_enabled: bool,
  pub(super) capture_status: Option<String>,
}

/// One bar line: styled segments laid out left to right and cut to the width.
pub(super) struct Line {
  base: &'static str,
  segments: Vec<(&'static str, String)>,
}

impl Line {
  fn new(base: &'static str) -> Line {
    Line {
      base,
      segments: Vec::new(),
    }
  }

  fn push(&mut self, style: &'static str, text: impl Into<String>) -> &mut Line {
    self.segments.push((style, text.into()));
    self
  }

  fn sep(&mut self) -> &mut Line {
    self.push(DIM, " │ ")
  }

  /// Renders to at most `width` columns, ending with the base background filling the
  /// rest of the row.
  pub(super) fn render(&self, width: usize) -> String {
    let mut out = format!("{RESET}{}", self.base);
    let mut used = 0;
    for (style, text) in &self.segments {
      let room = width - used;
      if room == 0 {
        break;
      }
      let (text, cut) = fit(text, room);
      used += text.width();
      out.push_str(&format!("{RESET}{}{style}{text}", self.base));
      if cut {
        break;
      }
    }
    out.push_str(&format!("{RESET}{}\x1b[K{RESET}", self.base));
    out
  }
}

/// `text` cut to `max` columns, with `…` in place of what was dropped. The flag says
/// whether anything was cut.
pub(super) fn fit(text: &str, max: usize) -> (String, bool) {
  if text.width() <= max {
    return (text.to_owned(), false);
  }
  let mut out = String::new();
  let mut w = 0;
  for c in text.chars() {
    let cw = c.width().unwrap_or(0);
    if w + cw + 1 > max {
      break;
    }
    out.push(c);
    w += cw;
  }
  if max > 0 {
    out.push('…');
  }
  (out, true)
}

pub(super) fn render_dashboard(v: &View, width: usize) -> Vec<String> {
  let s = &v.snap;
  let mut lines = vec![
    "  SSH CHANNELS".to_owned(),
    format!(
      "  {:<12} {:>10}   {:<12} {:>10}",
      "OPENING", s.ssh_channel_open_in_flight, "CLOSING", s.ssh_channel_close_in_flight
    ),
    format!(
      "  {:<12} {:>10}   {:<12} {:>10}",
      "CLOSED", s.ssh_channel_close_completed, "CLOSE ERRORS", s.ssh_channel_close_errors
    ),
    format!("  {:<12} {:>10}", "TIMEOUTS", s.ssh_channel_close_timeouts),
    String::new(),
    "  PROCESS".to_owned(),
    format!("  {:<12} {}", "UPTIME", secs(s.uptime)),
  ];
  if let Some(rss) = v.rss {
    lines.push(format!("  {:<12} {}", "MEMORY", bytes(rss as f64)));
  }
  if s.ssh_poisoned > 0 {
    lines.push(format!("  {:<12} {}", "BLOCKED", s.ssh_poisoned));
  }
  if let Some(alert) = &v.alert {
    lines.insert(0, format!("  \x1b[93m{:?}\x1b[0m  {}", alert.level, alert.text));
  }
  lines
    .into_iter()
    .map(|line| {
      let visible = strip_ansi(&line);
      if visible.width() <= width {
        line
      } else {
        fit(&visible, width).0
      }
    })
    .collect()
}

pub(super) fn render_bar(v: &View, width: usize) -> [String; BAR_LINES as usize] {
  [
    session_line(v).render(width),
    proxies_line(v).render(width),
    traffic_line(v).render(width),
    alert_line(v).render(width),
  ]
}

fn alert_line(v: &View) -> Line {
  let mut line = Line::new(BASE);
  line.push(
    if v.debug_enabled { YELLOW } else { DIM },
    if v.debug_enabled { " DEBUG ON " } else { " DEBUG OFF " },
  );
  if let Some(capture) = &v.capture_status {
    line.sep().push(GREEN, " PCAP ").push("", capture.clone());
  } else {
    line.sep().push(DIM, " PCAP OFF");
  }
  if let Some(a) = &v.alert {
    let (base, label) = match a.level {
      Level::Error => (ALERT_ERROR, "ERROR"),
      Level::Warn => (ALERT_WARN, "WARN"),
      _ => (BASE, "INFO"),
    };
    let mut head = format!(" {label} {}s", a.remaining.as_secs() + 1);
    if v.more_alerts > 0 {
      head.push_str(&format!(" +{}", v.more_alerts));
    }
    line.push(base, head).push("", " │ ").push("", a.text.clone());
  }
  line
}

fn secs(d: Duration) -> String {
  human_duration(Duration::from_secs(d.as_secs()))
}

pub(super) fn session_line(v: &View) -> Line {
  let s = &v.snap;
  let mut line = Line::new(BASE);
  if s.ssh_up {
    line.push(GREEN, " ● ONLINE");
  } else if s.ssh_sessions_total == 0 {
    line.push(YELLOW, " ◌ CONNECTING");
  } else {
    line.push(RED, " ● OFFLINE");
  }
  if !v.info.ssh_target.is_empty() {
    line.sep().push("", v.info.ssh_target.clone());
  }
  if s.ssh_up {
    line.sep().push(
      "",
      format!("session #{} up {}", s.ssh_sessions_total, secs(s.ssh_state_for)),
    );
    line.sep().push(
      if s.ssh_sessions_total > 1 { YELLOW } else { "" },
      format!("reconnects {}", s.ssh_sessions_total.saturating_sub(1)),
    );
  } else {
    let what = if s.ssh_sessions_total == 0 {
      "connecting"
    } else {
      "down"
    };
    line.sep().push(YELLOW, format!("{what} for {}", secs(s.ssh_state_for)));
    if s.ssh_connect_failures > 0 {
      line
        .sep()
        .push(RED, format!("{} failed attempts", s.ssh_connect_failures));
    }
    if s.ssh_sessions_total > 1 {
      line.sep().push("", format!("reconnects {}", s.ssh_sessions_total - 1));
    }
  }
  if s.ssh_poisoned > 0 {
    line
      .sep()
      .push(YELLOW, format!("blocked destinations {}", s.ssh_poisoned));
  }
  line
}

fn traffic_line(v: &View) -> Line {
  let s = &v.snap;
  let mut line = Line::new(BASE);
  line
    .push(CYAN, " ▲ ")
    .push(BOLD, format!("{:>10}", format!("{}/s", bytes(v.tx_rate))))
    .push(CYAN, format!(" {}", graph(&v.tx_graph)))
    .push(CYAN, "  ▼ ")
    .push(BOLD, format!("{:>10}", format!("{}/s", bytes(v.rx_rate))))
    .push(CYAN, format!(" {}", graph(&v.rx_graph)))
    .sep()
    .push(DIM, "total ")
    .push(
      "",
      format!("▲ {} ▼ {}", bytes(s.tx_bytes as f64), bytes(s.rx_bytes as f64)),
    )
    .sep()
    .push(DIM, "uptime ")
    .push("", secs(s.uptime));
  if let Some(rss) = v.rss {
    line.sep().push(DIM, "mem ").push("", bytes(rss as f64));
  }
  line
}

fn proxies_line(v: &View) -> Line {
  let mut line = Line::new(BASE);
  let mut first = true;
  for (name, addr, stats) in [
    ("HTTP", &v.info.http, v.snap.http),
    ("SOCKS5", &v.info.socks5, v.snap.socks5),
  ] {
    let Some(addr) = addr else { continue };
    if !first {
      line.sep();
    }
    first = false;
    push_proxy(&mut line, name, addr, stats);
  }
  if first {
    line.push(DIM, " no proxy listeners");
  }
  line
}

fn push_proxy(line: &mut Line, name: &str, addr: &str, stats: ConnStats) {
  line
    .push(BOLD, format!(" {name} "))
    .push(DIM, format!("{addr}  "))
    .push(GREEN, stats.active.to_string())
    .push(DIM, " active · ")
    .push("", stats.total.to_string())
    .push(DIM, " total · ")
    .push(if stats.failed > 0 { YELLOW } else { "" }, stats.failed.to_string())
    .push(DIM, " failed");
}

/// `1536.0` -> `1.5 KB`.
pub(super) fn bytes(n: f64) -> String {
  const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
  let mut value = n.max(0.0);
  let mut unit = 0;
  while value >= 1024.0 && unit < UNITS.len() - 1 {
    value /= 1024.0;
    unit += 1;
  }
  if unit == 0 {
    format!("{value:.0} B")
  } else {
    format!("{value:.2} {}", UNITS[unit])
  }
}

/// A tiny bar graph of `samples`, scaled to their own maximum.
pub(super) fn graph(samples: &[f64]) -> String {
  let max = samples.iter().copied().fold(0.0, f64::max);
  samples
    .iter()
    .map(|&s| {
      if max <= 0.0 {
        GRAPH_CHARS[0]
      } else {
        GRAPH_CHARS[((s / max) * (GRAPH_CHARS.len() - 1) as f64).round() as usize]
      }
    })
    .collect()
}
