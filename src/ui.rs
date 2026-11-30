//! The interactive terminal UI: when stderr is a terminal, sshproxy clears the screen,
//! hides the cursor and keeps a four-line status bar pinned to the bottom, while the
//! log scrolls in the area above it.
//!
//! The bar shows (top to bottom):
//!
//! 1. the most recent warning/error from the log for `ALERT_TTL` (30 s), then it goes
//!    away and the slogan is back;
//! 2. the SSH session: online / connecting / offline, the target, session number,
//!    uptime and reconnect count;
//! 3. tunnel throughput (current rate with a small history graph, and totals);
//! 4. the HTTP and SOCKS5 listeners with their active / total / failed connections.
//!
//! How it works, so it can be changed without surprises:
//!
//! - The log region is a terminal *scroll region* (`DECSTBM`) covering every row but
//!   the last `BAR_LINES`. Log lines are written where the cursor is, inside the
//!   region, and the terminal scrolls only that region. The bar is drawn with
//!   save-cursor / absolute-move / restore-cursor, so it never disturbs the log.
//! - Everything that touches the terminal goes through one mutex (`Ui::term`): log
//!   lines arrive via `UiWriter` (env_logger's output target) and the bar is redrawn
//!   by `run_ticker` twice a second -- and immediately when a warning/error arrives.
//! - Terminal state is restored (scroll region reset, cursor shown, bar erased) by
//!   `UiGuard` on a normal exit, by `wait_for_shutdown` + the guard on Ctrl+C/SIGTERM,
//!   and by a panic hook for crashes.
//! - Without a terminal on stderr (pipes, files, systemd) or with `--no-ui`, none of
//!   this runs and the log goes to stderr exactly as before.

use std::collections::VecDeque;
use std::io::{self, IsTerminal, Write};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use log::Level;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::log_throttle::human_duration;
use crate::metrics::{ConnStats, Metrics, Snapshot, process_resident_memory_bytes};

pub const SLOGAN: &str = "One SSH link. Every connection, anywhere.";

/// How long a warning/error stays in the status bar.
pub const ALERT_TTL: Duration = Duration::from_secs(30);

const BAR_LINES: u16 = 4;
/// Below this the terminal is too small for a bar plus a usable log area; the bar is
/// simply not drawn (the log still works).
const MIN_ROWS: u16 = BAR_LINES + 4;
const MIN_COLS: u16 = 40;
const TICK: Duration = Duration::from_millis(500);
const MAX_ALERTS: usize = 16;
/// Log lines kept for repainting after a resize.
const LOG_HISTORY: usize = 1000;
const GRAPH_LEN: usize = 12;
const GRAPH_CHARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
/// How often (in ticks) the process memory is re-read.
const RSS_EVERY_N_TICKS: u64 = 4;
/// Smoothing for the displayed rates: the weight of the newest sample.
const RATE_SMOOTHING: f64 = 0.5;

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

/// Static facts about this run, shown in the bar. Set once the config is known.
#[derive(Default, Clone)]
pub struct Info {
  /// e.g. `me@host:22` or `me@host:22 via jump@gw:22`.
  pub ssh_target: String,
  /// Bound listener addresses.
  pub http: Option<String>,
  pub socks5: Option<String>,
}

struct Alert {
  level: Level,
  text: String,
  at: Instant,
}

/// Throughput bookkeeping, advanced once per tick.
struct Rates {
  last_at: Instant,
  last_tx: u64,
  last_rx: u64,
  tx_rate: f64,
  rx_rate: f64,
  tx_graph: VecDeque<f64>,
  rx_graph: VecDeque<f64>,
  rss: Option<u64>,
  ticks: u64,
}

struct Term {
  rows: u16,
  cols: u16,
  /// Whether the bar is currently on screen (false when the terminal is too small).
  bar: bool,
  rates: Rates,
  /// The most recent complete log lines (as written, colours included), so the log
  /// area can be repainted from scratch after a resize: terminals disagree on what a
  /// resize does to a scroll region and the text in it.
  log: VecDeque<String>,
  /// Output of the current, not yet newline-terminated line.
  pending: String,
}

pub struct Ui {
  metrics: Arc<Metrics>,
  term: Mutex<Term>,
  alerts: Mutex<Vec<Alert>>,
  info: Mutex<Info>,
  /// Set when something worth showing right now (an alert) happened, so the next log
  /// write redraws the bar without waiting for the ticker.
  redraw: AtomicBool,
  /// Lock-free mirrors of what `restore` needs, so it works from a panic hook even if
  /// the panic happened while `term` was held.
  active: AtomicBool,
  bar_top: AtomicU16,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
  m.lock().unwrap_or_else(|e| e.into_inner())
}

fn emit(s: &str) {
  let mut err = io::stderr().lock();
  let _ = err.write_all(s.as_bytes());
  let _ = err.flush();
}

fn terminal_dimensions() -> Option<(u16, u16)> {
  terminal_size::terminal_size_of(io::stderr()).map(|(w, h)| (h.0, w.0))
}

impl Ui {
  /// Takes over the terminal, if stderr is one. Returns `None` (and touches nothing)
  /// when it isn't, or when the terminal can't do ANSI escapes.
  pub fn start(metrics: Arc<Metrics>) -> Option<Arc<Ui>> {
    if !io::stderr().is_terminal() || std::env::var("TERM").is_ok_and(|t| t == "dumb") {
      return None;
    }
    #[cfg(windows)]
    if enable_ansi_support::enable_ansi_support().is_err() {
      return None;
    }
    let (rows, cols) = terminal_dimensions()?;
    let now = Instant::now();
    let ui = Arc::new(Ui {
      metrics,
      term: Mutex::new(Term {
        rows: 0,
        cols: 0,
        bar: false,
        rates: Rates {
          last_at: now,
          last_tx: 0,
          last_rx: 0,
          tx_rate: 0.0,
          rx_rate: 0.0,
          tx_graph: VecDeque::from(vec![0.0; GRAPH_LEN]),
          rx_graph: VecDeque::from(vec![0.0; GRAPH_LEN]),
          rss: process_resident_memory_bytes(),
          ticks: 0,
        },
        log: VecDeque::new(),
        pending: String::new(),
      }),
      alerts: Mutex::new(Vec::new()),
      info: Mutex::new(Info::default()),
      redraw: AtomicBool::new(false),
      active: AtomicBool::new(true),
      bar_top: AtomicU16::new(0),
    });
    // Hide the cursor and clear the screen (not the scrollback).
    emit("\x1b[?25l\x1b[2J\x1b[H");
    {
      let mut term = lock(&ui.term);
      ui.apply_layout(&mut term, rows, cols);
      let banner = banner();
      record_log(&mut term, banner.as_bytes());
      emit(&banner);
      ui.draw_bar(&mut term);
    }
    Some(ui)
  }

  pub fn set_info(&self, info: Info) {
    *lock(&self.info) = info;
    self.redraw.store(true, Ordering::Relaxed);
  }

  /// Records a warning/error to show in the bar for `ALERT_TTL`.
  pub fn push_alert(&self, level: Level, message: &str) {
    let text: String = message
      .lines()
      .next()
      .unwrap_or("")
      .chars()
      .map(|c| if c.is_control() { ' ' } else { c })
      .collect();
    let mut alerts = lock(&self.alerts);
    alerts.retain(|a| a.at.elapsed() < ALERT_TTL);
    if alerts.len() >= MAX_ALERTS {
      alerts.remove(0);
    }
    alerts.push(Alert {
      level,
      text: text.trim().to_owned(),
      at: Instant::now(),
    });
    drop(alerts);
    self.redraw.store(true, Ordering::Relaxed);
  }

  /// Sets up the scroll region and bar geometry for a `rows` x `cols` terminal and
  /// repaints the log area from the saved history.
  fn apply_layout(&self, term: &mut Term, rows: u16, cols: u16) {
    // Clear the screen (not the scrollback) rather than trying to patch up whatever
    // the terminal did to the old layout.
    let mut out = String::from("\x1b[2J\x1b[H");
    let bar = rows >= MIN_ROWS && cols >= MIN_COLS;
    let log_rows = if bar { rows - BAR_LINES } else { rows };
    if bar {
      out.push_str(&format!("\x1b[1;{log_rows}r"));
      self.bar_top.store(log_rows + 1, Ordering::Relaxed);
    } else {
      out.push_str("\x1b[r");
      self.bar_top.store(0, Ordering::Relaxed);
    }
    out.push_str(&replay(&term.log, &term.pending, log_rows, cols));
    term.rows = rows;
    term.cols = cols;
    term.bar = bar;
    emit(&out);
  }

  fn view(&self, term: &Term) -> View {
    let now = Instant::now();
    let (alert, more) = {
      let mut alerts = lock(&self.alerts);
      alerts.retain(|a| now.duration_since(a.at) < ALERT_TTL);
      match alerts.last() {
        Some(a) => (
          Some(ActiveAlert {
            level: a.level,
            text: a.text.clone(),
            remaining: ALERT_TTL.saturating_sub(now.duration_since(a.at)),
          }),
          alerts.len() - 1,
        ),
        None => (None, 0),
      }
    };
    View {
      snap: self.metrics.snapshot(),
      info: lock(&self.info).clone(),
      alert,
      more_alerts: more,
      tx_rate: term.rates.tx_rate,
      rx_rate: term.rates.rx_rate,
      tx_graph: term.rates.tx_graph.iter().copied().collect(),
      rx_graph: term.rates.rx_graph.iter().copied().collect(),
      rss: term.rates.rss,
    }
  }

  /// Redraws the bar in place, leaving the cursor (and the log) exactly where it was.
  fn draw_bar(&self, term: &mut Term) {
    if !term.bar || !self.active.load(Ordering::Relaxed) {
      return;
    }
    let lines = render_bar(&self.view(term), usize::from(term.cols).saturating_sub(1));
    let top = self.bar_top.load(Ordering::Relaxed);
    let mut out = String::from("\x1b7");
    for (i, line) in lines.iter().enumerate() {
      out.push_str(&format!("\x1b[{};1H{line}", top + i as u16));
    }
    out.push_str("\x1b8");
    emit(&out);
  }

  /// One tick: follow terminal resizes, advance the rates, redraw.
  fn tick(&self) {
    let mut term = lock(&self.term);
    if !self.active.load(Ordering::Relaxed) {
      return;
    }
    if let Some((rows, cols)) = terminal_dimensions()
      && (rows, cols) != (term.rows, term.cols)
    {
      self.apply_layout(&mut term, rows, cols);
    }
    let snap = self.metrics.snapshot();
    let r = &mut term.rates;
    let now = Instant::now();
    let dt = now.duration_since(r.last_at).as_secs_f64().max(0.001);
    let sample = |bytes: u64, last: u64| bytes.saturating_sub(last) as f64 / dt;
    let (tx, rx) = (sample(snap.tx_bytes, r.last_tx), sample(snap.rx_bytes, r.last_rx));
    r.tx_rate = r.tx_rate * (1.0 - RATE_SMOOTHING) + tx * RATE_SMOOTHING;
    r.rx_rate = r.rx_rate * (1.0 - RATE_SMOOTHING) + rx * RATE_SMOOTHING;
    for (graph, rate) in [(&mut r.tx_graph, r.tx_rate), (&mut r.rx_graph, r.rx_rate)] {
      graph.pop_front();
      graph.push_back(rate);
    }
    (r.last_at, r.last_tx, r.last_rx) = (now, snap.tx_bytes, snap.rx_bytes);
    r.ticks += 1;
    if r.ticks.is_multiple_of(RSS_EVERY_N_TICKS) {
      r.rss = process_resident_memory_bytes();
    }
    self.redraw.store(false, Ordering::Relaxed);
    self.draw_bar(&mut term);
  }

  /// Writes log output into the scroll region.
  fn write_log(&self, buf: &[u8]) {
    let mut term = lock(&self.term);
    if !self.active.load(Ordering::Relaxed) {
      // Already restored (shutting down): behave like plain stderr.
      let mut err = io::stderr().lock();
      let _ = err.write_all(buf);
      let _ = err.flush();
      return;
    }
    record_log(&mut term, buf);
    {
      let mut err = io::stderr().lock();
      let _ = err.write_all(buf);
      let _ = err.flush();
    }
    if self.redraw.swap(false, Ordering::Relaxed) {
      self.draw_bar(&mut term);
    }
  }

  /// Gives the terminal back: erases the bar, resets the scroll region, shows the
  /// cursor. Idempotent, and safe to call from a panic hook.
  pub fn restore(&self) {
    if !self.active.swap(false, Ordering::SeqCst) {
      return;
    }
    let top = self.bar_top.load(Ordering::Relaxed);
    let mut out = String::new();
    if top > 0 {
      // Save the cursor (just after the last log line), clear the bar rows, reset the
      // region (which homes the cursor), and put the cursor back.
      out.push_str(&format!("\x1b7\x1b[{top};1H\x1b[J\x1b[r\x1b8"));
    } else {
      out.push_str("\x1b[r");
    }
    out.push_str("\x1b[0m\x1b[?25h");
    emit(&out);
  }
}

/// Remembers `buf` (log output) line by line, for `replay`.
fn record_log(term: &mut Term, buf: &[u8]) {
  let text = String::from_utf8_lossy(buf);
  for piece in text.split_inclusive('\n') {
    term.pending.push_str(piece.trim_end_matches(['\n', '\r']));
    if piece.ends_with('\n') {
      let line = std::mem::take(&mut term.pending);
      term.log.push_back(line);
      if term.log.len() > LOG_HISTORY {
        term.log.pop_front();
      }
    }
  }
}

/// Escape sequences to print the tail of the log that fits in `rows` x `cols`, leaving
/// the cursor on the row after it (or on the last row, if it is full).
fn replay(log: &VecDeque<String>, pending: &str, rows: u16, cols: u16) -> String {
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

fn strip_ansi(s: &str) -> String {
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

/// env_logger's output target while the UI is on.
pub struct UiWriter(Arc<Ui>);

impl UiWriter {
  pub fn new(ui: Arc<Ui>) -> UiWriter {
    UiWriter(ui)
  }
}

impl Write for UiWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.0.write_log(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

/// Restores the terminal when dropped, and also if the process panics.
pub struct UiGuard(Arc<Ui>);

impl UiGuard {
  pub fn new(ui: Arc<Ui>) -> UiGuard {
    let previous = std::panic::take_hook();
    let for_hook = ui.clone();
    std::panic::set_hook(Box::new(move |info| {
      for_hook.restore();
      previous(info);
    }));
    UiGuard(ui)
  }
}

impl Drop for UiGuard {
  fn drop(&mut self) {
    self.0.restore();
  }
}

/// Redraws the bar until the process ends.
pub async fn run_ticker(ui: Arc<Ui>) {
  let mut interval = tokio::time::interval(TICK);
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;
    ui.tick();
  }
}

/// Completes on Ctrl+C (130) or SIGTERM (0). A handled SIGTERM is a clean stop,
/// which lets systemd distinguish graceful shutdown from an application failure.
/// Used in both UI and headless modes so listener shutdown is always coordinated.
pub async fn wait_for_shutdown() -> u8 {
  #[cfg(unix)]
  {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
      Ok(mut term) => tokio::select! {
        r = tokio::signal::ctrl_c() => if r.is_ok() { 130 } else { std::future::pending().await },
        _ = term.recv() => 0,
      },
      Err(_) => match tokio::signal::ctrl_c().await {
        Ok(()) => 130,
        Err(_) => std::future::pending().await,
      },
    }
  }
  #[cfg(not(unix))]
  {
    match tokio::signal::ctrl_c().await {
      Ok(()) => 130,
      Err(_) => std::future::pending().await,
    }
  }
}

// ---------------------------------------------------------------------------------
// Rendering (pure functions of a `View`, so they can be tested without a terminal)
// ---------------------------------------------------------------------------------

struct ActiveAlert {
  level: Level,
  text: String,
  remaining: Duration,
}

struct View {
  snap: Snapshot,
  info: Info,
  alert: Option<ActiveAlert>,
  more_alerts: usize,
  tx_rate: f64,
  rx_rate: f64,
  tx_graph: Vec<f64>,
  rx_graph: Vec<f64>,
  rss: Option<u64>,
}

/// One bar line: styled segments laid out left to right and cut to the width.
struct Line {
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
  fn render(&self, width: usize) -> String {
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
fn fit(text: &str, max: usize) -> (String, bool) {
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

fn render_bar(v: &View, width: usize) -> [String; BAR_LINES as usize] {
  [
    alert_line(v).render(width),
    session_line(v).render(width),
    traffic_line(v).render(width),
    proxies_line(v).render(width),
  ]
}

fn alert_line(v: &View) -> Line {
  match &v.alert {
    Some(a) => {
      let (base, label) = match a.level {
        Level::Error => (ALERT_ERROR, "ERROR"),
        _ => (ALERT_WARN, "WARN"),
      };
      let mut line = Line::new(base);
      let mut head = format!(" {label} {}s", a.remaining.as_secs() + 1);
      if v.more_alerts > 0 {
        head.push_str(&format!(" +{}", v.more_alerts));
      }
      line.push(BOLD, head).push("", " │ ").push("", a.text.clone());
      line
    }
    None => {
      let mut line = Line::new(BASE);
      line
        .push(CYAN, " ⇄ ")
        .push(BOLD, format!("sshproxy v{}", env!("CARGO_PKG_VERSION")))
        .sep()
        .push(DIM, SLOGAN);
      line
    }
  }
}

fn secs(d: Duration) -> String {
  human_duration(Duration::from_secs(d.as_secs()))
}

fn session_line(v: &View) -> Line {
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
fn bytes(n: f64) -> String {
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
fn graph(samples: &[f64]) -> String {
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

/// The box printed at the top of the log area once, at startup.
fn banner() -> String {
  let title = format!("sshproxy v{}", env!("CARGO_PKG_VERSION"));
  let inner = title.width().max(SLOGAN.width()) + 2;
  let pad = |s: &str| format!(" {s}{} ", " ".repeat(inner - 2 - s.width()));
  format!(
    "{CYAN}╭{bar}╮\r\n│{BOLD}{t}{RESET}{CYAN}│\r\n│{RESET}{DIM}{s}{RESET}{CYAN}│\r\n╰{bar}╯{RESET}\r\n",
    bar = "─".repeat(inner),
    t = pad(&title),
    s = pad(SLOGAN),
  )
}

#[cfg(test)]
mod tests {
  use super::*;

  fn view() -> View {
    View {
      snap: Snapshot {
        ssh_up: true,
        ssh_state_for: Duration::from_secs(3725),
        ssh_sessions_total: 3,
        ssh_connect_failures: 0,
        ssh_poisoned: 0,
        socks5: ConnStats {
          active: 5,
          total: 20,
          failed: 1,
        },
        http: ConnStats {
          active: 2,
          total: 120,
          failed: 0,
        },
        tx_bytes: 12 * 1024 * 1024,
        rx_bytes: 3 * 1024 * 1024 * 1024,
        uptime: Duration::from_secs(7300),
      },
      info: Info {
        ssh_target: "me@example.com:22 via me@gw:22".to_owned(),
        http: Some("127.0.0.1:8080".to_owned()),
        socks5: Some("127.0.0.1:1080".to_owned()),
      },
      alert: None,
      more_alerts: 0,
      tx_rate: 1536.0,
      rx_rate: 3.0 * 1024.0 * 1024.0,
      tx_graph: vec![0.0, 1.0, 2.0, 3.0],
      rx_graph: vec![0.0; 4],
      rss: Some(20 * 1024 * 1024),
    }
  }

  #[test]
  fn bar_lines_never_exceed_the_width() {
    let mut v = view();
    v.alert = Some(ActiveAlert {
      level: Level::Error,
      text: "连接失败：这是一条很长的中文告警信息，用来检查宽字符的截断是否正确".repeat(3),
      remaining: Duration::from_secs(12),
    });
    for width in [1, 5, 20, 39, 80, 120, 300] {
      for line in render_bar(&v, width) {
        let visible = strip_ansi(&line);
        assert!(visible.width() <= width, "width {width}: {visible:?}");
      }
    }
  }

  #[test]
  fn shows_session_traffic_and_proxy_details() {
    let lines = render_bar(&view(), 200).map(|l| strip_ansi(&l));
    assert!(lines[0].contains(SLOGAN), "{}", lines[0]);
    assert!(
      lines[1].contains("ONLINE") && lines[1].contains("session #3 up 1h02m"),
      "{}",
      lines[1]
    );
    assert!(lines[1].contains("reconnects 2"), "{}", lines[1]);
    assert!(
      lines[2].contains("1.50 KB/s") && lines[2].contains("3.00 MB/s"),
      "{}",
      lines[2]
    );
    assert!(lines[2].contains("▲ 12.00 MB ▼ 3.00 GB"), "{}", lines[2]);
    assert!(
      lines[3].contains("HTTP 127.0.0.1:8080  2 active · 120 total · 0 failed"),
      "{}",
      lines[3]
    );
    assert!(lines[3].contains("SOCKS5 127.0.0.1:1080  5 active"), "{}", lines[3]);
  }

  #[test]
  fn alert_replaces_the_slogan_and_counts_down() {
    let mut v = view();
    v.alert = Some(ActiveAlert {
      level: Level::Warn,
      text: "something odd".to_owned(),
      remaining: Duration::from_secs(29) + Duration::from_millis(400),
    });
    v.more_alerts = 2;
    let line = strip_ansi(&render_bar(&v, 100)[0]);
    assert!(line.contains("WARN 30s +2"), "{line}");
    assert!(line.contains("something odd"), "{line}");
    assert!(!line.contains(SLOGAN), "{line}");
  }

  #[test]
  fn offline_and_connecting_states_are_distinguished() {
    let mut v = view();
    v.snap.ssh_up = false;
    v.snap.ssh_connect_failures = 4;
    assert!(strip_ansi(&session_line(&v).render(200)).contains("OFFLINE"));
    assert!(strip_ansi(&session_line(&v).render(200)).contains("4 failed attempts"));
    v.snap.ssh_sessions_total = 0;
    let line = strip_ansi(&session_line(&v).render(200));
    assert!(line.contains("CONNECTING") && line.contains("connecting for"), "{line}");
  }

  #[test]
  fn formats_bytes_and_graphs() {
    assert_eq!(bytes(0.0), "0 B");
    assert_eq!(bytes(1023.0), "1023 B");
    assert_eq!(bytes(1024.0), "1.00 KB");
    assert_eq!(graph(&[0.0, 0.0]), "▁▁");
    assert_eq!(graph(&[0.0, 7.0]), "▁█");
  }

  #[test]
  fn alert_text_is_flattened_to_one_clean_line() {
    let metrics = Metrics::new();
    let ui = Ui {
      metrics,
      term: Mutex::new(Term {
        rows: 0,
        cols: 0,
        bar: false,
        rates: Rates {
          last_at: Instant::now(),
          last_tx: 0,
          last_rx: 0,
          tx_rate: 0.0,
          rx_rate: 0.0,
          tx_graph: VecDeque::new(),
          rx_graph: VecDeque::new(),
          rss: None,
          ticks: 0,
        },
        log: VecDeque::new(),
        pending: String::new(),
      }),
      alerts: Mutex::new(Vec::new()),
      info: Mutex::new(Info::default()),
      redraw: AtomicBool::new(false),
      active: AtomicBool::new(false),
      bar_top: AtomicU16::new(0),
    };
    ui.push_alert(Level::Warn, "first\x1b[31m line\nsecond line");
    let alerts = ui.alerts.lock().unwrap();
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].text, "first [31m line");
  }

  #[test]
  fn replay_keeps_the_newest_lines_that_fit() {
    let log: VecDeque<String> = (1..=10).map(|i| format!("line {i}")).collect();
    let out = replay(&log, "", 5, 80);
    assert_eq!(out.matches("\r\n").count(), 4);
    assert!(
      out.contains("line 10") && out.contains("line 7") && !out.contains("line 6"),
      "{out:?}"
    );
    // A long line takes as many rows as it wraps to.
    let mut log = VecDeque::new();
    log.push_back("old".to_owned());
    log.push_back("x".repeat(25));
    let out = replay(&log, "", 4, 10);
    assert!(out.contains(&"x".repeat(25)) && !out.contains("old"), "{out:?}");
    // A partial last line is printed without a newline.
    assert!(replay(&log, "par", 10, 80).ends_with("par"));
  }

  #[test]
  fn banner_is_a_closed_box() {
    let widths: Vec<_> = strip_ansi(&banner()).lines().map(|l| l.trim_end().width()).collect();
    assert_eq!(widths.len(), 4);
    assert!(widths.iter().all(|w| *w == widths[0]), "{widths:?}");
  }
}
