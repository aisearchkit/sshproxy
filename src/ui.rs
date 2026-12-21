//! Full-screen interactive dashboard. Logs are captured as bounded events instead of
//! being streamed into the terminal; the dashboard is redrawn in place.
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
//! - The dashboard and status area are painted with absolute row positioning. Each
//!   frame updates individual rows and clears only their trailing cells; the full
//!   screen is cleared only at startup or after a terminal resize.
//! - Everything that touches the terminal goes through one mutex (`Ui::term`): log
//!   lines arrive via `UiWriter` (env_logger's output target) and the dashboard is
//!   refreshed by `run_ticker` twice a second -- and immediately for new log events.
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

/// Compact a formatted log record for the dashboard: keep clock time and message,
/// but omit the verbose date, severity and module path already available in log files.
fn compact_event(event: &str) -> String {
  let clean = render::strip_ansi(event);
  if let Some(end) = clean.find(']') {
    let header = clean.get(1..end).unwrap_or_default();
    let time = header
      .split_whitespace()
      .next()
      .and_then(|stamp| stamp.split_once('T').map(|(_, clock)| clock))
      .unwrap_or("");
    let time = time.split(['.', '+', '-']).next().unwrap_or(time);
    let message = clean.get(end + 1..).unwrap_or_default().trim();
    if !time.is_empty() && !message.is_empty() {
      return format!("{time}  {message}");
    }
  }
  clean.trim().to_owned()
}

use crate::metrics::{Metrics, process_resident_memory_bytes};

mod render;
use render::{ActiveAlert, View};
#[cfg(test)]
use render::{render_bar, replay};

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
const LOG_HISTORY: usize = 200;
const GRAPH_LEN: usize = 12;
/// How often (in ticks) the process memory is re-read.
const RSS_EVERY_N_TICKS: u64 = 4;
/// Smoothing for the displayed rates: the weight of the newest sample.
const RATE_SMOOTHING: f64 = 0.5;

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
  /// Number of dashboard rows painted on the previous frame, used to erase stale rows.
  drawn_top_rows: usize,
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
  debug_enabled: AtomicBool,
  default_log_level: log::LevelFilter,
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
        drawn_top_rows: 0,
      }),
      alerts: Mutex::new(Vec::new()),
      info: Mutex::new(Info::default()),
      redraw: AtomicBool::new(false),
      active: AtomicBool::new(true),
      bar_top: AtomicU16::new(0),
      debug_enabled: AtomicBool::new(false),
      default_log_level: if std::env::var_os("RUST_LOG").is_some() {
        log::LevelFilter::Trace
      } else {
        log::LevelFilter::Info
      },
    });
    // Hide the cursor and clear the screen (not the scrollback).
    emit("\x1b[?1049h\x1b[?25l\x1b[2J\x1b[H");
    {
      let mut term = lock(&ui.term);
      ui.apply_layout(&mut term, rows, cols);
      ui.draw_bar(&mut term);
    }
    start_keyboard(ui.clone());
    Some(ui)
  }

  pub fn set_info(&self, info: Info) {
    *lock(&self.info) = info;
    self.redraw.store(true, Ordering::Relaxed);
  }

  fn toggle_debug(&self) {
    if std::env::var_os("RUST_LOG").is_some() {
      self.push_alert(
        Level::Warn,
        "RUST_LOG is set; its filter takes precedence over the D shortcut",
      );
      return;
    }
    let enabled = !self.debug_enabled.load(Ordering::Relaxed);
    self.debug_enabled.store(enabled, Ordering::Relaxed);
    log::set_max_level(if enabled {
      log::LevelFilter::Debug
    } else {
      self.default_log_level
    });
    self.push_alert(
      Level::Info,
      if enabled {
        "Debug logging enabled"
      } else {
        "Debug logging disabled"
      },
    );
  }

  fn toggle_capture(&self) {
    match crate::capture::stop() {
      Ok(Some((path, None))) => self.push_alert(Level::Info, &format!("Capture saved: {}", path.display())),
      Ok(Some((path, Some(crate::capture::StopReason::SizeLimit)))) => self.push_alert(
        Level::Warn,
        &format!("Capture reached 256 MiB; partial capture saved: {}", path.display()),
      ),
      Ok(Some((path, Some(crate::capture::StopReason::WriteError)))) => self.push_alert(
        Level::Error,
        &format!("Capture stopped after a write error; partial file: {}", path.display()),
      ),
      Err(error) => self.push_alert(Level::Error, &format!("Cannot finalize capture: {error}")),
      Ok(None) => match crate::capture::start() {
        Ok(path) => self.push_alert(Level::Info, &format!("Capture started: {}", path.display())),
        Err(error) => self.push_alert(Level::Error, &format!("Cannot start capture: {error}")),
      },
    }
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

  /// Updates geometry for a `rows` x `cols` terminal. A resize is the only time
  /// after startup that the complete screen is cleared.
  fn apply_layout(&self, term: &mut Term, rows: u16, cols: u16) {
    // Clear the screen (not the scrollback) rather than trying to patch up whatever
    // the terminal did to the old layout.
    let bar = rows >= MIN_ROWS && cols >= MIN_COLS;
    self.bar_top.store(0, Ordering::Relaxed);
    emit("\x1b[2J\x1b[H");
    term.rows = rows;
    term.cols = cols;
    term.bar = bar;
    term.drawn_top_rows = 0;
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
      debug_enabled: self.debug_enabled.load(Ordering::Relaxed),
      capture_status: crate::capture::status().map(|(path, bytes, reason)| {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let suffix = match reason {
          Some(crate::capture::StopReason::SizeLimit) => " LIMIT",
          Some(crate::capture::StopReason::WriteError) => " WRITE ERROR",
          None => "",
        };
        format!("{} {}{suffix}", name, render::bytes(bytes as f64))
      }),
    }
  }

  /// Redraws the bar in place, leaving the cursor (and the log) exactly where it was.
  fn draw_bar(&self, term: &mut Term) {
    if !self.active.load(Ordering::Relaxed) {
      return;
    }
    let view = self.view(term);
    let width = usize::from(term.cols).saturating_sub(1).max(40);
    let title = format!(
      "\x1b[1;96m sshproxy \x1b[0m\x1b[38;5;245mv{}\x1b[0m",
      env!("CARGO_PKG_VERSION")
    );
    let mut top = vec![title, String::new()];
    top.extend(render::render_dashboard(&view, width));
    top.push(String::new());
    top.push("\x1b[1;96m EVENTS \x1b[0m".to_owned());

    // Keep live connection and traffic metrics anchored to the terminal bottom.
    // Events use only the space left above this fixed status area.
    let status_rows = if term.bar { BAR_LINES as usize } else { 0 };
    let top_limit = usize::from(term.rows).saturating_sub(status_rows);
    top.truncate(top_limit);
    let event_slots = top_limit.saturating_sub(top.len());
    let events: Vec<_> = term.log.iter().rev().take(event_slots).collect();
    for event in events.into_iter().rev() {
      let compact = compact_event(event);
      let (clipped, _) = render::fit(&compact, width.saturating_sub(2));
      top.push(format!("  {clipped}\x1b[0m"));
    }

    // Update only the rows whose contents changed. Clearing the whole screen on each
    // 500ms tick causes visible flashing and is especially disruptive after Ctrl+C,
    // while graceful shutdown continues draining active tunnels.
    let mut out = String::new();
    for (index, line) in top.iter().enumerate() {
      out.push_str(&format!("\x1b[{};1H", index + 1));
      out.push_str(line);
      out.push_str("\x1b[K");
    }
    for row in top.len()..term.drawn_top_rows {
      out.push_str(&format!("\x1b[{};1H\x1b[2K", row + 1));
    }
    term.drawn_top_rows = top.len();

    if term.bar {
      let status_top = term.rows.saturating_sub(BAR_LINES) + 1;
      for (index, line) in render::render_bar(&view, width).iter().enumerate() {
        out.push_str(&format!("\x1b[{};1H", status_top + index as u16));
        out.push_str(line);
        out.push_str("\x1b[K");
      }
    }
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

  /// Captures log output and repaints the affected dashboard rows.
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
    if self.redraw.swap(false, Ordering::Relaxed) || buf.contains(&b'\n') {
      self.draw_bar(&mut term);
    }
  }

  /// Gives the terminal back: erases the bar, resets the scroll region, shows the
  /// cursor. Idempotent, and safe to call from a panic hook.
  pub fn restore(&self) {
    if !self.active.swap(false, Ordering::SeqCst) {
      return;
    }
    if let Err(error) = crate::capture::stop() {
      eprintln!("Failed to finalize packet capture: {error}");
    }
    emit("\x1b[0m\x1b[?25h\x1b[?1049l\r\n");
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

/// Reads single-key shortcuts without requiring Enter. The raw terminal mode is
/// restored as soon as the UI exits; Ctrl+C remains handled by the terminal driver.
#[cfg(unix)]
fn start_keyboard(ui: Arc<Ui>) {
  use std::os::fd::AsRawFd;
  if !io::stdin().is_terminal() {
    return;
  }
  let stdin = io::stdin();
  let fd = stdin.as_raw_fd();
  let mut original = unsafe { std::mem::zeroed::<libc::termios>() };
  if unsafe { libc::tcgetattr(fd, &mut original) } != 0 {
    return;
  }
  let mut raw = original;
  raw.c_lflag &= !(libc::ICANON | libc::ECHO);
  raw.c_cc[libc::VMIN] = 0;
  raw.c_cc[libc::VTIME] = 1;
  if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &raw) } != 0 {
    return;
  }
  let spawn = std::thread::Builder::new()
    .name("sshproxy-ui-keys".to_owned())
    .spawn(move || {
      let mut byte = 0_u8;
      while ui.active.load(Ordering::Relaxed) {
        let read = unsafe { libc::read(fd, (&mut byte as *mut u8).cast(), 1) };
        if read <= 0 {
          continue;
        }
        match byte.to_ascii_lowercase() {
          b'd' => ui.toggle_debug(),
          b'p' => ui.toggle_capture(),
          _ => {}
        }
      }
      unsafe { libc::tcsetattr(fd, libc::TCSANOW, &original) };
    });
  if spawn.is_err() {
    unsafe { libc::tcsetattr(fd, libc::TCSANOW, &original) };
  }
}

#[cfg(not(unix))]
fn start_keyboard(_ui: Arc<Ui>) {}

/// Redraws the bar until the process ends.
pub async fn run_ticker(ui: Arc<Ui>) {
  let mut interval = tokio::time::interval(TICK);
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;
    ui.tick();
  }
}

/// Completes on Ctrl+C (130) or SIGTERM (0). Windows also handles Ctrl+Break so a
/// process in its own console process group can be stopped without signaling its parent.
/// A handled SIGTERM is a clean stop, which lets systemd distinguish graceful shutdown
/// from an application failure. Used in both UI and headless modes.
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
  #[cfg(windows)]
  {
    match tokio::signal::windows::ctrl_break() {
      Ok(mut ctrl_break) => tokio::select! {
        r = tokio::signal::ctrl_c() => if r.is_ok() { 130 } else { std::future::pending().await },
        _ = ctrl_break.recv() => 130,
      },
      Err(_) => match tokio::signal::ctrl_c().await {
        Ok(()) => 130,
        Err(_) => std::future::pending().await,
      },
    }
  }
  #[cfg(not(any(unix, windows)))]
  {
    match tokio::signal::ctrl_c().await {
      Ok(()) => 130,
      Err(_) => std::future::pending().await,
    }
  }
}

#[cfg(test)]
#[path = "tests/ui.rs"]
mod tests;
