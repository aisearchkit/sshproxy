use super::render::{bytes, graph, session_line, strip_ansi};
use super::*;
use crate::metrics::{ConnStats, Snapshot};
use unicode_width::UnicodeWidthStr;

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
      ssh_channel_open_in_flight: 0,
      ssh_channel_close_in_flight: 0,
      ssh_channel_close_completed: 0,
      ssh_channel_close_errors: 0,
      ssh_channel_close_timeouts: 0,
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
    debug_enabled: false,
    capture_status: None,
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
  assert!(
    lines[0].contains("ONLINE") && lines[0].contains("session #3 up 1h02m"),
    "{}",
    lines[0]
  );
  assert!(lines[0].contains("reconnects 2"), "{}", lines[0]);
  assert!(
    lines[1].contains("HTTP 127.0.0.1:8080  2 active · 120 total · 0 failed"),
    "{}",
    lines[1]
  );
  assert!(lines[1].contains("SOCKS5 127.0.0.1:1080  5 active"), "{}", lines[1]);
  assert!(
    lines[2].contains("1.50 KB/s") && lines[2].contains("3.00 MB/s"),
    "{}",
    lines[2]
  );
  assert!(lines[2].contains("▲ 12.00 MB ▼ 3.00 GB"), "{}", lines[2]);
}

#[test]
fn alert_status_line_shows_active_alert_and_counts_down() {
  let mut v = view();
  v.alert = Some(ActiveAlert {
    level: Level::Warn,
    text: "something odd".to_owned(),
    remaining: Duration::from_secs(29) + Duration::from_millis(400),
  });
  v.more_alerts = 2;
  let line = strip_ansi(&render_bar(&v, 100)[3]);
  assert!(line.contains("WARN 30s +2"), "{line}");
  assert!(line.contains("something odd"), "{line}");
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
      drawn_top_rows: 0,
    }),
    alerts: Mutex::new(Vec::new()),
    info: Mutex::new(Info::default()),
    redraw: AtomicBool::new(false),
    active: AtomicBool::new(false),
    bar_top: AtomicU16::new(0),
    debug_enabled: AtomicBool::new(false),
    default_log_level: log::LevelFilter::Info,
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
fn dashboard_events_keep_clock_and_message_without_logger_prefix() {
  let event = "[2026-12-13T11:10:01.130987+08:00 INFO  sshproxy::proxy_http] CONNECT skyeye.chinaunicom.cn:443 · 5ms";
  assert_eq!(
    compact_event(event),
    "11:10:01  CONNECT skyeye.chinaunicom.cn:443 · 5ms"
  );
}

#[test]
fn dashboard_events_handle_plain_and_ansi_lines() {
  assert_eq!(compact_event("  plain event  "), "plain event");
  assert_eq!(
    compact_event("\x1b[32m[2026-12-13T01:02:03.999+08:00 INFO app] connected\x1b[0m"),
    "01:02:03  connected"
  );
}

#[test]
fn dashboard_keeps_connection_and_traffic_metrics_in_the_bottom_status_area() {
  let lines = render::render_dashboard(&view(), 160).join("\\n");
  assert!(lines.contains("SSH CHANNELS"));
  assert!(lines.contains("PROCESS"));
  assert!(!lines.contains("CONNECTIONS"));
  assert!(!lines.contains("UPLOAD"));
  assert!(!lines.contains("DOWNLOAD"));
  assert!(!lines.contains("KB/s"));
}
