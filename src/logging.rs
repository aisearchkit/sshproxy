use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use log::Level;
use tracing_appender::non_blocking::ErrorCounter;
use tracing_appender::rolling::{RollingFileAppender, Rotation};

use crate::ui;

/// Sends each formatted log line to the normal output and the background file appender.
/// The file side is non-blocking, so slow disk I/O does not stall Tokio tasks.
pub(super) struct TeeLogWriter {
  pub(super) output: Box<dyn Write + Send>,
  pub(super) file: tracing_appender::non_blocking::NonBlocking,
}

impl Write for TeeLogWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.output.write_all(buf)?;
    self.file.write_all(buf)?;
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.output.flush()?;
    self.file.flush()
  }
}

pub(super) fn report_dropped_log_lines(counter: Option<&ErrorCounter>, ui: Option<&Arc<ui::Ui>>) {
  let dropped = counter.map_or(0, ErrorCounter::dropped_lines);
  if dropped == 0 {
    return;
  }
  let message = format!("file log queue was saturated; {dropped} log lines were dropped");
  if let Some(ui) = ui {
    ui.push_alert(Level::Warn, &message);
  } else {
    eprintln!("WARNING: {message}");
  }
}

pub(super) fn rolling_log_appender(path: &Path) -> io::Result<RollingFileAppender> {
  let parent = path
    .parent()
    .filter(|p| !p.as_os_str().is_empty())
    .unwrap_or(Path::new("."));
  let prefix = path
    .file_stem()
    .filter(|value| !value.is_empty())
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "log file path must include a filename"))?
    .to_string_lossy()
    .into_owned();
  let suffix = path.extension().map(|value| value.to_string_lossy().into_owned());
  let mut builder = RollingFileAppender::builder()
    .rotation(Rotation::DAILY)
    .filename_prefix(prefix);
  if let Some(suffix) = suffix {
    builder = builder.filename_suffix(suffix);
  }
  builder.build(parent).map_err(io::Error::other)
}
