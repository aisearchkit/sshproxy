use std::path::PathBuf;
use std::str::FromStr;

use clap::{Parser, ValueEnum};

#[derive(Copy, Clone, PartialEq, ValueEnum, Default)]
pub(super) enum LogFormat {
  /// Default env_logger format
  #[default]
  Default,
  /// Systemd-compatible format
  Systemd,
}

impl FromStr for LogFormat {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    match s {
      "default" => Ok(LogFormat::Default),
      "systemd" => Ok(LogFormat::Systemd),
      _ => Err("Unsupported log format".to_owned()),
    }
  }
}

#[derive(Parser)]
#[command(
  version,
  about = "An SSH-tunneled HTTP/SOCKS5 forward proxy. Run `sshproxy init` for an interactive setup wizard."
)]
pub(super) struct Args {
  /// Configuration file
  #[arg(long = "config", short = 'c', value_name = "FILE")]
  pub(super) config_path: PathBuf,
  /// Log format
  #[arg(long = "log-format", value_name = "FORMAT", value_enum, default_value_t)]
  pub(super) log_format: LogFormat,
  /// Append logs to a daily-rotated file (for example, ./logs/sshproxy.log)
  #[arg(long = "log-file", value_name = "FILE")]
  pub(super) log_file: Option<PathBuf>,
  /// Plain log output on stderr: no screen clearing, no status bar. Implied when stderr
  /// is not a terminal or `--log-format systemd` is used
  #[arg(long = "no-ui", visible_alias = "noui")]
  pub(super) no_ui: bool,
}
