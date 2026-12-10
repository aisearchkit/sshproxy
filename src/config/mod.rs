//! Strict YAML configuration schema and validated runtime configuration.
//!
//! Parsing/validation helpers, proxy settings and SSH settings live in focused
//! child modules; callers continue to use `crate::config` as the stable facade.

use serde::Deserialize;
use std::{fs::File, io::Read, path::Path};
#[cfg(test)]
use std::{path::PathBuf, str::FromStr, time::Duration};

mod duration;
#[cfg(test)]
use duration::{ConfigBytes, ConfigDuration};
mod paths;
mod proxy;
mod ssh;
#[cfg(test)]
use paths::expand_path;

pub use proxy::*;
pub use ssh::*;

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
#[path = "../tests/config.rs"]
mod tests;
