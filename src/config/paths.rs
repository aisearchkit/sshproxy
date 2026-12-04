use std::path::PathBuf;

use serde::{Deserialize, Deserializer, de::Error as DeError};

/// Expands a leading `~` to `$HOME` and any `$VAR`/`${VAR}` references, the way a
/// shell would — but our config file values never actually pass through a shell, so
/// without this a path like `$HOME/.ssh/id_ed25519` in the config is taken completely
/// literally and fails to open.
pub(super) fn expand_path(s: &str) -> Result<PathBuf, String> {
  fn expand_var(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("Environment variable `{name}` is not set"))
  }

  let mut result = String::with_capacity(s.len());
  let mut chars = s.chars().peekable();
  while let Some(c) = chars.next() {
    if c != '$' {
      result.push(c);
      continue;
    }
    if chars.peek() == Some(&'{') {
      chars.next();
      let mut name = String::new();
      let mut closed = false;
      for next in chars.by_ref() {
        if next == '}' {
          closed = true;
          break;
        }
        name.push(next);
      }
      if !closed || name.is_empty() {
        return Err("Invalid environment variable expansion; expected `${NAME}`".to_owned());
      }
      result.push_str(&expand_var(&name)?);
    } else {
      let mut name = String::new();
      while let Some(&c) = chars.peek() {
        if c.is_alphanumeric() || c == '_' {
          name.push(c);
          chars.next();
        } else {
          break;
        }
      }
      if name.is_empty() {
        result.push('$'); // a lone `$` with nothing that looks like a name after it
      } else {
        result.push_str(&expand_var(&name)?);
      }
    }
  }

  if result == "~" || result.starts_with("~/") {
    let home = expand_var("HOME").map_err(|_| "Cannot expand `~': `HOME' is not set".to_owned())?;
    result = if result == "~" {
      home
    } else {
      format!("{home}{}", &result[1..])
    };
  }

  Ok(PathBuf::from(result))
}

pub(super) fn deserialize_nonempty_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
  let value = String::deserialize(deserializer)?;
  if value.trim().is_empty() {
    return Err(D::Error::custom("value must not be empty"));
  }
  Ok(value)
}

pub(super) fn deserialize_nonempty_string_opt<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<String>, D::Error> {
  Option::<String>::deserialize(deserializer)?
    .map(|value| {
      if value.trim().is_empty() {
        Err(D::Error::custom("value must not be empty"))
      } else {
        Ok(value)
      }
    })
    .transpose()
}

pub(super) fn deserialize_expanded_path<'de, D: Deserializer<'de>>(deserializer: D) -> Result<PathBuf, D::Error> {
  let raw = String::deserialize(deserializer)?;
  if raw.trim().is_empty() {
    return Err(D::Error::custom("path must not be empty"));
  }
  expand_path(&raw).map_err(D::Error::custom)
}

pub(super) fn deserialize_expanded_path_opt<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> Result<Option<PathBuf>, D::Error> {
  match Option::<String>::deserialize(deserializer)? {
    Some(raw) if raw.trim().is_empty() => Err(D::Error::custom("path must not be empty")),
    Some(raw) => expand_path(&raw).map(Some).map_err(D::Error::custom),
    None => Ok(None),
  }
}
