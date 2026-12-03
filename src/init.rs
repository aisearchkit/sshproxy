//! `sshproxy init`: an interactive setup wizard. Prompts for the handful of values
//! every config needs (SSH server/user/key, proxy listen addresses), and can fetch
//! the server's host key itself -- the same "connect, capture the offered key during
//! the handshake, don't bother authenticating" trick `ssh-keyscan` uses -- so people
//! don't have to go find a separate tool just to populate
//! `ssh.server_public_key_file`.

use std::future::Future;
use std::io::{self, Write};
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use russh::client;
use russh::keys::ssh_key::PublicKey;
use tokio::net::TcpStream;

use crate::inet_addr::InetAddrOptPort;

fn prompt(question: &str, default: Option<&str>) -> String {
  loop {
    match default {
      Some(d) => print!("{question} [{d}]: "),
      None => print!("{question}: "),
    }
    let _ = io::stdout().flush();
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
      return default.unwrap_or_default().to_owned();
    }
    let trimmed = line.trim();
    if !trimmed.is_empty() {
      return trimmed.to_owned();
    }
    if let Some(d) = default {
      return d.to_owned();
    }
    println!("This value is required.");
  }
}

fn prompt_yes_no(question: &str, default_yes: bool) -> bool {
  let hint = if default_yes { "Y/n" } else { "y/N" };
  loop {
    print!("{question} [{hint}]: ");
    let _ = io::stdout().flush();
    let mut line = String::new();
    if io::stdin().read_line(&mut line).is_err() {
      return default_yes;
    }
    match line.trim().to_ascii_lowercase().as_str() {
      "" => return default_yes,
      "y" | "yes" => return true,
      "n" | "no" => return false,
      _ => println!("Please answer y or n."),
    }
  }
}

fn home_dir() -> Result<String, String> {
  std::env::var("HOME").map_err(|_| "`HOME' is not set; can't guess default paths".to_owned())
}

/// The first of the usual OpenSSH key file names that actually exists, offered as
/// the default so most people can just hit enter.
fn guess_identity_file(home: &str) -> Option<String> {
  ["id_ed25519", "id_rsa", "id_ecdsa"]
    .into_iter()
    .map(|name| format!("{home}/.ssh/{name}"))
    .find(|path| Path::new(path).exists())
}

/// A `Handler` that does nothing except record whatever host key the server offers
/// during the key exchange and accept it unconditionally -- enough to complete the
/// handshake far enough to see the key, without ever authenticating. This is
/// intentionally the same trust model as `ssh-keyscan`: it lets you *capture* a key,
/// it does not verify you're actually talking to the server you think you are. The
/// person running `init` is expected to sanity-check the result themselves (e.g.
/// against the fingerprint the server operator publishes).
struct KeyCaptureHandler {
  captured: Arc<Mutex<Option<PublicKey>>>,
}

impl client::Handler for KeyCaptureHandler {
  type Error = russh::Error;

  fn check_server_key(
    &mut self,
    server_public_key: &russh::keys::PublicKeyOrCertificate,
  ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
    *self.captured.lock().unwrap() = Some(server_public_key.public_key());
    std::future::ready(Ok(true))
  }
}

async fn fetch_host_key(host: &str, port: u16, timeout: Duration) -> Result<PublicKey, String> {
  let addr = format!("{host}:{port}");
  let stream = tokio::time::timeout(timeout, TcpStream::connect(&addr))
    .await
    .map_err(|_| format!("Connecting to {addr} timed out"))?
    .map_err(|e| format!("Failed to connect to {addr}: {e}"))?;
  let captured = Arc::new(Mutex::new(None));
  let handler = KeyCaptureHandler {
    captured: captured.clone(),
  };
  // Use russh's supported host-key preference list rather than forcing Ed25519:
  // older production SSH servers may only offer RSA/ECDSA host keys.
  let config = Arc::new(client::Config::default());
  tokio::time::timeout(timeout, client::connect_stream(config, stream, handler))
    .await
    .map_err(|_| "SSH handshake timed out".to_owned())?
    .map_err(|e| format!("SSH handshake failed: {e}"))?;
  captured
    .lock()
    .unwrap()
    .take()
    .ok_or_else(|| "The server completed the handshake without offering a host key".to_owned())
}

struct ConfigInputs {
  http_listen: String,
  socks5_listen: String,
  user: String,
  identity_file: String,
  server: String,
  server_public_key_file: String,
}

fn yaml_quote(value: &str) -> String {
  format!("'{}'", value.replace('\'', "''"))
}

fn render_config(i: &ConfigInputs) -> String {
  let mut out = String::new();
  out.push_str("proxy:\n");
  out.push_str("  http:\n");
  out.push_str(&format!("    listen: {}\n", yaml_quote(&i.http_listen)));
  out.push_str("  socks5:\n");
  out.push_str(&format!("    listen: {}\n", yaml_quote(&i.socks5_listen)));
  out.push_str("  #max_connections: 1024\n");
  out.push_str("  #allow_unauthenticated_remote: true  # only behind a restrictive firewall\n");
  out.push_str("ssh:\n");
  out.push_str(&format!("  user: {}\n", yaml_quote(&i.user)));
  out.push_str(&format!("  identity_file: {}\n", yaml_quote(&i.identity_file)));
  out.push_str(&format!("  server: {}\n", yaml_quote(&i.server)));
  out.push_str(&format!(
    "  server_public_key_file: {}\n",
    yaml_quote(&i.server_public_key_file)
  ));
  out
}

/// Install a generated config atomically with owner-only permissions on Unix.
/// The create_new temporary file avoids following a pre-existing symlink at the
/// staging path; rename then replaces the confirmed-overwrite destination.
fn write_config_file(path: &Path, contents: &str) -> Result<(), String> {
  use std::fs::OpenOptions;
  use std::sync::atomic::{AtomicU64, Ordering};

  static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);
  let file_name = path
    .file_name()
    .ok_or_else(|| format!("Invalid config path: {}", path.display()))?;
  let mut temp_path = None;
  let mut temp_file = None;
  for _ in 0..32 {
    let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
    let candidate = path.with_file_name(format!(
      ".{}.{}.{}.tmp",
      file_name.to_string_lossy(),
      std::process::id(),
      id
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
      use std::os::unix::fs::OpenOptionsExt;
      options.mode(0o600);
    }
    match options.open(&candidate) {
      Ok(file) => {
        temp_path = Some(candidate);
        temp_file = Some(file);
        break;
      }
      Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
      Err(error) => return Err(format!("Failed to create config staging file: {error}")),
    }
  }
  let temp_path = temp_path.ok_or_else(|| "Could not allocate a unique config staging file".to_owned())?;
  let mut temp_file = temp_file.expect("staging path and file are created together");
  let write_result = (|| -> std::io::Result<()> {
    temp_file.write_all(contents.as_bytes())?;
    temp_file.sync_all()?;
    drop(temp_file);
    std::fs::rename(&temp_path, path)
  })();
  if let Err(error) = write_result {
    // Windows cannot atomically replace an existing destination with rename.
    #[cfg(windows)]
    if path.exists() {
      std::fs::remove_file(path)
        .map_err(|remove_error| format!("Failed to replace config file {}: {remove_error}", path.display()))?;
      std::fs::rename(&temp_path, path)
        .map_err(|rename_error| format!("Failed to install config file {}: {rename_error}", path.display()))?;
      return Ok(());
    }
    let _ = std::fs::remove_file(&temp_path);
    return Err(format!("Failed to install config file {}: {error}", path.display()));
  }
  Ok(())
}

pub async fn run() -> Result<(), String> {
  println!("sshproxy init -- answer a few questions to generate a config file.");
  println!("Press enter to accept the default shown in [brackets].\n");

  let home = home_dir()?;

  let server_input = prompt("SSH server address (host or host:port)", None);
  let server_addr = InetAddrOptPort::from_str(&server_input)
    .map_err(|e| format!("Invalid server address: {e}"))?
    .with_default_port(22);
  let host = server_addr.host.to_string();
  let port = server_addr.port;

  let default_user = std::env::var("USER").ok();
  let user = prompt("SSH username", default_user.as_deref());

  let default_identity = guess_identity_file(&home);
  let identity_file = prompt("Path to your SSH private key", default_identity.as_deref());

  let http_listen = prompt("HTTP proxy listen address", Some("127.0.0.1:2080"));
  let socks5_listen = prompt("SOCKS5 proxy listen address", Some("127.0.0.1:3080"));

  let file_host = host.replace([':', '/', '\\'], "_");
  let default_pubkey_path = format!("{home}/.ssh/server-{file_host}.pubkey");
  println!();
  let server_public_key_file = if prompt_yes_no(
    &format!("Fetch {host}:{port} SSH host key now and save it to {default_pubkey_path}?"),
    true,
  ) {
    println!("Connecting to {host}:{port} to read its host key...");
    match fetch_host_key(&host, port, Duration::from_secs(10)).await {
      Ok(key) => {
        let openssh = key
          .to_openssh()
          .map_err(|e| format!("Failed to encode the host key: {e}"))?;
        if let Some(parent) = Path::new(&default_pubkey_path).parent() {
          std::fs::create_dir_all(parent).map_err(|e| format!("Failed to create {parent:?}: {e}"))?;
        }
        std::fs::write(&default_pubkey_path, format!("{openssh}\n"))
          .map_err(|e| format!("Failed to write {default_pubkey_path}: {e}"))?;
        println!("Saved the offered host key to {default_pubkey_path}.");
        println!("Verify its fingerprint with the SSH server administrator before trusting it.");
        default_pubkey_path
      }
      Err(e) => {
        println!("Couldn't fetch the host key automatically: {e}");
        prompt("Path to the verified SSH server public key file", None)
      }
    }
  } else {
    prompt("Path to the verified SSH server public key file", None)
  };
  if !Path::new(&server_public_key_file).is_file() {
    return Err(format!(
      "SSH server public key file does not exist: {server_public_key_file}"
    ));
  }
  let pinned_key = russh::keys::PublicKey::read_openssh_file(&server_public_key_file)
    .map_err(|e| format!("Invalid SSH server public key file `{server_public_key_file}`: {e}"))?;
  println!(
    "SSH host key SHA-256 fingerprint: {}",
    pinned_key.fingerprint(russh::keys::ssh_key::HashAlg::Sha256)
  );
  if !prompt_yes_no(
    "Have you verified this fingerprint with the SSH server administrator over a trusted channel?",
    false,
  ) {
    return Err("Host-key fingerprint was not verified; no sshproxy config was written".to_owned());
  }

  println!();
  let config_path = prompt("Write the config to", Some(&format!("{home}/sshproxy.yml")));
  if Path::new(&config_path).exists()
    && !prompt_yes_no(&format!("{config_path} already exists -- overwrite it?"), false)
  {
    return Err("Not overwriting the existing config file; nothing was written.".to_owned());
  }

  let config = ConfigInputs {
    http_listen,
    socks5_listen,
    user,
    identity_file,
    server: format!("{host}:{port}"),
    server_public_key_file,
  };
  let config_path_ref = Path::new(&config_path);
  if let Some(parent) = config_path_ref.parent()
    && !parent.as_os_str().is_empty()
  {
    std::fs::create_dir_all(parent).map_err(|e| format!("Failed to create config directory {parent:?}: {e}"))?;
  }
  write_config_file(config_path_ref, &render_config(&config))?;

  println!("\nWrote {config_path}. Try it with:\n  sshproxy -c {config_path}");
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::path::PathBuf;

  #[test]
  fn generated_config_is_minimal_valid_yaml_and_requires_host_pinning() {
    let input = ConfigInputs {
      http_listen: "127.0.0.1:2080".to_owned(),
      socks5_listen: "127.0.0.1:3080".to_owned(),
      user: "ops'admin".to_owned(),
      identity_file: "/home/ops/.ssh/id_ed25519".to_owned(),
      server: "ssh.example.net:22".to_owned(),
      server_public_key_file: "/home/ops/.ssh/ssh.example.net.pub".to_owned(),
    };
    let yaml = render_config(&input);
    let parsed = crate::config::Config::read_from(yaml.as_bytes()).unwrap();
    assert_eq!(parsed.ssh.user, "ops'admin");
    assert_eq!(
      parsed.ssh.server_public_key_file,
      PathBuf::from("/home/ops/.ssh/ssh.example.net.pub")
    );
    assert_eq!(parsed.proxy.http.unwrap().listen_addr.to_string(), "127.0.0.1:2080");
    assert_eq!(parsed.proxy.socks5.unwrap().listen_addr.to_string(), "127.0.0.1:3080");
    assert_eq!(parsed.proxy.max_connections, None);
    assert!(!parsed.proxy.allow_unauthenticated_remote);
  }

  #[cfg(unix)]
  #[test]
  fn generated_config_is_owner_only_and_atomically_replaces_existing_file() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};

    let unique = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let directory = std::env::temp_dir().join(format!("sshproxy-init-test-{}-{unique}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("config.yml");
    std::fs::write(&path, "old config\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

    write_config_file(&path, "new config\n").unwrap();

    assert_eq!(std::fs::read_to_string(&path).unwrap(), "new config\n");
    assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(
      std::fs::read_dir(&directory).unwrap().count(),
      1,
      "temporary file must be renamed away"
    );
    std::fs::remove_dir_all(directory).unwrap();
  }
}
