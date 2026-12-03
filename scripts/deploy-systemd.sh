#!/usr/bin/env bash
# Transactional Linux/systemd upgrade and rollback for sshproxy.
set -Eeuo pipefail
umask 077

usage() {
  cat <<'EOF'
Usage:
  sudo scripts/deploy-systemd.sh upgrade \
    --archive sshproxy-vX.Y.Z-x86_64-unknown-linux-gnu.tar.gz \
    --config /etc/sshproxy/config.yml \
    --health-url http://127.0.0.1:9090/healthz \
    --ready-url http://127.0.0.1:9090/readyz

  sudo scripts/deploy-systemd.sh rollback \
    --backup-dir /var/backups/sshproxy/<snapshot> \
    --config /etc/sshproxy/config.yml \
    --health-url http://127.0.0.1:9090/healthz \
    --ready-url http://127.0.0.1:9090/readyz

Optional for both actions: --service sshproxy --binary /usr/local/bin/sshproxy
Optional for both actions: --smoke-script /usr/local/libexec/sshproxy-e2e-smoke.sh
Optional for upgrade: --backup-root /var/backups/sshproxy

Upgrade verifies the adjacent <archive>.sha256 sidecar, backs up the current
binary and config, atomically installs the new binary, restarts systemd, and
requires both liveness and readiness HTTP endpoints to pass. Any failure after
the binary switch automatically restores the snapshot and restarts the service.
Rollback restores a selected snapshot and first saves the current deployment as
a safety snapshot.
EOF
}

fail() { echo "ERROR: $*" >&2; exit 1; }

[[ $# -ge 1 ]] || { usage >&2; exit 2; }
action="$1"; shift
[[ "$action" == upgrade || "$action" == rollback ]] || { usage >&2; exit 2; }
archive="" backup_dir="" config="" health_url="" ready_url="" smoke_script=""
service="sshproxy" binary="/usr/local/bin/sshproxy" backup_root="/var/backups/sshproxy"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --archive) [[ $# -ge 2 ]] || fail "--archive requires a value"; archive="$2"; shift 2 ;;
    --backup-dir) [[ $# -ge 2 ]] || fail "--backup-dir requires a value"; backup_dir="$2"; shift 2 ;;
    --config) [[ $# -ge 2 ]] || fail "--config requires a value"; config="$2"; shift 2 ;;
    --health-url) [[ $# -ge 2 ]] || fail "--health-url requires a value"; health_url="$2"; shift 2 ;;
    --ready-url) [[ $# -ge 2 ]] || fail "--ready-url requires a value"; ready_url="$2"; shift 2 ;;
    --smoke-script) [[ $# -ge 2 ]] || fail "--smoke-script requires a value"; smoke_script="$2"; shift 2 ;;
    --service) [[ $# -ge 2 ]] || fail "--service requires a value"; service="$2"; shift 2 ;;
    --binary) [[ $# -ge 2 ]] || fail "--binary requires a value"; binary="$2"; shift 2 ;;
    --backup-root) [[ $# -ge 2 ]] || fail "--backup-root requires a value"; backup_root="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) fail "unknown argument: $1" ;;
  esac
done

[[ "$(uname -s)" == Linux ]] || fail "this deployment helper supports Linux/systemd only"
command -v systemctl >/dev/null || fail "systemctl is required"
command -v curl >/dev/null || fail "curl is required"
command -v sha256sum >/dev/null || fail "sha256sum is required"
command -v python3 >/dev/null || fail "python3 is required for safe release extraction"
[[ -n "$config" && -f "$config" && ! -L "$config" ]] || fail "--config must name an existing regular file (not a symlink)"
[[ -n "$health_url" && -n "$ready_url" ]] || fail "--health-url and --ready-url are required for a safe deployment"
if [[ -n "$smoke_script" ]]; then
  [[ -f "$smoke_script" && -x "$smoke_script" && ! -L "$smoke_script" ]] || fail "--smoke-script must be an executable regular file"
  command -v timeout >/dev/null || fail "timeout is required when --smoke-script is used"
fi
[[ -x "$binary" && -f "$binary" && ! -L "$binary" ]] || fail "installed binary must be an executable regular file: $binary"
service_exec="$(systemctl show --property=ExecStart --value "$service")" || fail "cannot inspect ExecStart for $service"
[[ "$service_exec" == *"$binary"* && "$service_exec" == *"-c $config"* ]] || \
  fail "systemd ExecStart for $service does not reference --binary $binary and --config $config"
systemctl is-active --quiet "$service" || fail "service $service must be active before deployment"

run_smoke_script() {
  [[ -z "$smoke_script" ]] && return 0
  local smoke_action="${1:-$action}"
  local timeout_seconds="${SSHPROXY_SMOKE_TIMEOUT_SECONDS:-60}"
  [[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] || fail "SSHPROXY_SMOKE_TIMEOUT_SECONDS must be a positive integer"
  timeout --signal=TERM --kill-after=5 "${timeout_seconds}s" \
    env SSHPROXY_BINARY="$binary" SSHPROXY_CONFIG="$config" SSHPROXY_SERVICE="$service" \
      SSHPROXY_ACTION="$smoke_action" "$smoke_script"
}

wait_for_endpoints() {
  local timeout_seconds="${SSHPROXY_HEALTH_TIMEOUT_SECONDS:-30}"
  [[ "$timeout_seconds" =~ ^[1-9][0-9]*$ ]] || fail "SSHPROXY_HEALTH_TIMEOUT_SECONDS must be a positive integer"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    if systemctl is-active --quiet "$service" \
      && curl --fail --silent --show-error --max-time 2 "$health_url" >/dev/null 2>&1 \
      && curl --fail --silent --show-error --max-time 2 "$ready_url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

atomic_restore_file() {
  local source="$1" destination="$2" temporary
  temporary="$(mktemp "$(dirname "$destination")/.sshproxy-restore.XXXXXX")"
  cp -a "$source" "$temporary"
  mv -f "$temporary" "$destination"
}

if [[ "$action" == upgrade ]]; then
  [[ -n "$archive" && -f "$archive" && ! -L "$archive" ]] || fail "--archive must name an existing regular .tar.gz file"
  [[ "$archive" == *.tar.gz ]] || fail "only official Linux .tar.gz release archives are supported"
  case "$(uname -m)" in
    x86_64) target="x86_64-unknown-linux-gnu" ;;
    aarch64|arm64) target="aarch64-unknown-linux-gnu" ;;
    *) fail "unsupported Linux deployment architecture: $(uname -m)" ;;
  esac
  archive_name="$(basename "$archive")"
  expected_suffix="-${target}.tar.gz"
  [[ "$archive_name" == sshproxy-v*"$expected_suffix" ]] || fail "archive must target this host: sshproxy-vVERSION${expected_suffix}"
  sidecar="${archive}.sha256"
  [[ -f "$sidecar" && ! -L "$sidecar" ]] || fail "matching checksum sidecar not found: $sidecar"
  [[ "$(basename "$sidecar")" == "$(basename "$archive").sha256" ]] || fail "checksum sidecar name does not match archive"
  read -r expected_digest referenced_archive extra_fields < "$sidecar" || fail "checksum sidecar is empty"
  [[ "$expected_digest" =~ ^[0-9a-fA-F]{64}$ ]] || fail "checksum sidecar does not contain a SHA-256 digest"
  [[ "$referenced_archive" == "$(basename "$archive")" && -z "${extra_fields:-}" ]] || fail "checksum sidecar must reference exactly $(basename "$archive")"
  actual_digest="$(sha256sum "$archive" | awk '{print $1}')"
  [[ "${actual_digest,,}" == "${expected_digest,,}" ]] || fail "release archive SHA-256 verification failed"

  work="$(mktemp -d)"
  switched=0
  upgrade_success=0
  on_upgrade_exit() {
    local status=$?
    trap - EXIT
    if (( switched && ! upgrade_success )); then
      echo "Upgrade failed; restoring automatic rollback snapshot $snapshot" >&2
      systemctl stop "$service" || true
      atomic_restore_file "$snapshot/sshproxy" "$binary" || echo "CRITICAL: failed to restore binary from $snapshot" >&2
      atomic_restore_file "$snapshot/config.yml" "$config" || echo "CRITICAL: failed to restore config from $snapshot" >&2
      systemctl start "$service" || echo "CRITICAL: failed to restart $service after rollback" >&2
      wait_for_endpoints || echo "CRITICAL: rollback service did not become healthy; inspect systemd journal" >&2
      run_smoke_script rollback || echo "CRITICAL: previous deployment failed its E2E smoke after automatic rollback" >&2
    fi
    [[ -z "${new_binary_tmp:-}" ]] || rm -f "$new_binary_tmp"
    rm -rf "$work"
    exit "$status"
  }
  trap on_upgrade_exit EXIT
  python3 - "$archive" "$work" <<'PYEXTRACT'
import pathlib, sys, tarfile
archive, destination = sys.argv[1:]
with tarfile.open(archive, "r:gz") as source:
    members = source.getmembers()
    roots = set()
    for member in members:
        path = pathlib.PurePosixPath(member.name)
        if path.is_absolute() or not path.parts or ".." in path.parts:
            raise SystemExit(f"unsafe path in release archive: {member.name}")
        roots.add(path.parts[0])
        if not (member.isdir() or member.isfile()):
            raise SystemExit(f"unsupported link or special file in release archive: {member.name}")
    if len(roots) != 1:
        raise SystemExit(f"release archive must have exactly one top-level directory, found: {sorted(roots)}")
    source.extractall(destination, members=members)
PYEXTRACT
  mapfile -t candidates < <(find "$work" -type f -name sshproxy -print)
  [[ "${#candidates[@]}" -eq 1 && -x "${candidates[0]}" ]] || fail "archive must contain exactly one executable named sshproxy"
  candidate="${candidates[0]}"
  new_version="$("$candidate" --version)"
  [[ "$new_version" == sshproxy\ * ]] || fail "unexpected candidate version output: $new_version"
  archive_version="${archive_name#sshproxy-v}"
  archive_version="${archive_version%$expected_suffix}"
  [[ "$new_version" == "sshproxy $archive_version" ]] || fail "archive name/version mismatch: archive=$archive_version binary=$new_version"

  mkdir -p "$backup_root"
  chmod 700 "$backup_root"
  snapshot="$(mktemp -d "$backup_root/upgrade-$(date -u +%Y%m%dT%H%M%SZ).XXXXXX")"
  cp -a "$binary" "$snapshot/sshproxy"
  cp -a "$config" "$snapshot/config.yml"
  old_version="$("$binary" --version 2>/dev/null || echo unknown)"
  archive_sha="$(sha256sum "$archive" | awk '{print $1}')"
  {
    printf 'service=%s\n' "$service"
    printf 'binary=%s\n' "$binary"
    printf 'config=%s\n' "$config"
    printf 'old_version=%s\n' "$old_version"
    printf 'new_version=%s\n' "$new_version"
    printf 'archive_sha256=%s\n' "$archive_sha"
    printf 'target=%s\n' "$target"
    printf 'binary_sha256=%s\n' "$(sha256sum "$snapshot/sshproxy" | awk '{print $1}')"
    printf 'config_sha256=%s\n' "$(sha256sum "$snapshot/config.yml" | awk '{print $1}')"
  } > "$snapshot/metadata"
  chmod 600 "$snapshot/metadata"


  new_binary_tmp="$(dirname "$binary")/.sshproxy-new.$$"
  install -m 0755 "$candidate" "$new_binary_tmp"
  switched=1
  mv -f "$new_binary_tmp" "$binary"
  systemctl restart "$service"
  wait_for_endpoints || fail "new release did not become healthy and ready within ${SSHPROXY_HEALTH_TIMEOUT_SECONDS:-30} seconds"
  run_smoke_script || fail "post-upgrade end-to-end smoke script failed"
  upgrade_success=1
  switched=0
  trap - EXIT
  [[ -z "${new_binary_tmp:-}" ]] || rm -f "$new_binary_tmp"
  rm -rf "$work"
  echo "Upgrade successful: $old_version -> $new_version"
  echo "Rollback snapshot: $snapshot"
  exit 0
fi

# Explicit rollback. Keep a safety copy of the current deployment first.
[[ -n "$backup_dir" && -d "$backup_dir" && ! -L "$backup_dir" ]] || fail "--backup-dir must name an existing snapshot directory"
[[ -f "$backup_dir/sshproxy" && ! -L "$backup_dir/sshproxy" ]] || fail "snapshot binary is missing or unsafe"
[[ -f "$backup_dir/config.yml" && ! -L "$backup_dir/config.yml" ]] || fail "snapshot config is missing or unsafe"
[[ -f "$backup_dir/metadata" && ! -L "$backup_dir/metadata" ]] || fail "snapshot metadata is missing or unsafe"
grep -Fxq "service=$service" "$backup_dir/metadata" || fail "snapshot service does not match $service"
grep -Fxq "binary=$binary" "$backup_dir/metadata" || fail "snapshot binary path does not match $binary"
grep -Fxq "config=$config" "$backup_dir/metadata" || fail "snapshot config path does not match $config"
expected_binary_sha="$(sed -n 's/^binary_sha256=//p' "$backup_dir/metadata")"
expected_config_sha="$(sed -n 's/^config_sha256=//p' "$backup_dir/metadata")"
[[ "$expected_binary_sha" =~ ^[0-9a-fA-F]{64}$ && "$expected_config_sha" =~ ^[0-9a-fA-F]{64}$ ]] || fail "snapshot metadata has invalid file digests"
[[ "$(sha256sum "$backup_dir/sshproxy" | awk '{print $1}')" == "$expected_binary_sha" ]] || fail "snapshot binary checksum mismatch"
[[ "$(sha256sum "$backup_dir/config.yml" | awk '{print $1}')" == "$expected_config_sha" ]] || fail "snapshot config checksum mismatch"
mkdir -p "$backup_root"
chmod 700 "$backup_root"
safety="$(mktemp -d "$backup_root/pre-rollback-$(date -u +%Y%m%dT%H%M%SZ).XXXXXX")"
cp -a "$binary" "$safety/sshproxy"
cp -a "$config" "$safety/config.yml"
printf 'service=%s\nbinary=%s\nconfig=%s\nbinary_sha256=%s\nconfig_sha256=%s\n' \
  "$service" "$binary" "$config" \
  "$(sha256sum "$safety/sshproxy" | awk '{print $1}')" \
  "$(sha256sum "$safety/config.yml" | awk '{print $1}')" > "$safety/metadata"
rollback_committed=0
on_rollback_exit() {
  local status=$?
  trap - EXIT
  if (( ! rollback_committed )); then
    echo "Explicit rollback did not complete; restoring pre-rollback safety snapshot $safety" >&2
    systemctl stop "$service" || true
    atomic_restore_file "$safety/sshproxy" "$binary" || echo "CRITICAL: failed to restore safety binary" >&2
    atomic_restore_file "$safety/config.yml" "$config" || echo "CRITICAL: failed to restore safety config" >&2
    systemctl start "$service" || echo "CRITICAL: failed to restart $service" >&2
    wait_for_endpoints || echo "CRITICAL: safety deployment did not become healthy" >&2
  fi
  exit "$status"
}
trap on_rollback_exit EXIT

systemctl stop "$service" || true
atomic_restore_file "$backup_dir/sshproxy" "$binary"
atomic_restore_file "$backup_dir/config.yml" "$config"
if ! systemctl start "$service" || ! wait_for_endpoints || ! run_smoke_script; then
  echo "Rollback target failed health checks; restoring pre-rollback safety snapshot $safety" >&2
  systemctl stop "$service" || true
  atomic_restore_file "$safety/sshproxy" "$binary"
  atomic_restore_file "$safety/config.yml" "$config"
  systemctl start "$service"
  rollback_committed=1
  wait_for_endpoints || fail "pre-rollback deployment was restored but did not become healthy"
  run_smoke_script || fail "pre-rollback deployment was restored but its smoke script failed"
  fail "rollback target failed; previous deployment restored from safety snapshot"
fi
rollback_committed=1
trap - EXIT

echo "Rollback successful from snapshot: $backup_dir"
echo "Pre-rollback safety snapshot: $safety"
