#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

report="$(mktemp)"
trap 'rm -f "$report"' EXIT

# Inspect the full RustSec report and whitelist only the exact reviewed informational
# notices below; never suppress all warnings or vulnerabilities globally.
cargo audit --json >"$report"
python3 - "$report" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    report = json.load(source)

vulnerabilities = report.get("vulnerabilities", {})
if vulnerabilities.get("found") or vulnerabilities.get("count", 0):
    print("Dependency audit found one or more known vulnerabilities:", file=sys.stderr)
    for item in vulnerabilities.get("list", []):
        advisory = item.get("advisory", {})
        package = item.get("package", {})
        print(f"  {advisory.get('id')} {package.get('name')} {package.get('version')}", file=sys.stderr)
    sys.exit(1)

warnings = report.get("warnings", {})
observed = []
for category, entries in warnings.items():
    for item in entries:
        advisory = item.get("advisory") or {}
        package = item.get("package") or {}
        observed.append((
            category,
            item.get("kind"),
            advisory.get("id"),
            package.get("name"),
            package.get("version"),
        ))

# Exact, reviewed informational notices only: chrono is wasm32-only and
# pin-project-lite is already pinned transitively in Cargo.lock. A yanked
# release cannot be selected by a fresh resolver, but existing lockfiles remain
# reproducible; keep this exception version-specific and re-review on upgrades.
allowed = {
    ("unmaintained", "unmaintained", "RUSTSEC-2026-0543", "chrono", "0.4.45"),
    ("yanked", "yanked", None, "pin-project-lite", "0.2.17"),
}
if any(item not in allowed for item in observed) or len(observed) > len(allowed):
    print("Dependency audit reported an unreviewed warning:", file=sys.stderr)
    for item in observed:
        print("  " + " / ".join(str(part) for part in item), file=sys.stderr)
    sys.exit(1)

if observed:
    for item in observed:
        print("Allowed reviewed dependency notice: " + " / ".join(str(part) for part in item))
else:
    print("No RustSec vulnerabilities or informational warnings found.")
PY

# chrono is pulled by russh-util only for wasm32. Guard the native release targets
# explicitly so a future dependency/feature change cannot silently widen the exception.
for target in \
  x86_64-unknown-linux-gnu \
  aarch64-unknown-linux-gnu \
  x86_64-unknown-linux-musl \
  aarch64-unknown-linux-musl \
  x86_64-apple-darwin \
  aarch64-apple-darwin \
  x86_64-pc-windows-msvc; do
  tree="$(cargo tree -i chrono --target "$target" --edges normal 2>&1)"
  if grep -qE '(^|[[:space:]])chrono v' <<<"$tree"; then
    printf 'Unexpected chrono dependency in native release target %s:\n%s\n' "$target" "$tree" >&2
    exit 1
  fi
done

printf '%s\n' 'Native release targets do not include chrono.'
