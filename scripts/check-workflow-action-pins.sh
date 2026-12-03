#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

failed=0
while IFS= read -r line; do
  reference="${line#*uses:}"
  reference="${reference%%#*}"
  reference="$(xargs <<<"$reference")"
  [[ "$reference" == ./* ]] && continue
  revision="${reference##*@}"
  if [[ ! "$revision" =~ ^[0-9a-f]{40}$ ]]; then
    printf 'GitHub Action is not pinned to a full immutable commit SHA: %s\n' "$reference" >&2
    failed=1
  fi
done < <(grep -hE '^[[:space:]]*-?[[:space:]]*uses:' .github/workflows/*.yml)

if [[ "$failed" -ne 0 ]]; then
  exit 1
fi

printf '%s\n' 'All third-party GitHub Actions are pinned to full commit SHAs.'
