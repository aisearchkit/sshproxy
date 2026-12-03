#!/usr/bin/env python3
"""Verify sshproxy release archives against their adjacent SHA-256 sidecars."""

from __future__ import annotations

import hashlib
import re
import sys
from pathlib import Path

ARCHIVE_SUFFIXES = (".tar.gz", ".zip")
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_directory(directory: Path) -> list[Path]:
    if not directory.is_dir():
        raise ValueError(f"not a directory: {directory}")

    archives = {
        path.name: path
        for path in directory.iterdir()
        if path.is_file() and path.name.endswith(ARCHIVE_SUFFIXES)
    }
    sidecars = sorted(directory.glob("*.sha256"))
    if not archives:
        raise ValueError(f"no .tar.gz or .zip release archives found in {directory}")
    if not sidecars:
        raise ValueError(f"no .sha256 sidecars found in {directory}")

    verified: list[Path] = []
    seen_archives: set[str] = set()
    for sidecar in sidecars:
        if sidecar.is_symlink() or not sidecar.is_file():
            raise ValueError(f"checksum sidecar is not a regular file: {sidecar.name}")
        archive_name = sidecar.name.removesuffix(".sha256")
        archive = archives.get(archive_name)
        if archive is None:
            raise ValueError(f"checksum sidecar has no matching archive: {sidecar.name}")
        if archive.is_symlink():
            raise ValueError(f"release archive must not be a symlink: {archive.name}")
        fields = sidecar.read_text(encoding="ascii").split()
        if not fields or not SHA256_RE.fullmatch(fields[0]):
            raise ValueError(f"invalid SHA-256 sidecar format: {sidecar.name}")
        expected = fields[0].lower()
        actual = _sha256(archive)
        if actual != expected:
            raise ValueError(f"SHA-256 mismatch for {archive.name}: expected {expected}, got {actual}")
        verified.append(archive)
        seen_archives.add(archive_name)
        print(f"OK {archive.name} ({actual})")

    missing = sorted(set(archives) - seen_archives)
    if missing:
        raise ValueError("release archives missing SHA-256 sidecars: " + ", ".join(missing))
    return verified


def main(argv: list[str]) -> int:
    directory = Path(argv[1]) if len(argv) > 1 else Path.cwd()
    try:
        verified = verify_directory(directory)
    except (OSError, UnicodeError, ValueError) as error:
        print(f"checksum verification failed: {error}", file=sys.stderr)
        return 1
    print(f"Verified {len(verified)} release archive(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
