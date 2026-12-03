#!/usr/bin/env python3
"""Unit tests for release archive checksum verification."""

import hashlib
import tempfile
import unittest
from pathlib import Path

from verify_release_checksums import verify_directory


class VerifyReleaseChecksumsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="sshproxy-checksum-test-")
        self.directory = Path(self.temp.name)
        self.archive = self.directory / "sshproxy-v0.0.11-x86_64-unknown-linux-gnu.tar.gz"
        self.sidecar = self.directory / f"{self.archive.name}.sha256"
        self.archive.write_bytes(b"test release archive bytes")
        self.sidecar.write_text(hashlib.sha256(self.archive.read_bytes()).hexdigest() + "  " + self.archive.name + "\n")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_verifies_matching_archive_and_sidecar(self) -> None:
        self.assertEqual(verify_directory(self.directory), [self.archive])

    def test_rejects_modified_archive(self) -> None:
        self.archive.write_bytes(b"modified archive")
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            verify_directory(self.directory)

    def test_rejects_archive_without_sidecar(self) -> None:
        (self.directory / "second-platform.zip").write_bytes(b"second archive")
        with self.assertRaisesRegex(ValueError, "missing SHA-256 sidecars"):
            verify_directory(self.directory)

    def test_rejects_sidecar_without_matching_archive(self) -> None:
        self.archive.unlink()
        (self.directory / "other-platform.zip").write_bytes(b"other archive")
        with self.assertRaisesRegex(ValueError, "sidecar has no matching archive"):
            verify_directory(self.directory)


if __name__ == "__main__":
    unittest.main()
