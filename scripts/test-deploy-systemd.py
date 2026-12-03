#!/usr/bin/env python3
"""Exercise transactional systemd upgrade/rollback with isolated command shims."""

from __future__ import annotations

import hashlib
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "scripts" / "deploy-systemd.sh"


def write_binary(path: Path, version: str) -> None:
    path.write_text(
        "#!/usr/bin/env bash\n"
        f"if [[ ${{1:-}} == --version ]]; then echo 'sshproxy {version}'; exit 0; fi\n"
        "echo test-binary\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


class DeploySystemdTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="sshproxy-deploy-test-")
        self.root = Path(self.temp.name)
        self.bin_dir = self.root / "shim-bin"
        self.bin_dir.mkdir()
        self.install_dir = self.root / "install"
        self.install_dir.mkdir()
        self.backups = self.root / "backups"
        self.binary = self.install_dir / "sshproxy"
        self.config = self.root / "config.yml"
        self.config.write_text("original-config\n", encoding="utf-8")
        write_binary(self.binary, "0.0.10")

        systemctl = self.bin_dir / "systemctl"
        systemctl.write_text(
            "#!/usr/bin/env bash\n"
            "set -e\n"
            "echo \"$*\" >> \"$FAKE_SYSTEMCTL_LOG\"\n"
            "if [[ $1 == show ]]; then echo \"path=$FAKE_BINARY ; argv[]=$FAKE_BINARY -c $FAKE_CONFIG --no-ui\"; exit 0; fi\n"
            "if [[ $1 == is-active ]]; then exit 0; fi\n"
            "if [[ $1 == restart && ${FAKE_RESTART_FAIL:-0} == 1 ]]; then exit 1; fi\n"
            "exit 0\n",
            encoding="utf-8",
        )
        systemctl.chmod(0o755)
        curl = self.bin_dir / "curl"
        curl.write_text(
            "#!/usr/bin/env bash\n"
            "[[ ${FAKE_CURL_FAIL:-0} != 1 ]]\n",
            encoding="utf-8",
        )
        curl.chmod(0o755)
        self.smoke_script = self.root / "e2e-smoke.sh"
        self.smoke_script.write_text(
            "#!/usr/bin/env bash\n"
            "if [[ ${FAKE_SMOKE_HANG:-0} == 1 && ${SSHPROXY_ACTION:-} == upgrade ]]; then sleep 30; fi\n"
            "if [[ ${FAKE_SMOKE_FAIL:-0} == 1 && ${SSHPROXY_ACTION:-} == upgrade ]]; then exit 1; fi\n"
            "exit 0\n",
            encoding="utf-8",
        )
        self.smoke_script.chmod(0o755)
        self.env = os.environ.copy()
        self.env.update(
            {
                "PATH": f"{self.bin_dir}:{os.environ['PATH']}",
                "FAKE_SYSTEMCTL_LOG": str(self.root / "systemctl.log"),
                "FAKE_BINARY": str(self.binary),
                "FAKE_CONFIG": str(self.config),
                "SSHPROXY_HEALTH_TIMEOUT_SECONDS": "1",
                "SSHPROXY_SMOKE_TIMEOUT_SECONDS": "1",
            }
        )
        self.archive = self.make_archive("0.0.11")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def make_archive(self, version: str) -> Path:
        staging = self.root / f"sshproxy-v{version}-x86_64-unknown-linux-gnu"
        staging.mkdir()
        write_binary(staging / "sshproxy", version)
        archive = self.root / f"sshproxy-v{version}-x86_64-unknown-linux-gnu.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(staging, arcname=staging.name)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        (self.root / f"{archive.name}.sha256").write_text(f"{digest}  {archive.name}\n", encoding="ascii")
        return archive

    def command(self, action: str, *extra: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        args = [
            str(DEPLOY),
            action,
            "--config",
            str(self.config),
            "--binary",
            str(self.binary),
            "--backup-root",
            str(self.backups),
            "--health-url",
            "http://127.0.0.1:19090/healthz",
            "--ready-url",
            "http://127.0.0.1:19090/readyz",
            "--smoke-script",
            str(self.smoke_script),
            *extra,
        ]
        merged = self.env.copy()
        if env:
            merged.update(env)
        return subprocess.run(args, env=merged, capture_output=True, text=True, timeout=15)

    def test_rejects_systemd_unit_that_points_to_different_binary_or_config(self) -> None:
        result = self.command(
            "upgrade",
            "--archive",
            str(self.archive),
            env={"FAKE_BINARY": str(self.root / "other-sshproxy")},
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ExecStart", result.stderr)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))

    def test_upgrade_creates_snapshot_and_manual_rollback_restores_binary_and_config(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("sshproxy 0.0.11", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertIn("Upgrade successful", result.stdout)
        snapshot_line = next(line for line in result.stdout.splitlines() if line.startswith("Rollback snapshot:"))
        snapshot = Path(snapshot_line.split(": ", 1)[1])
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([snapshot / "sshproxy", "--version"], text=True))
        self.assertEqual((snapshot / "config.yml").read_text(encoding="utf-8"), "original-config\n")

        self.config.write_text("changed-config\n", encoding="utf-8")
        result = self.command("rollback", "--backup-dir", str(snapshot))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertEqual(self.config.read_text(encoding="utf-8"), "original-config\n")
        self.assertIn("Rollback successful", result.stdout)

    def test_failed_systemd_restart_automatically_restores_previous_binary(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive), env={"FAKE_RESTART_FAIL": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertIn("restoring automatic rollback snapshot", result.stderr)

    def test_hung_end_to_end_smoke_is_bounded_and_triggers_automatic_rollback(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive), env={"FAKE_SMOKE_HANG": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertIn("post-upgrade end-to-end smoke script failed", result.stderr)

    def test_failed_end_to_end_smoke_automatically_restores_previous_binary(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive), env={"FAKE_SMOKE_FAIL": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertIn("post-upgrade end-to-end smoke script failed", result.stderr)

    def test_failed_health_check_automatically_restores_previous_binary_and_config(self) -> None:
        changed = self.command("upgrade", "--archive", str(self.archive), env={"FAKE_CURL_FAIL": "1"})
        self.assertNotEqual(changed.returncode, 0)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertEqual(self.config.read_text(encoding="utf-8"), "original-config\n")
        self.assertIn("restoring automatic rollback snapshot", changed.stderr)

    def test_rejects_tampered_release_archive_before_switching_binary(self) -> None:
        self.archive.write_bytes(self.archive.read_bytes() + b"tampered")
        result = self.command("upgrade", "--archive", str(self.archive))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("SHA-256 verification failed", result.stderr)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))

    def test_failed_explicit_rollback_restores_pre_rollback_safety_snapshot(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        snapshot_line = next(line for line in result.stdout.splitlines() if line.startswith("Rollback snapshot:"))
        snapshot = Path(snapshot_line.split(": ", 1)[1])
        self.config.write_text("newer-config\n", encoding="utf-8")

        result = self.command("rollback", "--backup-dir", str(snapshot), env={"FAKE_CURL_FAIL": "1"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sshproxy 0.0.11", subprocess.check_output([self.binary, "--version"], text=True))
        self.assertEqual(self.config.read_text(encoding="utf-8"), "newer-config\n")
        self.assertIn("restoring pre-rollback safety snapshot", result.stderr)

    def test_rejects_checksum_sidecar_that_names_a_different_archive(self) -> None:
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        (self.root / f"{self.archive.name}.sha256").write_text(
            f"{digest}  another-archive.tar.gz\n", encoding="ascii"
        )
        result = self.command("upgrade", "--archive", str(self.archive))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must reference exactly", result.stderr)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))

    def test_rejects_modified_rollback_snapshot(self) -> None:
        result = self.command("upgrade", "--archive", str(self.archive))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        snapshot_line = next(line for line in result.stdout.splitlines() if line.startswith("Rollback snapshot:"))
        snapshot = Path(snapshot_line.split(": ", 1)[1])
        (snapshot / "sshproxy").write_text("tampered snapshot\n", encoding="utf-8")
        result = self.command("rollback", "--backup-dir", str(snapshot))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("snapshot binary checksum mismatch", result.stderr)
        self.assertIn("sshproxy 0.0.11", subprocess.check_output([self.binary, "--version"], text=True))

    def test_rejects_symlink_members_in_release_archive(self) -> None:
        staging = self.root / "sshproxy-v0.0.11-unsafe"
        staging.mkdir()
        write_binary(staging / "sshproxy", "0.0.11")
        unsafe = self.root / "sshproxy-v0.0.11-x86_64-unknown-linux-gnu.tar.gz"
        with tarfile.open(unsafe, "w:gz") as tar:
            tar.add(staging / "sshproxy", arcname=f"{staging.name}/sshproxy")
            link = tarfile.TarInfo(f"{staging.name}/outside")
            link.type = tarfile.SYMTYPE
            link.linkname = "/etc/shadow"
            tar.addfile(link)
        digest = hashlib.sha256(unsafe.read_bytes()).hexdigest()
        (self.root / f"{unsafe.name}.sha256").write_text(f"{digest}  {unsafe.name}\n", encoding="ascii")
        result = self.command("upgrade", "--archive", str(unsafe))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsupported link or special file", result.stderr)
        self.assertIn("sshproxy 0.0.10", subprocess.check_output([self.binary, "--version"], text=True))


if __name__ == "__main__":
    unittest.main()
