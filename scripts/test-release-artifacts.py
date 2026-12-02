#!/usr/bin/env python3
"""Check downloadable archives after GitHub artifact permissions are lost."""

import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest


def populate_valid_artifacts(artifacts: Path, payload: bytes) -> None:
    directory = artifacts / "dd-runtime-linux-x64"
    (directory / "bin").mkdir(parents=True)
    binary = directory / "bin" / "dd_dev_runtime"
    binary.write_bytes(payload)
    binary.chmod(0o644)
    (directory / "package.json").write_text('{"name":"@mewhhaha/dd-linux-x64","version":"0.1.0"}\n')
    (directory / "README.md").write_text("# dd runtime\n")

    platform = artifacts / "dd-linux-platform"
    (platform / "target" / "dist").mkdir(parents=True)
    for name in ("dd_server", "cli"):
        platform_bin = platform / "target" / "dist" / name
        platform_bin.write_bytes(payload)
        platform_bin.chmod(0o644)
    (platform / "dd-linux-x64.spdx.json").write_text("{}\n")

    runtime_only = artifacts / "dd-linux-runtime-only"
    (runtime_only / "assets").mkdir(parents=True)
    ro_bin = runtime_only / "dd_server"
    ro_bin.write_bytes(payload)
    ro_bin.chmod(0o644)
    for asset in ("bootstrap.wtmn", "scriptw-runtime.so", "intl-data.pack"):
        (runtime_only / "assets" / asset).write_bytes(b"asset-bytes")


class ReleaseArtifactsTest(unittest.TestCase):
    def test_downloaded_binaries_are_executable_after_packaging(self):
        payload = b"#!/bin/sh\nprintf 'dd runtime help\\n'\n"
        with tempfile.TemporaryDirectory(prefix="dd-release-artifacts-") as root_name:
            root = Path(root_name)
            artifacts, output = root / "artifacts", root / "release"
            populate_valid_artifacts(artifacts, payload)
            # Stray unexpected file in runtime package must not be included in tarball.
            (artifacts / "dd-runtime-linux-x64" / "unexpected.txt").write_text("ignore me")

            subprocess.run(
                [
                    "python3",
                    str(Path(__file__).with_name("package-release-artifacts.py")),
                    "--artifacts",
                    str(artifacts),
                    "--out",
                    str(output),
                    "--verify-linux",
                    "--skip-live-smoke",
                ],
                check=True,
            )

            with tarfile.open(output / "dd-runtime-linux-x64.tar.gz") as archive:
                self.assertEqual(
                    set(archive.getnames()),
                    {"bin/dd_dev_runtime", "package.json", "README.md"},
                )
                member = archive.getmember("bin/dd_dev_runtime")
                self.assertEqual(member.mode & 0o777, 0o755)
                self.assertEqual(archive.extractfile(member).read(), payload)
                extracted = root / "extracted"
                archive.extractall(extracted, filter="data")
                self.assertEqual(
                    subprocess.check_output([str(extracted / member.name), "--help"]),
                    b"dd runtime help\n",
                )

            with tarfile.open(output / "dd-server-runtime-only-linux-x64.tar.gz") as archive:
                names = set(archive.getnames())
                self.assertEqual(
                    names,
                    {
                        "dd_server",
                        "assets/bootstrap.wtmn",
                        "assets/scriptw-runtime.so",
                        "assets/intl-data.pack",
                    },
                )
                server_member = archive.getmember("dd_server")
                self.assertEqual(server_member.mode & 0o777, 0o755)

            for name in ("dd-server-linux-x64", "dd-cli-linux-x64"):
                self.assertEqual(
                    subprocess.check_output([str(output / name), "--help"]),
                    b"dd runtime help\n",
                )

            checksums = (output / "SHA256SUMS").read_text()
            for expected in (
                "dd-cli-linux-x64",
                "dd-linux-x64.spdx.json",
                "dd-runtime-linux-x64.tar.gz",
                "dd-server-linux-x64",
                "dd-server-runtime-only-linux-x64.tar.gz",
            ):
                self.assertIn(f"  {expected}\n", checksums)

    def test_rejects_missing_runtime_only_artifact(self):
        payload = b"#!/bin/sh\nprintf 'dd runtime help\\n'\n"
        with tempfile.TemporaryDirectory(prefix="dd-release-missing-ro-") as root_name:
            root = Path(root_name)
            artifacts, output = root / "artifacts", root / "release"
            populate_valid_artifacts(artifacts, payload)
            for path in sorted((artifacts / "dd-linux-runtime-only").rglob("*"), reverse=True):
                if path.is_file():
                    path.unlink()
                else:
                    path.rmdir()
            (artifacts / "dd-linux-runtime-only").rmdir()

            result = subprocess.run(
                [
                    "python3",
                    str(Path(__file__).with_name("package-release-artifacts.py")),
                    "--artifacts",
                    str(artifacts),
                    "--out",
                    str(output),
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("missing runtime-only artifact directory", result.stderr)

    def test_rejects_symlink_inputs(self):
        payload = b"#!/bin/sh\nprintf 'dd runtime help\\n'\n"
        with tempfile.TemporaryDirectory(prefix="dd-release-symlink-") as root_name:
            root = Path(root_name)
            artifacts, output = root / "artifacts", root / "release"
            populate_valid_artifacts(artifacts, payload)
            target = root / "outside.bin"
            target.write_bytes(payload)
            asset_path = artifacts / "dd-linux-runtime-only" / "assets" / "bootstrap.wtmn"
            asset_path.unlink()
            os.symlink(target, asset_path)

            result = subprocess.run(
                [
                    "python3",
                    str(Path(__file__).with_name("package-release-artifacts.py")),
                    "--artifacts",
                    str(artifacts),
                    "--out",
                    str(output),
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("refusing symlink", result.stderr)


if __name__ == "__main__":
    unittest.main()
