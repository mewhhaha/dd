#!/usr/bin/env python3
"""Package downloaded GitHub artifacts, restoring executable permissions."""

import argparse
import hashlib
import http.client
import os
from pathlib import Path
import secrets
import shutil
import socket
import stat
import subprocess
import tarfile
import tempfile
import time

RUNTIME_PACKAGES = (
    "dd-runtime-linux-x64",
)

RUNTIME_PACKAGE_FILES = (
    ("bin/dd_dev_runtime", 0o755),
    ("package.json", 0o644),
    ("README.md", 0o644),
)

COMPANION_ASSETS = (
    "bootstrap.wtmn",
    "scriptw-runtime.so",
    "intl-data.pack",
)

MAX_MEMBER_BYTES = 512 * 1024 * 1024


def require_regular_file(path: Path, label: str) -> os.stat_result:
    try:
        st = path.lstat()
    except FileNotFoundError as exc:
        raise ValueError(f"missing {label}: {path}") from exc
    if stat.S_ISLNK(st.st_mode):
        raise ValueError(f"refusing symlink for {label}: {path}")
    if not stat.S_ISREG(st.st_mode):
        raise ValueError(f"expected regular file for {label}: {path}")
    if st.st_size <= 0 or st.st_size > MAX_MEMBER_BYTES:
        raise ValueError(f"unexpected file size ({st.st_size} bytes) for {label}: {path}")
    return st


def add_regular_file_to_tar(
    archive: tarfile.TarFile, source: Path, arcname: str, mode: int, label: str
) -> None:
    st = require_regular_file(source, label)
    info = tarfile.TarInfo(name=arcname)
    info.type = tarfile.REGTYPE
    info.size = st.st_size
    info.mode = mode
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    with source.open("rb") as handle:
        archive.addfile(info, handle)


def copy_regular_file(source: Path, destination: Path, mode: int, label: str) -> None:
    require_regular_file(source, label)
    with source.open("rb") as src, destination.open("wb") as dst:
        shutil.copyfileobj(src, dst)
    destination.chmod(mode)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_empty_output_dir(output: Path) -> None:
    if output.exists():
        if output.is_symlink() or not output.is_dir():
            raise ValueError(f"output path must be a directory: {output}")
        if any(output.iterdir()):
            raise ValueError(f"output directory must be empty: {output}")
    else:
        output.mkdir(parents=True, exist_ok=True)


def package_artifacts(artifacts: Path, output: Path) -> None:
    ensure_empty_output_dir(output)

    for package in RUNTIME_PACKAGES:
        directory = artifacts / package
        if directory.is_symlink() or not directory.is_dir():
            raise ValueError(f"missing runtime package directory: {directory}")
        with tarfile.open(output / f"{package}.tar.gz", "w:gz") as archive:
            for rel_path, mode in RUNTIME_PACKAGE_FILES:
                add_regular_file_to_tar(
                    archive,
                    directory / rel_path,
                    rel_path,
                    mode,
                    f"runtime package member {package}/{rel_path}",
                )

    platform = artifacts / "dd-linux-platform"
    if platform.is_symlink() or not platform.is_dir():
        raise ValueError(f"missing linux platform artifact directory: {platform}")
    copy_regular_file(
        platform / "dd-linux-x64.spdx.json",
        output / "dd-linux-x64.spdx.json",
        0o644,
        "SPDX SBOM",
    )
    for source, name in (("dd_server", "dd-server-linux-x64"), ("cli", "dd-cli-linux-x64")):
        copy_regular_file(
            platform / "target" / "dist" / source,
            output / name,
            0o755,
            f"platform binary {name}",
        )

    runtime_only = artifacts / "dd-linux-runtime-only"
    if runtime_only.is_symlink() or not runtime_only.is_dir():
        raise ValueError(f"missing runtime-only artifact directory: {runtime_only}")
    server_binary = runtime_only / "dd_server"
    assets_dir = runtime_only / "assets"
    if assets_dir.is_symlink() or not assets_dir.is_dir():
        raise ValueError(f"missing runtime-only assets directory: {assets_dir}")
    with tarfile.open(output / "dd-server-runtime-only-linux-x64.tar.gz", "w:gz") as archive:
        add_regular_file_to_tar(
            archive, server_binary, "dd_server", 0o755, "runtime-only server binary"
        )
        for asset in COMPANION_ASSETS:
            add_regular_file_to_tar(
                archive,
                assets_dir / asset,
                f"assets/{asset}",
                0o644,
                f"runtime-only companion asset {asset}",
            )

    checksum_lines = []
    for file_path in sorted(p for p in output.iterdir() if p.name != "SHA256SUMS"):
        require_regular_file(file_path, f"packaged output {file_path.name}")
        checksum_lines.append(f"{sha256_file(file_path)}  {file_path.name}\n")
    (output / "SHA256SUMS").write_text("".join(checksum_lines))


def validate_and_extract_tar(archive_path: Path, destination: Path, expected_members: set[str]) -> None:
    require_regular_file(archive_path, f"archive {archive_path.name}")
    with tarfile.open(archive_path, "r:gz") as archive:
        members = archive.getmembers()
        actual_names: set[str] = set()
        for member in members:
            if not member.isreg():
                raise ValueError(f"unexpected non-regular member in {archive_path.name}: {member.name}")
            if member.name.startswith("/") or ".." in Path(member.name).parts:
                raise ValueError(f"unsafe member path in {archive_path.name}: {member.name}")
            if member.size <= 0 or member.size > MAX_MEMBER_BYTES:
                raise ValueError(
                    f"unexpected member size ({member.size}) in {archive_path.name}: {member.name}"
                )
            if member.name in actual_names:
                raise ValueError(f"duplicate member in {archive_path.name}: {member.name}")
            actual_names.add(member.name)
        if actual_names != expected_members:
            raise ValueError(
                f"unexpected archive members in {archive_path.name}: "
                f"got {sorted(actual_names)}, expected {sorted(expected_members)}"
            )
        archive.extractall(destination, filter="data")


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def smoke_runtime_only_live(extracted_root: Path, cli_path: Path) -> None:
    pub_port = pick_free_port()
    priv_port = pick_free_port()
    token = secrets.token_hex(24)

    with tempfile.TemporaryDirectory(prefix="dd-release-live-smoke-") as work_dir_name:
        work_dir = Path(work_dir_name)
        worker_file = work_dir / "smoke.js"
        worker_file.write_text(
            'export default { fetch() { return new Response("dd-release-smoke-ok"); } };\n'
        )
        env = os.environ.copy()
        env["DD_PRIVATE_TOKEN"] = token
        for key in ("DD_ASSETS_DIR", "DD_BOOTSTRAP_PATH", "SCRIPTW_RUNTIME_NATIVE_PATH", "SCRIPTW_INTL_DATA_PATH"):
            env.pop(key, None)

        server = subprocess.Popen(
            [
                str(extracted_root / "dd_server"),
                "--bind-public-addr",
                f"127.0.0.1:{pub_port}",
                "--bind-private-addr",
                f"127.0.0.1:{priv_port}",
                "--public-base-domain",
                "smoke.test",
            ],
            cwd=work_dir,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 20.0
            ready = False
            while time.monotonic() < deadline:
                if server.poll() is not None:
                    stdout, stderr = server.communicate(timeout=5)
                    raise RuntimeError(
                        f"runtime-only dd_server exited early ({server.returncode}):\n"
                        f"stdout:\n{stdout}\nstderr:\n{stderr}"
                    )
                try:
                    conn = http.client.HTTPConnection("127.0.0.1", pub_port, timeout=1.0)
                    conn.request("GET", "/readyz", headers={"Host": "smoke.test"})
                    resp = conn.getresponse()
                    resp.read()
                    conn.close()
                    if resp.status == 200:
                        ready = True
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            if not ready:
                raise RuntimeError("runtime-only dd_server did not become ready within 20s")

            deploy = subprocess.run(
                [
                    str(cli_path),
                    "--server",
                    f"http://127.0.0.1:{priv_port}",
                    "deploy",
                    "--public",
                    "smoke",
                    str(worker_file),
                ],
                cwd=work_dir,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            if deploy.returncode != 0:
                raise RuntimeError(
                    f"dd-cli deploy failed ({deploy.returncode}):\n"
                    f"stdout:\n{deploy.stdout}\nstderr:\n{deploy.stderr}"
                )

            conn = http.client.HTTPConnection("127.0.0.1", pub_port, timeout=5.0)
            conn.request("GET", "/", headers={"Host": "smoke.smoke.test"})
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            if resp.status != 200 or body != b"dd-release-smoke-ok":
                raise RuntimeError(
                    f"unexpected smoke invocation response: status={resp.status} body={body!r}"
                )
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(timeout=5)


def verify_linux_artifacts(output: Path, *, live_smoke: bool = True) -> None:
    expected_runtime_members = {rel for rel, _ in RUNTIME_PACKAGE_FILES}
    with tempfile.TemporaryDirectory(prefix="dd-release-download-") as temporary:
        root = Path(temporary)
        validate_and_extract_tar(
            output / "dd-runtime-linux-x64.tar.gz", root, expected_runtime_members
        )
        subprocess.run([str(root / "bin" / "dd_dev_runtime"), "--help"], check=True)

    for name in ("dd-server-linux-x64", "dd-cli-linux-x64"):
        binary_path = (output / name).resolve()
        require_regular_file(binary_path, name)
        subprocess.run([str(binary_path), "--help"], check=True)

    runtime_only_archive = output / "dd-server-runtime-only-linux-x64.tar.gz"
    expected_ro_members = {"dd_server", *(f"assets/{asset}" for asset in COMPANION_ASSETS)}
    with tempfile.TemporaryDirectory(prefix="dd-release-ro-") as temporary:
        root = Path(temporary)
        validate_and_extract_tar(runtime_only_archive, root, expected_ro_members)
        subprocess.run([str(root / "dd_server"), "--help"], check=True)
        for asset in COMPANION_ASSETS:
            require_regular_file(root / "assets" / asset, f"extracted companion asset {asset}")
        if live_smoke:
            smoke_runtime_only_live(root, (output / "dd-cli-linux-x64").resolve())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, default=Path("artifacts"))
    parser.add_argument("--out", type=Path, default=Path("release"))
    parser.add_argument("--verify-linux", action="store_true", help="extract and smoke the Linux x64 download")
    parser.add_argument(
        "--skip-live-smoke",
        action="store_true",
        help="skip booting dd_server and deploying a worker during --verify-linux (for unit tests)",
    )
    args = parser.parse_args()
    package_artifacts(args.artifacts, args.out)
    if args.verify_linux:
        verify_linux_artifacts(args.out, live_smoke=not args.skip_live_smoke)
