"""Measure profile switches and check incremental CLI builds in a clean cache."""
from hashlib import sha256
import os
from pathlib import Path
import platform
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import perf_counter


def build(root, fast):
    cache = root / "out/native/dd"
    before = {p: p.stat().st_mtime_ns for p in cache.glob("*/*.o")}
    start = perf_counter()
    subprocess.run(["./build.sh", "cli"], cwd=root, env={**os.environ, "DD_FAST": str(int(fast))}, check=True)
    elapsed = perf_counter() - start
    objects = list(cache.glob("*/*.o"))
    changed = [p for p in objects if before.get(p) != p.stat().st_mtime_ns]
    profile = "fast" if fast else "optimized"
    assert all(p.parent.name == profile for p in changed)
    assert len(list((cache / profile).glob("*.o"))) == 17
    binary = (root / "out/dd").read_bytes()
    print(f"{profile} {elapsed:.3f}s, {len(changed)} rebuilt, {len(objects)} cached "
          f"({sum(p.stat().st_size for p in objects)} bytes), {len(binary)} executable bytes")
    return sha256(binary).digest(), len(changed)


def main():
    repo = Path(__file__).resolve().parents[1]
    with TemporaryDirectory() as temp:
        root = Path(temp)
        for directory in ["scripts", "host"]:
            (root / directory).symlink_to(repo / directory)
        if (repo / "toolchain").is_dir():
            (root / "toolchain").symlink_to(repo / "toolchain")
        shutil.copy(repo / "build.sh", root)
        shutil.copytree(repo / "src", root / "src")
        fast, _ = build(root, True)
        optimized, _ = build(root, False)
        assert build(root, True) == (fast, 0)
        assert build(root, False) == (optimized, 0)
        source = root / "src/dd_cli.goose"
        source.write_text(source.read_text().replace("Usage: dd ", "Usage: edited "))
        for profile in [True, False]:
            digest, rebuilt = build(root, profile)
            assert rebuilt > 0 and digest not in (fast, optimized)
            assert b"Usage: edited" in subprocess.check_output([root / "out/dd", "--help"])
            assert build(root, profile) == (digest, 0)
        command = ["otool", "-L"] if platform.system() == "Darwin" else ["readelf", "-d"]
        deps = subprocess.check_output([*command, root / "out/dd"], text=True)
        for line in deps.splitlines():
            if "NEEDED" in line or platform.system() == "Darwin":
                print(line)
        assert "libcurl" in deps and "libsqlite3" not in deps and "libcrypto" not in deps


if __name__ == "__main__":
    main()
