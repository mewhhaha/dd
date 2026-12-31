"""Check native unit staging and incremental CLI builds in a clean cache."""
import argparse
from hashlib import sha256
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from native_units import prepare_c, stage_units


def compare_units(cc, program, parts, units):
    assert set(parts) == {"runtime", *range(units)}
    for unit, path in parts.items():
        defs = ["-DG_RUNTIME_UNIT"] if unit == "runtime" else [f"-DG_UNITS={units}", f"-DG_UNIT={unit}"]
        cmd = [*cc, *defs, "-E", "-P"]
        assert subprocess.check_output([*cmd, path]) == subprocess.check_output([*cmd, program]), unit


def check_server(repo, root):
    cc = shlex.split(os.environ.get("CC", "clang"))
    blob, = (repo / "out/native/dd_server/goose").glob("b_*.bin")
    program = root / "program.c"
    code = prepare_c(blob.read_bytes(), subprocess.check_output([*cc, "--version"]))
    program.write_bytes(code)
    parts = stage_units(program, code, 16)
    for profile in ["-O0", "-O2"]:
        flags = ["-pthread", "-fwrapv", "-fno-strict-aliasing", "-w", profile]
        compare_units([*cc, *flags], program, parts, 16)
        print(f"{profile} all 17 server units match full preprocessing")


def check_units(root):
    # Exercise goosew's layout independently of the object cache.
    cc = shlex.split(os.environ.get("CC", "clang"))
    program = root / "program.c"
    header = root / "values.h"
    source = b"""#define G_SLICES 4
#define G_UNIT_OF(slice) ((slice)*G_UNITS/G_SLICES)
#define G_IN_UNIT(slice) (G_UNIT_OF(slice)==G_UNIT)
#include "values.h"
#ifdef G_RUNTIME_UNIT
int runtime = VALUE;
#else /* program units */
#if G_IN_UNIT(  0)
int first = VALUE;
#endif
#if G_IN_UNIT(  3)
int last = VALUE;
#endif
#if G_IN_UNIT(  1)
int left = VALUE;
# else
int right = VALUE;
#endif
#if G_IN_UNIT(  2)
int present = VALUE;
#/**/else
int alternative = VALUE;
#endif
#endif
"""
    program.write_bytes(source)
    parts = stage_units(program, source, 2)
    assert set(parts) == {"runtime", 0, 1}
    assert b"int last" not in parts[0].read_bytes() and b"int first" not in parts[1].read_bytes()
    for value in ["73", "__LINE__"]:
        header.write_text(f"#define VALUE {value}\n")
        compare_units(cc, program, parts, 2)
    assert not stage_units(program, source, 1)
    for changed in [source[:-1], source.replace(b"# else", b"%:else"),
                    source.replace(b"VALUE", b"__FILE__"), source.replace(b"G_UNITS/G_SLICES", b"G_UNITS/4"),
                    source.replace(b"(  3)", b"(  4)"), source.replace(b"(  3)", b"( 03)")]:
        assert not stage_units(program, changed, 2)
    # A header that changes the mapping must never silently omit definitions.
    header.write_text("#undef G_UNIT_OF\n#define G_UNIT_OF(slice) 0\n")
    result = subprocess.run([*cc, "-DG_UNITS=2", "-DG_UNIT=0", "-E", "-P", parts[0]], capture_output=True)
    assert result.returncode and b"Unexpected active Goose slice" in result.stderr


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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare-server", action="store_true",
                        help="compare every staged server unit against the full C file after ./build.sh server")
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    with TemporaryDirectory() as temp:
        root = Path(temp)
        if args.compare_server:
            check_server(repo, root)
            return
        check_units(root)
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
        # The first transfer loads libcurl, so commands that make none start faster.
        assert "libcurl" not in deps and "libsqlite3" not in deps and "libcrypto" not in deps


if __name__ == "__main__":
    main()
