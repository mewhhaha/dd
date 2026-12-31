"""Compile a threaded Goose program using goosew's native translation units."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import os
from pathlib import Path
import shlex
import subprocess as sp
import sys
import tempfile

from native_units import prepare_c, stage_units

goosew, source, output = sys.argv[1:]
cc = shlex.split(os.environ.get("CC", "clang"))
version = sp.check_output([*cc, "--version"])
fast = os.environ.get("DD_FAST") == "1"
flags = ["-pthread", "-fwrapv", "-fno-strict-aliasing", "-w", "-O0" if fast else "-O2"]
runtime = ["posix", "curl", "sqlite", "crypto", "compiler", "guest", "pause"]
dependencies = ["sqlite3 >= 3.35", "libcurl >= 7.85", "libcrypto >= 3.0"]
targets = {
    "dd_cli": (["posix", "curl"], ["libcurl >= 7.85"]),
    "dd_storage_bench": (["posix", "sqlite"], ["sqlite3 >= 3.35"]),
    "dd_restore_fixture": (["posix", "sqlite"], ["sqlite3 >= 3.35"]),
    "dd_dev_runtime": (runtime, dependencies),
    "dd_server": ([*runtime, "encoding"], [*dependencies, "libbrotlienc", "libzstd >= 1.4", "zlib"]),
}
names, packages = targets[Path(source).stem]
if Path(output).name == "dd_server_codecs":
    names, packages = runtime, dependencies
adapters = [Path("host/native") / f"{name}.c" for name in names]
libraries = shlex.split(sp.check_output(["pkg-config", "--cflags", "--libs", *packages], text=True))
# Checked here, but loaded by the first transfer (host/native/curl.c).
libraries = [flag for flag in libraries if flag != "-lcurl"]
cache = Path("out/native") / Path(output).name / ("fast" if fast else "optimized")
cache.mkdir(parents=True, exist_ok=True)
# Keep the tiny restart helper cheap to build as part of the E2E suite.
units = 1 if Path(source).stem == "dd_restore_fixture" else 16


def compile_unit(name):
    defines = ["-DG_RUNTIME_UNIT"] if name == "runtime" else [f"-DG_UNITS={units}", f"-DG_UNIT={name}"]
    preprocessed = sp.check_output([*cc, *flags, *defines, "-E", "-P", str(files.get(name, program))])
    digest = sha256(version + repr((cc, flags)).encode() + preprocessed).hexdigest()
    obj = cache / f"{name}-{digest}.o"
    if not obj.exists():
        temp = stage / f"{name}.o"
        sp.run([*cc, *flags, "-x", "cpp-output", "-", "-c", "-o", str(temp)],
               check=True, input=preprocessed)
        temp.replace(obj)
    return obj


with tempfile.TemporaryDirectory(dir=cache) as tmp:
    stage = Path(tmp)
    program = stage / "program.c"
    # Only the targets embedding Scriptw generate tens of MiB of C.
    # Both profiles share the translation. goosew validates sources and
    # embedded files on reuse, including files with unchanged timestamps.
    large = "compiler" in names
    generated = cache.parent / "goose"
    options = ["--cache-dir", str(generated)] if large else []
    sp.run([goosew, source, "--target", "c", "-O2", *options, "-o", str(program)], check=True)
    code = program.read_bytes()
    if large:
        # Keep only the current translation blob (about 57 MiB per server).
        current = generated / f"b_{sha256(code).hexdigest()}.bin"
        for old in generated.glob("b_*.bin"):
            if old != current:
                old.unlink(missing_ok=True)
    code = prepare_c(code, version)
    files = stage_units(program, code, units) if large else {}
    if not files:
        program.write_bytes(code)
    with ThreadPoolExecutor(max_workers=min(8, os.cpu_count() or 1)) as pool:
        objects = list(pool.map(compile_unit, ["runtime", *range(units)]))
    # BuildKit can mount the object cache on a separate filesystem.
    # Link beside the destination so publishing remains an atomic rename.
    with tempfile.TemporaryDirectory(dir=Path(output).parent) as dest:
        binary = Path(dest) / "binary"
        guest = os.environ.get("DD_GUEST_LIB")
        embed = [f'-DDD_GUEST="{guest}"'] if guest else []
        # Include the translated compiler, embedded helpers, host ABI and
        # actual native guest image in the persistent module cache key.
        abi = sha256(code)
        abi.update(version + repr((cc, flags, libraries)).encode())
        for path in [*adapters, *sorted(Path("host/native").glob("*.h"))]:
            abi.update(sha256(path.read_bytes()).digest())
        if guest:
            abi.update(sha256(Path(guest).read_bytes()).digest())
        embed.append(f'-DDD_ARTIFACT_ID="{abi.hexdigest()}"')
        sp.run([*cc, "-O2", "-pthread", *embed, *objects, *adapters,
                "-lm", "-ldl", *libraries, "-o", binary], check=True)
        binary.replace(output)
    for old in cache.glob("*.o"):
        if old not in objects:
            old.unlink(missing_ok=True)
