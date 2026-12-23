"""Compile a threaded Goose program using goosew's native translation units."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import os
from pathlib import Path
import re
import shlex
import subprocess as sp
import sys
import tempfile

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
    "dd_dev_runtime": (runtime, dependencies),
    "dd_server": ([*runtime, "encoding"], [*dependencies, "libbrotlienc", "libzstd >= 1.4", "zlib"]),
}
names, packages = targets[Path(source).stem]
if Path(output).name == "dd_server_codecs":
    names, packages = runtime, dependencies
adapters = [Path("host/native") / f"{name}.c" for name in names]
libraries = shlex.split(sp.check_output(["pkg-config", "--cflags", "--libs", *packages], text=True))
cache = Path("out/native") / Path(output).name / ("fast" if fast else "optimized")
cache.mkdir(parents=True, exist_ok=True)
units = 16


def compile_unit(name):
    defines = ["-DG_RUNTIME_UNIT"] if name == "runtime" else [f"-DG_UNITS={units}", f"-DG_UNIT={name}"]
    preprocessed = sp.check_output([*cc, *flags, *defines, "-E", "-P", str(program)])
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
    sp.run([goosew, source, "--target", "c", "-O2", "-o", str(program)], check=True)
    # GooseW v2026.6-15 leaks the store helper's alias into the next declaration.
    # Match only the broken output until the release includes upstream 8a5597e5.
    code = program.read_bytes()
    root_store = (b'#define v (*g_indirect_v)\n'
                  b'if(memcmp(g_address(p),&v,sizeof v))g_panic("root descriptor cannot be copied");}\n')
    code = code.replace(root_store + b"static ", root_store + b"#undef v\nstatic ")
    # Clang spends over a minute optimizing Scriptw's multi-megabyte
    # builtin emitter. It only runs at deploy time. Keep fetch code optimized.
    if b"clang" in version:
        starts = [m.start() for m in re.finditer(rb"^G_L\d+ g_t\d+ g_fn\d+\(.*\) \{$", code, re.M)]
        for start, end in reversed(list(zip(starts, starts[1:] + [len(code)]))):
            if end - start > 2_000_000:
                code = code[:start] + b"__attribute__((optnone, noinline)) " + code[start:]
    program.write_bytes(code)
    with ThreadPoolExecutor(max_workers=min(8, os.cpu_count() or 1)) as pool:
        objects = list(pool.map(compile_unit, ["runtime", *range(units)]))
    # BuildKit can mount the object cache on a separate filesystem.
    # Link beside the destination so publishing remains an atomic rename.
    with tempfile.TemporaryDirectory(dir=Path(output).parent) as dest:
        binary = Path(dest) / "binary"
        guest = os.environ.get("DD_GUEST_LIB")
        embed = [f'-DDD_GUEST="{guest}"', "-ldl"] if guest else []
        # Include the translated compiler, embedded helpers, host ABI and
        # actual native guest image in the persistent module cache key.
        abi = sha256(program.read_bytes())
        abi.update(version + repr((cc, flags, libraries)).encode())
        for path in [*adapters, *sorted(Path("host/native").glob("*.h"))]:
            abi.update(sha256(path.read_bytes()).digest())
        if guest:
            abi.update(sha256(Path(guest).read_bytes()).digest())
        embed.append(f'-DDD_ARTIFACT_ID="{abi.hexdigest()}"')
        sp.run([*cc, "-O2", "-pthread", *embed, *objects, *adapters,
                "-lm", *libraries, "-o", binary], check=True)
        binary.replace(output)
    for old in cache.glob("*.o"):
        if old not in objects:
            old.unlink(missing_ok=True)
