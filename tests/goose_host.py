"""Check the current server's imports and the separate static DD reference host."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
LINUX = "74d0c86e5b2b7b0c3b5f0f12458ff75671b1d721"
OUT = ROOT / "out"


def checkout(name):
    repo = Path(os.environ.get("GOOSE_" + name.upper(), ROOT.parent / ("goose-" + name)))
    if not repo.is_dir():
        sys.exit(f"Set GOOSE_{name.upper()} to a checkout of mewhhaha/goose-{name}")
    return repo.resolve()


def current(goosew, source, work, sqlite):
    import dd
    import full_dd
    import full_dd_native
    import sql_registration

    # The SQL provider is tested against its original scheduler. Only reuse
    # the bindings if the actual DD host declarations are byte-identical.
    reference = full_dd.sources(work)
    if (reference / "sqlite/host.goose").read_bytes() != (source / "sqlite/host.goose").read_bytes():
        raise ValueError("Review the SQLite ABI before updating the provider")
    elf = sql_registration.build(work, sqlite, reference, revision=full_dd_native.INDEXED)
    tree = work / "current"
    # Dereference the build's symlinks before the providers write to the copy.
    shutil.copytree(source, tree)
    sql_registration.register(work, tree, elf)
    dd.bind_server_platform(tree)
    output = work / "current.wasm"
    subprocess.run([goosew, tree / "dd_server.goose", "--target", "wasm-direct",
                    "--wasm-memory64", "--wasm-max-pages", "4194304", "--no-daemon",
                    "-O2", "-o", output], check=True)
    sections = subprocess.check_output(["wasm-objdump", "-x", output], text=True)
    imports = {line.split(" <- ")[1] for line in sections.splitlines() if " <- " in line}
    forbidden = ("env.sql_", "env.dd_db_", "env.dd_encoder_", "env.dd_notify", "env.dd_completion_fd",
                 "env.posix_")
    native = {i for i in imports if i.startswith(forbidden) and i != "env.posix_pin_cpu"}
    if native or not {"env.wt_socket", "env.wt_reactor", "env.gl_ofd"} <= imports:
        raise ValueError(f"Unexpected host bindings: {sorted(imports)}")
    output.replace(OUT / "dd_host_preview.wasm")
    print("Current DD compiled to memory64 Wasm (link and execution pending).", flush=True)
    print("Remaining imports", *sorted(imports), flush=True)


def main():
    if not __debug__:
        sys.exit("Enable Python assertions for provider checks")
    goosew, source = sys.argv[1:]
    linux, sqlite, codecs, https = map(checkout, ("linux", "sqlite", "codecs", "https"))
    os.environ.update(GOOSEW_DAEMON="0", GOOSE_OPT="-O2", TMPDIR=str(OUT))
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        stage = Path(tmp)
        data = subprocess.check_output(["git", "-C", linux, "archive", LINUX])
        subprocess.run(["tar", "-xf", "-", "-C", stage], input=data, check=True)
        (stage / "build").mkdir()
        sys.path.insert(0, str(stage / "integration"))
        with tempfile.TemporaryDirectory(dir=stage) as work:
            current(goosew, Path(source), Path(work), sqlite)
        print("Running the separate pinned DD deployment fixture", flush=True)
        subprocess.run([sys.executable, "-uB", "integration/full_dd_native.py", sqlite, codecs,
                        "--https", https, "--persist", "--deployment"], cwd=stage, check=True)


if __name__ == "__main__":
    main()
