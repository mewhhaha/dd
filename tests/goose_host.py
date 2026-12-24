"""Check current DD worker execution, full server imports and the older static reference."""
from pathlib import Path
import json
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROVIDERS = json.loads((ROOT / "experiments/standalone/providers.json").read_text())
OUT = ROOT / "out"


def checkout(name):
    repo = Path(os.environ.get("GOOSE_" + name.upper(), ROOT.parent / ("goose-" + name)))
    if not repo.is_dir():
        sys.exit(f"Set GOOSE_{name.upper()} to a checkout of mewhhaha/goose-{name}")
    return repo.resolve()


def extract(name, dest, *paths, strip=0):
    dest.mkdir(parents=True, exist_ok=True)
    data = subprocess.check_output(["git", "-C", checkout(name), "archive", PROVIDERS[name], *paths])
    subprocess.run(["tar", "-xf", "-", f"--strip-components={strip}", "-C", dest], input=data, check=True)


def adapt_linux_to_wtime(dest):
    # wtime now packs local slots. Ask the register allocator for each displacement.
    fast = dest / "support/fast_x64.goose"
    fast.write_text(fast.read_text().replace("vs_local_disp(offsets,", "vs_ldisp(vs, offsets,"))
    # The host passes raw memory 0 addresses. Since v2026.6-16 goosew can
    # otherwise put data stacks in other memories.
    for name in ("artifact_guest.py", "native_build.py"):
        path = dest / "integration" / name
        code = path.read_text()
        if "--wasm-fixed-regions" not in code:
            if code.count('"--wasm-memory64",') != 1:
                raise ValueError(f"Review the goosew flags in {name}")
            path.write_text(code.replace('"--wasm-memory64",', '"--wasm-memory64", "--wasm-fixed-regions",'))


def current(goosew, source, work, sqlite):
    import dd
    import full_dd
    import sql_registration

    # The SQL provider is tested against its original scheduler. Only reuse
    # the bindings if the actual DD host declarations are byte-identical.
    reference = full_dd.sources(work)
    if (reference / "sqlite/host.goose").read_bytes() != (source / "sqlite/host.goose").read_bytes():
        raise ValueError("Review the SQLite ABI before updating the provider")
    elf = sql_registration.build(work, sqlite, reference, revision=PROVIDERS["sqlite"])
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


def worker(stage, goosew, source, wtime, bootstrap):
    # The provider tests its own embedded worker against this checkout's
    # compiler and guest driver. Publish only the two verified artifacts.
    from test_artifact_guest import run
    sys.path.insert(0, str(ROOT / "experiments/standalone"))
    from templates import unpark

    with tempfile.TemporaryDirectory(dir=stage) as tmp:
        work = Path(tmp)
        # Dereference the build's symlinks before changing the copy.
        tree = Path(tmp + "-source")
        shutil.copytree(source, tree)
        unpark(tree)
        run(work, tree, wtime, goosew, bootstrap, os.environ.get("GOOSE_OPT", "-O2"))
        (work / "worker.wasm").replace(OUT / "dd_worker_preview.wasm")
        (work / "worker.elf").replace(OUT / "dd_worker_preview")


def main():
    if not __debug__:
        sys.exit("Enable Python assertions for provider checks")
    goosew, source, *tools = sys.argv[1:]
    os.environ.update(GOOSEW_DAEMON="0", TMPDIR=str(OUT))
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        stage = Path(tmp)
        extract("linux", stage)
        (stage / "build").mkdir()
        sys.path.insert(0, str(stage / "integration"))
        if tools:
            adapt_linux_to_wtime(stage)
            wtime, bootstrap = tools
            worker(stage, goosew, source, wtime, bootstrap)
            return
        os.environ["GOOSE_OPT"] = "-O2"
        sqlite, codecs, https = map(checkout, ("sqlite", "codecs", "https"))
        with tempfile.TemporaryDirectory(dir=stage) as work:
            current(goosew, Path(source), Path(work), sqlite)
        print("Running the separate pinned DD deployment fixture", flush=True)
        subprocess.run([sys.executable, "-uB", "integration/full_dd_native.py", sqlite, codecs,
                        "--https", https, "--persist", "--deployment"], cwd=stage, check=True)


if __name__ == "__main__":
    main()
