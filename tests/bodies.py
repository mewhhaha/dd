"""Check that reusing the runtime's compiled bodies does not change any code."""
from pathlib import Path
import shutil
import struct
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
SERVER = ROOT / "out/dd_server"
# Reading the clock at startup keeps Wasm and machine code as separate parts of
# the artifact. Different constants, functions and sizes shift the worker's part.
WORKERS = [
    "const t = Date.now(); export default { fetch() { return new Response('ok ' + t) } }",
    """const t = Date.now();
    class Shape { #side = 2.5; area() { return this.#side ** 2 + 0.1 } }
    async function* parts() { for (let i = 0; i < 3; i++) yield i / 7 }
    export default { async fetch(request) {
        const out = [t, new Shape().area(), new URL(request.url).pathname];
        for await (const part of parts()) out.push(part);
        try { null.x } catch (e) { out.push(String(e)) }
        return Response.json(out);
    } }""",
    f"const t = Date.now(), text = {'x' * 500000!r}; export default {{ fetch() {{ return new Response(text + t) }} }}",
]


def compile_worker(source, *bodies):
    # Same layout as scriptw_load_artifact: key, native, bindings, modules, source.
    request = bytes(64) + b"\1" + struct.pack("<II", 0, 0) + source.encode()
    result = subprocess.run([SERVER, "--compile-scriptw", *bodies], input=request,
                            stdout=subprocess.PIPE, check=True).stdout
    assert result[0] == 1 and result[1:9] != b"DDPARK01", result[:200]
    size, = struct.unpack_from("<I", result, 33)
    return result[45:45 + size], result[45 + size:-32]


def main():
    source, = ROOT.glob("out/wtime-*/src")
    goosew = max(ROOT.glob("toolchain/goose-to-wasm-*/bin/goosew"))
    aot = max(ROOT.glob("toolchain/wtime-v*/wtime-aot"))
    with TemporaryDirectory(dir=ROOT / "out") as temp:
        temp = Path(temp)
        bodies = temp / "runtime"
        subprocess.run([SERVER, "--compile-runtime", bodies], check=True)
        assert bodies.stat().st_mode & 0o022 == 0
        damaged = temp / "damaged"
        data = bytearray(bodies.read_bytes())
        data[len(data) // 2] ^= 1

        compiled = []
        for i, worker in enumerate(WORKERS):
            path = temp / f"{i}.wasm"
            wasm, image = compile_worker(worker, bodies)
            path.write_bytes(wasm)
            assert (wasm, image) != compile_worker(worker)
            # A damaged file is ignored and removed.
            damaged.write_bytes(data)
            damaged.chmod(0o600)
            assert compile_worker(worker, damaged)[0] == wasm
            assert not damaged.exists() and bodies.exists()
            compiled.append((path, image))

        shutil.copytree(source, temp / "src")
        shutil.copyfile(ROOT / "tests/bodies.goose", temp / "src/bodies.goose")
        built = subprocess.run(
            [goosew, "bodies.goose", "--target", "wasm-direct", "--wasm-bundled-host", "--wasm-memory64",
             "--wasm-max-pages", "1048576", "--cache-dir", ROOT / "out/goose-cache", "-O2", "-o", temp / "test.wasm"],
            cwd=temp / "src", stderr=subprocess.PIPE, text=True)
        assert built.returncode == 0, "\n".join(line for line in built.stderr.splitlines() if "error" in line)
        subprocess.run([aot, temp / "test.wasm", "-o", temp / "test"], check=True)
        out = subprocess.run([temp / "test", "--allow-files", ".", "--", "runtime",
                              *(path.name for path, _ in compiled)], cwd=temp, stdout=subprocess.PIPE, text=True).stdout
        assert out == "PASS\n", out
        for path, image in compiled:
            assert path.with_suffix(".wasm.elf").read_bytes() in image, path
    print("PASS reused runtime code is identical to newly compiled code")


if __name__ == "__main__":
    main()
