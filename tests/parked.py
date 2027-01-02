"""Check that parked workers stay isolated when resuming one fails."""
import os
from pathlib import Path
import shlex
import struct
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def park(path, source):
    # Same layout as scriptw_load_artifact: key, native, bindings, modules, source.
    request = bytes(64) + b"\1" + struct.pack("<II", 0, 0) + source.encode()
    result = subprocess.run([ROOT / "out/dd_server", "--compile-scriptw"], input=request,
                            stdout=subprocess.PIPE, check=True).stdout
    assert result[:9] == b"\1DDPARK01", result[:200]
    path.write_bytes(result[1:])
    path.chmod(0o600)


def functions(count):
    names = [f"f{i}" for i in range(count)]
    return "".join(f"function {name}() {{ return 1 }}\n" for name in names) + \
        f"globalThis.all = [{','.join(names)}]; export default {{ fetch() {{ return new Response('ok') }} }}"


def stack_top(temp, count):
    """Return the size of the frame and which mapping its stack top moves with."""
    park(temp / "frame", functions(count))
    image = (temp / "frame").read_bytes()
    word = lambda at: struct.unpack_from("<Q", image, at)[0]
    cells = [word(word(184) + 8 * i) for i in range(word(128))]
    kind, = [cell & 3 for cell in cells if cell >> 2 == 288]
    return word(96), kind


def main():
    guest, = ROOT.glob("out/wtime-*/dd-guest.so")
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        text = "".join(chr(97 + i * i % 26) for i in range(1 << 20))
        park(temp / "large", f"const text = {text!r}; export default {{ fetch() {{ return new Response(text) }} }}")
        # A frame that fills its last page can end where linear memory begins.
        # Depending on the runtime's own functions, some builds never fill it:
        # then take the frame that comes closest.
        size, _ = stack_top(temp, 0)
        # Frames end at a multiple of 16 and a function can add an odd number of
        # words, so count in pairs.
        pair = stack_top(temp, 2)[0] - size
        count = max(range(4096), key=lambda n: (size + n * pair - 1) % 4096)
        assert stack_top(temp, 2 * count) == (size + count * pair, 3), "stack top moves with linear memory"
        park(temp / "small", "export default { fetch() { return new Response('ok') } }")
        subprocess.run([*shlex.split(os.environ.get("CC", "clang")), "-O1", "-w", "-pthread",
                        f'-DDD_GUEST="{guest}"', ROOT / "tests/parked.c", "-lcrypto", "-ldl", "-o", temp / "test"],
                       check=True)
        subprocess.run([temp / "test", temp / "large", temp / "small"], check=True)


if __name__ == "__main__":
    main()
