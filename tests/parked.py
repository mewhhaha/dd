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


def main():
    guest, = ROOT.glob("out/wtime-*/dd-guest.so")
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        text = "".join(chr(97 + i * i % 26) for i in range(1 << 20))
        park(temp / "large", f"const text = {text!r}; export default {{ fetch() {{ return new Response(text) }} }}")
        park(temp / "small", "export default { fetch() { return new Response('ok') } }")
        subprocess.run([*shlex.split(os.environ.get("CC", "clang")), "-O1", "-w", "-pthread",
                        f'-DDD_GUEST="{guest}"', ROOT / "tests/parked.c", "-lcrypto", "-ldl", "-o", temp / "test"],
                       check=True)
        subprocess.run([temp / "test", temp / "large", temp / "small"], check=True)


if __name__ == "__main__":
    main()
