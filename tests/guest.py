"""Check that compiled workers cannot leave their memory, stack or time."""
import os
from pathlib import Path
import shlex
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
I32 = 0x7F


def number(n):
    out = b""
    while n > 0x7F:
        out, n = out + bytes([n & 0x7F | 0x80]), n >> 7
    return out + bytes([n])


def vector(items):
    return number(len(items)) + b"".join(items)


def section(kind, items):
    body = vector(items)
    return bytes([kind]) + number(len(body)) + body


def code(text):
    body = b"\0" + bytes.fromhex(text) + b"\x0b"
    return number(len(body)) + body


def module():
    """Export one function for each number of parameters that dd calls."""
    types = [b"\x60" + bytes([n]) + bytes([I32]) * n + bytes([1, I32]) for n in range(3)]
    names = {"dd_init": 0, "dd_alloc": 1, "dd_result": 1, "dd_state": 1, "dd_fetch": 2}
    bodies = [
        "3f00",                         # memory.size
        "2000 280200",                  # load at p
        "2000 2802f0ffffff07",          # load at p + 0x7ffffff0
        "2000 4107 360200 4101",        # store 7 at p
        # fetch(0, _) loops, (1, _) recurses, (2, p) grows and loads at p, (3, n) counts to n
        "2000 45 0440 0340 0c00 0b 0b"
        "2000 4101 46 0440 4101 2001 1004 4101 6a 0f 0b"
        "2000 4102 46 0440 4101 4000 1a 2001 1001 0f 0b"
        "4100 2100 0340 2000 4101 6a 2200 2001 49 0d00 0b 2000",
    ]
    return b"\0asm\1\0\0\0" + b"".join([
        section(1, types),
        section(3, [bytes([n]) for n in names.values()]),
        section(5, [b"\1\1\3"]),
        section(7, [vector([bytes([c]) for c in name.encode()]) + bytes([0, i]) for i, name in enumerate(names)]),
        section(10, [code(body) for body in bodies]),
    ])


def main():
    guest, = ROOT.glob("out/wtime-*/dd-guest.so")
    with TemporaryDirectory() as temp:
        wasm, program = Path(temp) / "wasm", Path(temp) / "test"
        wasm.write_bytes(module())
        subprocess.run([*shlex.split(os.environ.get("CC", "clang")), "-O1", "-w", "-pthread",
                        f'-DDD_GUEST="{guest}"', ROOT / "tests/guest.c", "-lcrypto", "-ldl", "-o", program], check=True)
        subprocess.run([program, wasm], check=True)
    print("PASS workers trap on bad addresses, deep recursion, spent fuel and deadlines")


if __name__ == "__main__":
    main()
