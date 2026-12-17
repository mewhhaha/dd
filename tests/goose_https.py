"""Run dd's HTTP helpers over Goose TLS using the upstream local TLS peer."""
from pathlib import Path
import gzip
import os
import shutil
import subprocess
import sys
import tempfile
import zlib

ROOT = Path(__file__).resolve().parents[1]
REV = "4a453fc1162b1721cc5c22c2e1833b8b34b4a19a"
repo = Path(os.environ.get("GOOSE_HTTPS", ROOT.parent / "goose-https"))
if not repo.is_dir():
    sys.exit("Set GOOSE_HTTPS to a checkout of mewhhaha/goose-https")
stage = ROOT / "out" / f"goose-https-{REV}"
stage.mkdir(parents=True, exist_ok=True)
# Use the pinned test driver and TLS implementation without writing to the checkout.
archive = subprocess.check_output(["git", "-C", repo, "archive", REV, "src", "tests", "scripts", "vendor/goose-codecs"])
subprocess.run(["tar", "-xf", "-", "-C", stage], input=archive, check=True)
subprocess.run([sys.executable, "-B", stage / "scripts/prepare.py"], check=True)
sys.path.insert(0, str(stage / "tests"))
from test import BUILD, REQUEST, certificates, compile_test, exchange_with

shutil.copytree(stage / "vendor/goose-codecs/codecs", BUILD / "codecs", dirs_exist_ok=True)
(BUILD / "platform").mkdir(exist_ok=True)
for module in ("ascii.goose", "http.goose"):
    shutil.copyfile(ROOT / "src/platform" / module, BUILD / "platform" / module)
client = compile_test("dd_https", "aot", "release", ROOT / "tests")
request = REQUEST.replace(b"X-Test: goose\r\n", b"X-Test: goose\r\nX-Empty:\r\n")
request = request.replace(b"Accept-Encoding: identity", b"Accept-Encoding: deflate, gzip, br, zstd")
with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    certificates(directory)

    def check(name, wire, expected, **options):
        exchange_with(client, directory, name, wire, expected, request_bytes=request, **options)

    check("verified binary POST and repeated headers",
          [b"HTTP/1.1 200 OK\r\nSet-Cookie: a\r\nSet-Cookie: b\r\nContent-Length: 3\r\n\r\nx", b"\0y"],
          b"200\nSet-Cookie:a\nSet-Cookie:b\nContent-Length:3\nx\0y")

    def coded(name, coding, data, expected=b"decode error"):
        head = (b"HTTP/1.1 200 OK\r\nContent-Encoding: %s\r\nContent-Length: %d\r\n"
                b"X-Test: ok\r\n\r\n" % (coding, len(data)))
        check(name, [head, data], expected)

    plain = b"bin\0ary"
    compressed = gzip.compress(plain, mtime=0)
    # Binary fixtures from brotli -q 3 -c and zstd -q -c on the same input.
    for coding, data in [(b"GZip", compressed), (b"deflate", zlib.compress(plain)),
                         (b"br", bytes.fromhex("0f038062696e0061727903")),
                         (b"zstd", bytes.fromhex("28b52ffd045839000062696e006172792ad2009f"))]:
        coded(f"decode {coding.decode()} and filter headers", coding, data, b"200\nX-Test:ok\n" + plain)
    corrupt = bytearray(compressed)
    corrupt[-8] ^= 1
    coded("bad gzip checksum", b"gzip", corrupt)
    coded("oversized decoded body", b"gzip", gzip.compress(b"x" * 4097))
    coded("stacked encodings", b"gzip, br", compressed)
    coded("duplicate encodings", b"gzip\r\nContent-Encoding: gzip", compressed)
    check("redirect remains visible to worker",
          [b"HTTP/1.1 302 Found\r\nLocation: https://other.test/\r\nContent-Length: 0\r\n\r\n"],
          b"302\nLocation:https://other.test/\nContent-Length:0\n")
    check("truncated body", [b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nab"],
          b"truncated", truncate=True)
    check("hostname mismatch", [], b"TLS error", host="other.test", reject=True)
    check("untrusted issuer", [], b"TLS error", roots="unrelated", reject=True)
