"""Run dd's HTTP helpers over Goose TLS using the upstream local TLS peer."""
from pathlib import Path
import gzip
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REV = "24cffd6c852ff845c7a160ee94335b21987ea157"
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
    compressed = gzip.compress(b"bin\0ary", mtime=0)
    head = (b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n"
            b"X-Test: ok\r\n\r\n" % len(compressed))
    check("decoded body and filtered headers", [head, compressed], b"200\nX-Test:ok\nbin\0ary")
    corrupt = bytearray(compressed)
    corrupt[-8] ^= 1
    check("bad gzip checksum", [head, corrupt], b"decode error")
    check("redirect remains visible to worker",
          [b"HTTP/1.1 302 Found\r\nLocation: https://other.test/\r\nContent-Length: 0\r\n\r\n"],
          b"302\nLocation:https://other.test/\nContent-Length:0\n")
    check("truncated body", [b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nab"],
          b"truncated", truncate=True)
    check("hostname mismatch", [], b"TLS error", host="other.test", reject=True)
    check("untrusted issuer", [], b"TLS error", roots="unrelated", reject=True)
