"""Build and exercise the standalone server against disposable storage."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import gzip
import hashlib
import hmac
import http.client
import http.server
import json
import os
import shutil
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time

from goose_host import checkout, ROOT, OUT

LINUX = "dc6550a698bcf52bcbe18fa915463c539918f0ce"
SQLITE = "603c14114abf615f1bafcb4ff0bd4a524aecfe04"
HTTPS = "4a453fc1162b1721cc5c22c2e1833b8b34b4a19a"


def extract(dest, revision, *paths):
    dest.mkdir()
    archive = subprocess.check_output(["git", "-C", checkout(dest.name), "archive", revision, *paths])
    subprocess.run(["tar", "-xf", "-", "-C", dest], input=archive, check=True)


def build(work, goosew, source, wtime, bootstrap, opt):
    extract(work/"linux", LINUX)
    sys.path.insert(0, str(work/"linux/integration"))
    import dd
    import full_dd
    import sql_registration
    from native_audit import check_compiler, static_elf

    dd.OUT.mkdir(exist_ok=True)
    reference = full_dd.sources(work)
    if (reference/"sqlite/host.goose").read_bytes() != (source/"sqlite/host.goose").read_bytes():
        raise ValueError("Review the SQLite ABI before updating the provider")
    sql_registration.build(work, checkout("sqlite"), reference, revision=SQLITE)
    extract(work/"https", HTTPS, "src", "scripts", "tests", "integrations/dd")
    subprocess.run([sys.executable, "-B", work/"https/scripts/prepare.py"], check=True)

    trace = work/"server.trace"
    subprocess.run(["strace", "-qq", "-f", "-e", "trace=execve,execveat,open,openat,openat2",
                    "-s", "1024", "-o", trace, sys.executable, "-B",
                    ROOT/"experiments/standalone/stage.py", work, source, wtime, goosew, bootstrap, opt],
                   check=True, timeout=300)
    tools = check_compiler(trace)
    wasm, elf = (work/"result"/name for name in ("worker.wasm", "worker.elf"))
    with wasm.open("rb") as f:
        assert f.read(8) == b"\0asm\1\0\0\0"
    static_elf(elf)
    print("Standalone DD", opt, wasm.stat().st_size, "Wasm bytes", elf.stat().st_size,
          "ELF bytes", sorted(tools), flush=True)
    return wasm, elf


def main():
    if not __debug__:
        sys.exit("Enable Python assertions for provider checks")
    goosew, source, wtime, bootstrap, target = sys.argv[1:]
    opt = os.environ.get("GOOSE_OPT", "-O2")
    os.environ.update(GOOSEW_DAEMON="0", GOOSE_OPT=opt, TMPDIR=str(OUT))
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        work = Path(tmp)
        wasm, elf = build(work, goosew, Path(source), wtime, bootstrap, opt)
        if target == "test-goose-server":
            sys.path.insert(0, str(work/"https/tests"))
            exercise(elf)
        wasm.replace(OUT/"dd_server_goose.wasm")
        elf.replace(OUT/"dd_server_goose")

class Peer(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.server.started.set()
        self.server.release.wait(5)
        blob = gzip.compress(b"hello from TLS")
        self.send_response(200)
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(blob)))
        self.end_headers()
        self.wfile.write(blob)


def deployment(version, port):
    fixture = Path(__file__).with_name("goose_server_worker.js").read_text()
    source = fixture.replace("VERSION", version).replace("PORT", str(port))
    config = dict(runtime="scriptw", public=True, egress_allow_hosts=["fixture.test"],
                  bindings=[dict(type="kv", binding="KV"), dict(type="memory", binding="M")])
    return dict(name="w", source=source, assets=[], server_modules=[], config=config, temporary=False)


def get(port, path, status=200, encoding="identity", worker="w"):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=15)) as conn:
        conn.request("GET", "/"+path, headers={"Host": worker+".example.com", "Accept-Encoding": encoding})
        reply = conn.getresponse()
        data = reply.read()
        assert reply.status == status, (path, reply.status, data[:256])
        assert reply.getheader("Content-Encoding", "identity") == encoding
        return gzip.decompress(data) if encoding == "gzip" else data


def cache_counts(proc):
    args = proc.args
    address = args[args.index("--bind-private-addr")+1]
    token = args[args.index("--private-token")+1]
    with closing(http.client.HTTPConnection(address, timeout=5)) as conn:
        conn.request("GET", "/metrics", headers={"Authorization": "Bearer "+token})
        reply = conn.getresponse()
        assert reply.status == 200
        metrics = dict(row.split() for row in reply.read().decode().splitlines() if row.startswith("dd_scriptw_"))
        return int(metrics["dd_scriptw_artifact_hits"]), int(metrics["dd_scriptw_compilations"])


def check_crypto(port):
    prk = hmac.digest(b"salt", b"secret", "sha256")
    results = json.loads(get(port, "crypto"))
    assert results == [
        hashlib.sha256(b"abc").hexdigest(),
        hashlib.pbkdf2_hmac("sha256", b"secret", b"salt", 2).hex(),
        hmac.digest(prk, b"info\x01", "sha256").hex(),
        hmac.digest(b"secret", b"payload", "sha256").hex(),
        "0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf",
        "00"*16,
    ], results


def check_server(elf, root, peer):
    from live_registered import launch

    (root/"https-routes").write_text(f"fixture.test:{peer.server_port} 127.0.0.1\n")
    shutil.copyfile(root/"ca.der", root/"https-root.der")
    with launch(elf, root) as (port, post, proc):
        first = post("/v1/deploy", deployment("first", peer.server_port))["deployment_id"]
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (0, 1)
        artifact, = root.glob("scriptw-*")
        for encoding in ("identity", "gzip"):
            assert get(port, "large", encoding=encoding) == b"abcdefgh"*12000
        check_crypto(port)
        assert get(port, "put") == b"saved"
        assert [row["key"] for row in json.loads(get(port, "list"))] == ["bytes", "key"]
        assert get(port, "mem") == b"1"
        assert get(port, "mem") == b"2"
        print("PASS large responses, gzip, WebCrypto, KV and Memory", flush=True)
        with ThreadPoolExecutor(2) as pool:
            request = pool.submit(get, port, "tls")
            try:
                assert peer.started.wait(5)
                deploy = pool.submit(post, "/v1/deploy", deployment("second", peer.server_port))
                time.sleep(0.1)
                assert not deploy.done(), "deployed while previous generation was active"
            finally:
                peer.release.set()
            assert request.result() == b"hello from TLS"
            assert deploy.result()["deployment_id"] != first
        assert get(port, "") == b"second"
        assert len(list(root.glob("scriptw-*"))) == 2
        shutil.copyfile(root/"unrelated.der", root/"https-root.der")
        assert get(port, "tls", 502) == b"failed"
        print("PASS verified HTTPS, generation drain, replacement and rejection of unrelated CA", flush=True)
    with launch(elf, root) as (port, post, proc):
        assert get(port, "") == b"second"
        assert cache_counts(proc) == (1, 0)
        assert get(port, "mem") == b"3"
        assert get(port, "read") == b"the value"
        assert get(port, "bytes") == bytes([0, 2, 255])
        command = dict(worker="w", deployment_id=first)
        assert post("/v1/admin/rollback", command)["deployment_id"] == first
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (2, 0)
    data = artifact.read_bytes()
    artifact.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    with launch(elf, root) as (port, post, proc):
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (0, 1)
        # Eight further identities fill the template registry. Serve a warm
        # worker first so the process has inherited the newer generation.
        for i in range(8):
            item = deployment("second", peer.server_port)
            item["name"] = f"copy{i}"
            post("/v1/deploy", item)
        shutil.copyfile(root/"ca.der", root/"https-root.der")
        peer.started.clear()
        peer.release.clear()
        with ThreadPoolExecutor(1) as pool:
            request = pool.submit(get, port, "tls", worker="copy7")
            try:
                assert peer.started.wait(5)
                get(port, "", 503)
                assert cache_counts(proc) == (8, 1)
            finally:
                peer.release.set()
            assert request.result() == b"hello from TLS"
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (9, 1)
        item["source"] = "x"*12289
        post("/v1/deploy", item, 400)
        assert get(port, "", worker="copy7") == b"second"
    databases = list(root.rglob("*.db"))
    assert databases
    for db in databases:
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], db
    print("PASS restart, cache hits, rollback, artifact recovery, eviction and SQLite integrity")


def exercise(elf):
    from test import certificates

    with tempfile.TemporaryDirectory() as tmp, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Peer) as peer:
        root = Path(tmp)
        certificates(root)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(root/"leaf.pem", root/"leaf.key")
        peer.socket = ctx.wrap_socket(peer.socket, server_side=True)
        peer.started = threading.Event()
        peer.release = threading.Event()
        thread = threading.Thread(target=peer.serve_forever)
        thread.start()
        try:
            check_server(elf, root, peer)
        finally:
            peer.shutdown()
            thread.join()


if __name__ == "__main__":
    main()
