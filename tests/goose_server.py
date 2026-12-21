"""Build and exercise the standalone server against disposable storage."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import base64
import gzip
import hashlib
import hmac
import http.client
import http.server
import json
import os
import select
import shutil
import sqlite3
import shlex
import signal
import socket
import socketserver
import ssl
import subprocess
import sys
import tempfile
import threading
import time

from goose_host import adapt_linux_to_wtime, checkout, extract, ROOT, OUT, PROVIDERS


def build(work, goosew, source, wtime, bootstrap, opt):
    extract("linux", work/"linux")
    sys.path.insert(0, str(work/"linux/integration"))
    import dd
    import full_dd
    import sql_registration
    from native_audit import check_compiler, static_elf

    dd.OUT.mkdir(exist_ok=True)
    reference = full_dd.sources(work)
    if (reference/"sqlite/host.goose").read_bytes() != (source/"sqlite/host.goose").read_bytes():
        raise ValueError("Review the SQLite ABI before updating the provider")
    sql_registration.build(work, checkout("sqlite"), reference, revision=PROVIDERS["sqlite"])
    # SQL registration uses the Linux provider’s own wtime. Only adapt the final DD link.
    adapt_linux_to_wtime(work/"linux")
    extract("https", work/"https", "src", "scripts", "tests", "integrations/dd")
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

class Resolver(socketserver.StreamRequestHandler):
    def handle(self):
        size = int.from_bytes(self.rfile.read(2), "big")
        query = self.rfile.read(size)
        assert query[2:12] == bytes.fromhex("01000001000000000000")
        kind = int.from_bytes(query[-4:-2], "big")
        self.server.questions.append(kind)
        address = self.server.addresses[kind]
        answer = query[:2]+bytes.fromhex("81800001000100000000")+query[12:]
        answer += bytes.fromhex("c00c")+query[-4:]+bytes.fromhex("00000001")+len(address).to_bytes(2, "big")+address
        self.wfile.write(len(answer).to_bytes(2, "big")+answer)


class Peer(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.server.started.set()
        self.server.release.wait(5)
        if self.path in ("/redirect", "/blocked"):
            self.send_response(302)
            location = "/data" if self.path == "/redirect" else "https://denied.test/data"
            self.send_header("Location", location)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        blob = gzip.compress(b"hello from TLS")
        self.send_response(200)
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(blob)))
        self.end_headers()
        self.wfile.write(blob)


def deployment(version, port):
    fixture = Path(__file__).with_name("goose_server_worker.js").read_text()
    source = fixture.replace("VERSION", version).replace("PORT", str(port))
    config = dict(runtime="scriptw", public=True, egress_allow_hosts=["fixture.test", "wrong.test", "internal.test"],
                  bindings=[dict(type="kv", binding="KV"), dict(type="memory", binding="M")])
    return dict(name="w", source=source, assets=[], server_modules=[], config=config, temporary=False)


def get(port, path, status=200, encoding="identity", worker="w", host="127.0.0.1"):
    with closing(http.client.HTTPConnection(host, port, timeout=15)) as conn:
        conn.request("GET", "/"+path, headers={"Host": worker+".example.com", "Accept-Encoding": encoding})
        reply = conn.getresponse()
        data = reply.read()
        assert reply.status == status, (path, reply.status, data[:256])
        assert reply.getheader("Content-Encoding", "identity") == encoding
        return gzip.decompress(data) if encoding == "gzip" else data


def admin_get(proc, path, status=200):
    args = proc.args
    address = args[args.index("--bind-private-addr")+1]
    token = args[args.index("--private-token")+1]
    with closing(http.client.HTTPConnection(address, timeout=5)) as conn:
        conn.request("GET", path, headers={"Authorization": "Bearer "+token})
        reply = conn.getresponse()
        assert reply.status == status, (reply.status, reply.read()[:100])
        return reply.read()


def scriptw_metrics(proc):
    rows = admin_get(proc, "/metrics").decode().splitlines()
    return dict(row.split() for row in rows if row.startswith(("dd_scriptw_", "dd_memory_")))


def cache_counts(proc):
    metrics = scriptw_metrics(proc)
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


def check_configuration(elf, root):
    args = [elf, "--allow-files", ".", "--", "--data-dir=", "--private-token", "test",
            "--https-ca-file=roots.pem", "--https-resolv-conf", "resolv.conf"]
    for routes in ("", "host 127.0.0.1", "host:0 127.0.0.1", "host:80 =127.0.0.1",
                   "127.0.0.1:80 127.0.0.2", "[::1]:80 127.0.0.1", "::1:80 ::1",
                   "host:80 ::1\nHOST:80 ::1", "[::ffff:127.0.0.1]:80 ::ffff:127.0.0.1"):
        (root/"plain").write_text(routes)
        result = subprocess.run([*args, "--http-routes=plain"], cwd=root, env={},
                                capture_output=True, timeout=5)
        assert result.returncode == 1 and b"invalid HTTP routes" in result.stderr, (routes, result.stderr[:256])
    for routes, expected in (("bad 127.0.0.1", b"invalid HTTPS routes"),
                             ("a.test:443 127.0.0.1\nA.test:443 127.0.0.2", b"invalid HTTPS routes"),
                             ("a.test:443 1::2::3", b"invalid HTTPS routes"),
                             ("a.test:443 ::ffff:127.0.0.1", b"invalid HTTPS routes"),
                             ("a.test:443 12345::", b"invalid HTTPS routes"),
                             ("a.test:443 1:2:3:4:5:6:7:8::", b"invalid HTTPS routes"),
                             ("a.test:443 127.0.0.1", b"invalid or unreadable HTTPS CA bundle")):
        (root/"routes").write_text(routes)
        if b"CA bundle" in expected:
            (root/"roots.pem").write_bytes((root/"ca.pem").read_bytes()+b"invalid\n")
        result = subprocess.run([*args, "--https-routes", "routes"], cwd=root, env={},
                                capture_output=True, timeout=5)
        assert result.returncode == 1 and expected in result.stderr, result.stderr[:256]
    shutil.copyfile(root/"ca.pem", root/"roots.pem")
    print("PASS invalid routes, duplicate destinations and malformed CA bundles", flush=True)


def check_outbound_handlers(port, dns, kind):
    from e2e import open_websocket, ws_encode_client_frame, ws_recv_frame

    # A worker allowlist and an HTTPS route do not grant cleartext access.
    # Check DNS too so a failed exchange cannot masquerade as an early denial.
    with open_websocket(port, "w") as sock:
        for path, expected, lookups in (
            ("plain", b"TypeError", []),
            ("blocked", b"denied", [kind]),
            ("redirect", b"redirected hello from TLS", [kind, kind]),
            ("data", b"hello from TLS", [kind]),
        ):
            dns.questions.clear()
            assert get(port, "probe/"+path) == expected, path
            assert dns.questions == lookups, (path, dns.questions)
            dns.questions.clear()
            sock.sendall(ws_encode_client_frame(1, ("/"+path).encode()))
            frame = ws_recv_frame(sock)
            assert frame == (1, expected), (path, frame)
            assert dns.questions == lookups, (path, dns.questions)
    print("PASS fetch and WebSocket wake HTTPS, redirects, gzip and egress checks", flush=True)


def check_server(elf, root, peer, dns):
    from live_registered import launch

    # The upstream launcher chooses ephemeral ports and a fresh private token.
    # Forward those arguments unchanged and add the operator configuration.
    wrapper = root/"test-server"
    wrapper.write_text(f'#!/bin/sh\nexec {shlex.quote(str(elf))} "$@" --https-ca-file roots.pem '
                       '--https-resolv-conf resolv.conf --https-routes routes\n')
    wrapper.chmod(0o700)
    address = peer.server_address[0]
    kind = 28 if peer.address_family == socket.AF_INET6 else 1
    resolver = f"[{address}]" if kind == 28 else address
    (root/"resolv.conf").write_text(f"nameserver {resolver}:{dns.server_address[1]}\n")
    shutil.copyfile(root/"ca.pem", root/"roots.pem")
    check_configuration(elf, root)
    (root/"routes").write_text(f"fixture.test:{peer.server_port} ={address}\n"
                               f"wrong.test:{peer.server_port} {address}\n")
    original = deployment("first", peer.server_port)
    original["source"] = "/*"+"x"*(1024*1024)+"*/\n"+original["source"]
    asset = base64.b64encode(b"asset"*10000).decode()
    original["assets"] = [dict(path="/asset", content_base64=asset)]
    original["server_modules"] = [dict(path="large.txt", type="Text", content_base64=asset)]
    with launch(wrapper, root) as (port, post, proc):
        first = post("/v1/deploy", original)["deployment_id"]
        detail = "/v1/admin/deployment?id="+first
        saved = json.loads(admin_get(proc, detail))["deployment"]
        for field in ("source", "assets", "server_modules"):
            assert saved[field] == original[field], field
        assert get(port, "asset") == b"asset"*10000
        print("PASS 1 MiB source, assets, private modules and deployment readback", flush=True)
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
        assert dns.questions == [kind]
        assert get(port, "denied", 502) == b"failed"
        assert dns.questions == [kind]  # egress check comes before DNS
        for blocked in ("::1", "::ffff:127.0.0.1", "fd00::1", "fe80::1", "2001:db8::1", "2002:7f00:1::"):
            dns.addresses[28] = socket.inet_pton(socket.AF_INET6, blocked)
            dns.questions.clear()
            assert get(port, "internal", 502) == b"failed"
            assert dns.questions == [28, 1] and peer.names == ["fixture.test"]
        dns.addresses[28] = socket.inet_pton(socket.AF_INET6, "::1")
        dns.questions.clear()
        assert get(port, "wrong", 502) == b"failed"
        assert not dns.questions and peer.names[-1] == "wrong.test"
        pin = dns.addresses[kind]
        dns.addresses[kind] = pin[:-1]+b"\x02"
        assert get(port, "tls", 502) == b"failed"
        assert dns.questions == [kind]  # no fallback from a mismatched pin
        dns.addresses[kind] = pin
        shutil.copyfile(root/"unrelated.pem", root/"roots.pem")
        assert get(port, "tls", 502) == b"failed"
        assert len(peer.names) == 3 and peer.names[-1] == "fixture.test"
        # Cycle all transfer workers after rotation, including the worker
        # that cached a good CA before the replacement.
        for _ in range(4):
            assert get(port, "tls", 502) == b"failed"
        print("PASS DNS, private address denial, egress, TLS identity, trust rotation and replacement", flush=True)
    with launch(wrapper, root) as (port, post, proc):
        assert get(port, "") == b"second"
        assert cache_counts(proc) == (1, 0)
        assert get(port, "mem") == b"3"
        assert get(port, "read") == b"the value"
        assert get(port, "bytes") == bytes([0, 2, 255])
        command = dict(worker="w", deployment_id=first)
        object_path = root/("dd-object-v1-"+hashlib.sha256(original["source"].encode()).hexdigest())
        object_path.write_bytes(b"damaged")
        admin_get(proc, detail, 503)
        post("/v1/admin/rollback", command, 503)
        assert get(port, "") == b"second"
        object_path.write_bytes(original["source"].encode())
        assert post("/v1/admin/rollback", command)["deployment_id"] == first
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (2, 0)
    data = artifact.read_bytes()
    artifact.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    with launch(wrapper, root) as (port, post, proc):
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (0, 1)
        # Losing a template does not invalidate the live instance. Then
        # occupy all eight lanes to exercise an actual cold miss under load.
        for i in range(8):
            item = deployment("second", peer.server_port)
            item["name"] = f"copy{i}"
            post("/v1/deploy", item)
        assert get(port, "") == b"first"
        assert cache_counts(proc) == (8, 1)
        for i in range(8):
            assert get(port, "", worker=f"copy{i}") == b"second"
        shutil.copyfile(root/"ca.pem", root/"roots.pem")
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
        assert get(port, "asset") == b"asset"*10000
        assert get(port, "", worker="copy7") == b"second"
        check_outbound_handlers(port, dns, kind)
    databases = list(root.rglob("*.db"))
    assert databases
    for db in databases:
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], db
    print("PASS restart, cache hits, rollback, artifact recovery, eviction and SQLite integrity")


def exercise_family(elf, family, address):
    from test import certificates

    class PeerServer(http.server.ThreadingHTTPServer):
        address_family = family

    class ResolverServer(socketserver.ThreadingTCPServer):
        address_family = family

    print("Testing DNS and HTTPS over", address, flush=True)
    with tempfile.TemporaryDirectory() as tmp, PeerServer((address, 0), Peer) as peer:
        root = Path(tmp)
        certificates(root)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(root/"leaf.pem", root/"leaf.key")
        peer.names = []
        ctx.set_servername_callback(lambda sock, name, ctx: peer.names.append(name))
        peer.socket = ctx.wrap_socket(peer.socket, server_side=True)
        peer.started = threading.Event()
        peer.release = threading.Event()
        thread = threading.Thread(target=peer.serve_forever)
        thread.start()
        try:
            with ResolverServer((address, 0), Resolver) as dns:
                dns.addresses = {1: socket.inet_aton("127.0.0.1"), 28: socket.inet_pton(socket.AF_INET6, "::1")}
                dns.questions = []
                service = threading.Thread(target=dns.serve_forever)
                service.start()
                try:
                    check_server(elf, root, peer, dns)
                finally:
                    dns.shutdown()
                    service.join()
        finally:
            peer.shutdown()
            thread.join()


def check_http(elf):
    from e2e import (check_fragment_errors, check_outbound, open_websocket,
                     outbound_origin, ws_encode_client_frame, ws_recv_frame)
    from live_registered import launch

    with tempfile.TemporaryDirectory() as tmp, outbound_origin() as v4, outbound_origin("::1") as v6:
        root = Path(tmp)
        wrapper = root/"test-server"
        wrapper.write_text(f'#!/bin/sh\nexec {shlex.quote(str(elf))} "$@" --http-routes routes\n')
        wrapper.chmod(0o700)
        # localhost has a host route but no worker grant. The IPv4 literal
        # has a worker grant for every port but a host route for only one.
        (root/"routes").write_text(f"127.0.0.1:{v4} 127.0.0.1\nlocalhost:{v4} 127.0.0.1\n"
                                   f"fixture.test:{v4} 127.0.0.1\n[::1]:{v6} ::1\n")
        config = dict(runtime="scriptw", public=True, bindings=[dict(type="memory", binding="WS_MEM")],
                      egress_allow_hosts=["127.0.0.1", f"[::1]:{v6}", "fixture.test"])
        with launch(wrapper, root) as (port, post, proc):
            post("/v1/deploy", dict(name="cws", config=config, assets=[], server_modules=[], temporary=False,
                                    source=Path(__file__).with_name("crypto_ws.js").read_text()))
            check_outbound(port, v4)
            check_fragment_errors(port)
            with open_websocket(port, "cws") as sock:
                for authority, expected in [(f"fixture.test:{v4}", b"decoded"), (f"[::1]:{v6}", b"decoded"),
                                            ("127.0.0.1:1", b"TypeError: HTTP destination unavailable or disallowed by --http-routes")]:
                    sock.sendall(ws_encode_client_frame(1, f"http://{authority}/start".encode()))
                    frame = ws_recv_frame(sock)
                    assert frame == (1, expected), (authority, frame)
    print("PASS standalone HTTP routes, worker grants, WebSocket wake, redirects, headers and gzip", flush=True)


def check_module_transfer(elf):
    from live_registered import launch

    def deployment(name, version):
        source = ('let n = 0; export default { fetch() { return new Response("'
                  + version + '/" + (++n)); } };')
        return dict(name=name, source=source, assets=[], server_modules=[], temporary=False,
                    config=dict(public=True, runtime="scriptw"))

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        wrapper = root/"test-server"
        wrapper.write_text(f'#!/bin/sh\nexport DD_SCRIPTW_THREADS=2\nexec {shlex.quote(str(elf))} '
                           '--allow-env DD_SCRIPTW_THREADS "$@"\n')
        wrapper.chmod(0o700)
        with launch(wrapper, root) as (port, post, proc):
            def children():
                path = Path(f"/proc/{proc.pid}/task/{proc.pid}/children")
                return set(map(int, path.read_text().split()))

            def visit(name, expected):
                value = get(port, "", worker=name)
                assert value == expected, (name, value, expected)

            first = deployment("a", "old")
            original = post("/v1/deploy", first)["deployment_id"]
            before = children()
            visit("a", b"old/1")
            healthy, = children() - before
            post("/v1/deploy", deployment("b", "other"))
            visit("a", b"old/2")
            before = children()
            visit("b", b"other/1")
            stalled, = children() - before
            assert healthy in children()
            post("/v1/deploy", dict(first, source="export default { broken( "), 400)
            visit("a", b"old/3")
            visit("b", b"other/2")

            # A stopped recipient must neither freeze the supervisor nor
            # publish a partial replacement. The other core retains its heap.
            os.kill(stalled, signal.SIGSTOP)
            start = time.monotonic()
            failed = post("/v1/deploy", deployment("a", "other"), 503)
            elapsed = time.monotonic()-start
            assert b"acknowledge" in failed and elapsed < 5, (elapsed, failed)
            assert stalled not in children() and healthy in children()
            visit("a", b"old/4")
            before = children()
            visit("b", b"other/1")
            replacement, = children() - before
            post("/v1/deploy", deployment("a", "other"))
            visit("a", b"other/1")
            visit("b", b"other/2")

            # An executor lost before a rollback cannot leave an old
            # acknowledgment or a pending install for its successor.
            os.kill(replacement, signal.SIGKILL)
            rollback = dict(worker="a", deployment_id=original)
            post("/v1/admin/rollback", rollback, 503)
            visit("a", b"other/2")
            visit("b", b"other/1")
            post("/v1/admin/rollback", rollback)
            visit("a", b"old/1")
            visit("b", b"other/2")
            assert healthy in children()

            # A request can itself trigger distribution after eviction.
            # Refuse it once, then allow an explicit retry on a new core.
            for i in range(8):
                name = f"copy{i}"
                post("/v1/deploy", deployment(name, "other"))
                visit(name, b"other/1")
            os.kill(healthy, signal.SIGSTOP)
            get(port, "", 503, worker="a")
            assert healthy not in children()
            visit("a", b"old/1")
            visit("a", b"old/2")
    print("PASS warm module transfer, failed compilation, stalled and dead executor recovery, rollback", flush=True)


def check_response_cache(elf):
    from live_registered import launch

    def request(path="/", method="GET", **headers):
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=15)) as conn:
            conn.request(method, path, headers={"Host": "w.example.com", **headers})
            reply = conn.getresponse()
            body = reply.read()
            assert reply.status == 200, (path, reply.status, body[:128])
            if "Accept-Encoding" in headers:
                assert reply.getheader("Content-Encoding") == "gzip"
                body = gzip.decompress(body)
            return body, reply.getheader("x-dd-cache")

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        item = dict(name="w", source=Path(__file__).with_name("goose_cache_worker.js").read_text(),
                    assets=[], server_modules=[], temporary=False,
                    config=dict(runtime="scriptw", public=True, cache=dict(enabled=True)))
        with launch(elf, root) as (port, post, _):
            post("/v1/deploy", item)
            assert request() == (b"1", None)
            assert request(Cookie="session=test") == (b"2", None)
            assert request(Authorization="Bearer test") == (b"3", None)
            assert request() == (b"1", "HIT")
            assert request(**{"Accept-Language": "fr"}) == (b"4", None)
            assert request(method="HEAD", **{"Accept-Language": "fr"}) == (b"", "HIT")
            for path in ("/private", "/cookie", "/zero"):
                first, second = request(path), request(path)
                assert first[1] is None and second[1] is None and first[0] != second[0], (path, first, second)
            body = b"response text "*2048
            assert request("/large", **{"Accept-Encoding": "gzip"}) == (body, None)
            assert request("/large") == (body, "HIT")
            assert request("/large", **{"Accept-Encoding": "gzip"}) == (body, "HIT")
        with launch(elf, root) as (port, post, _):
            assert request("/large") == (body, "HIT")
            assert request("/private") == (b"1", None)
            item["source"] = item["source"].replace("response text ", "replacement ")
            post("/v1/deploy", item)
            assert request("/large") == (b"replacement "*2048, None)
        with closing(sqlite3.connect(root/"cache.db")) as db:
            assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            stored = db.execute("SELECT body FROM cache_entries WHERE cache_key LIKE '%/large'").fetchall()
            assert sorted(stored) == sorted([(body,), (b"replacement "*2048,)])
    print("PASS response cache bypass, variants, encoded hits, restart and redeployment", flush=True)


def check_services(elf):
    from e2e import build_pure_wasm_fetch_worker
    from live_registered import launch

    def deploy(name, source, bindings=(), modules=()):
        config = dict(public=name not in ("target", "wasm"), bindings=bindings)
        if source:
            config["runtime"] = "scriptw"
        post("/v1/deploy", dict(name=name, source=source, assets=[], temporary=False,
                                server_modules=modules, config=config))

    target = """
let calls = 0;
export default { async fetch(req, env) {
  const old = await env.KV.get("key");
  const body = await req.text();
  if (body === "delete") await env.KV.delete("key");
  else await env.KV.put("key", body);
  return Response.json([++calls, old, req.method, new URL(req.url).pathname, req.headers.get("x-test")],
                       {status: 202, headers: {"x-origin": "target"}});
}};
"""
    caller = """
let calls = 0;
export default { async fetch(req, env) {
  const n = ++calls;
  const body = new URL(req.url).pathname.slice(1);
  const r = await env.TARGET.fetch("http://internal/inbox", {
    method: "POST", headers: {"x-test": "sent"}, body
  });
  const wasm = await env.WASM.fetch("http://internal/wasm");
  return Response.json([n, r.status, r.headers.get("x-origin"), await r.json(),
                        wasm.status, wasm.headers.get("x-wasm"), await wasm.text()]);
}};
"""

    def call(body, n, old):
        assert json.loads(get(port, body, worker="caller")) == [
            n, 202, "target", [n, old, "POST", "/inbox", "sent"], 201, "yes", "wasm-fetch-ok"]

    with tempfile.TemporaryDirectory() as tmp, launch(elf, Path(tmp)) as (port, post, proc):
        deploy("target", target, [dict(type="kv", binding="KV")])
        wasm = base64.b64encode(build_pure_wasm_fetch_worker()).decode()
        deploy("wasm", "", modules=[dict(path="worker.wasm", type="CompiledWasm", content_base64=wasm)])
        services = [dict(type="service", binding="TARGET", service="target"),
                    dict(type="service", binding="WASM", service="wasm")]
        deploy("caller", caller, services)
        call("first", 1, None)
        call("second", 2, "first")
        # Evict both scripts, then reload only the caller. The target must
        # load while that caller is suspended, without restarting its fetch.
        for i in range(8):
            deploy(f"filler{i}", 'export default { fetch() { return new Response("ok"); } };')
        for i in range(8):
            assert get(port, "", worker=f"filler{i}") == b"ok"
        hits, builds = cache_counts(proc)
        call("delete", 1, "second")
        call("last", 2, None)
        assert cache_counts(proc) == (hits+2, builds)

        # A new deployment must retire the private template and resolve the
        # same binding to the replacement with its own storage permissions.
        deploy("target", """
export default { async fetch(req, env) {
  const box = env.M.get("box");
  await box.atomic(tx => tx.put("n", (tx.get("n") || 0) + 1));
  return Response.json(await box.read(tx => tx.get("n")));
}};
""", [dict(type="memory", binding="M")])
        for n in (1, 2):
            assert json.loads(get(port, "new", worker="caller")) == [
                n+2, 200, None, n, 201, "yes", "wasm-fetch-ok"]
    print("PASS private Scriptw and Wasm services, storage, cold targets and replacement", flush=True)


def check_output_limit(elf):
    from live_registered import launch

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        item = deployment("live", 443)
        # Prewarm the image so only the durable source is charged on restart.
        with launch(elf, root) as (_, post, _proc):
            post("/v1/deploy", item)
        size = len(item["source"].encode())
        wrapper = root/"test-server"
        wrapper.write_text(f'#!/bin/sh\nexec {shlex.quote(str(elf))} --output-limit {size} "$@"\n')
        wrapper.chmod(0o700)
        with launch(wrapper, root) as (port, post, proc):
            # One exact fit, then a refusal with the previous route intact.
            saved = post("/v1/deploy", item)["deployment_id"]
            assert cache_counts(proc)[1] == 0
            # A cold replacement cannot cache its image or save its source.
            post("/v1/deploy", deployment("next", 443), 503)
            assert select.select([proc.stderr], [], [], 5)[0]
            assert proc.stderr.readline() == b"dd: artifact persistence failed\n"
            assert get(port, "") == b"live"
            check_crypto(port)
            admin_get(proc, "/v1/admin/deployment?id="+saved)
        with launch(elf, root) as (port, post, _proc):
            assert get(port, "") == b"live"
            post("/v1/deploy", deployment("next", 443))
            assert get(port, "") == b"next"
    print("PASS cumulative output limit, live route and recovery after refused write", flush=True)


def check_worker_execution(elf):
    """Keep live values across exceptions, suspended storage calls and a fuel trap."""
    from live_registered import launch

    source = """
    function unwind(x, depth) {
      if (!depth) throw new Error(String(x));
      const saved = x + 7;
      try {
        return unwind(x + 1, depth - 1);
      } catch (e) {
        if (depth === 1) throw new Error(e.message + "/" + saved);
        return e.message + "/" + saved;
      }
    }
    export default {
      async fetch(req, env) {
        if (new URL(req.url).pathname === "/fuel") {
          let x = 0;
          while (true) x = (x + 1) | 0;
        }
        const trace = [unwind(10, 2)];
        try {
          await env.KV.put("key", "value");
          const value = await env.KV.get("key");
          const count = await env.M.get("box").atomic(tx => {
            const n = (tx.get("count") || 0) + 1;
            tx.put("count", n);
            return n;
          });
          throw new Error(value + "/" + count);
        } catch (e) {
          trace.push(e.message, await env.KV.get("key"));
        } finally {
          trace.push("done");
        }
        return Response.json(trace);
      }
    };
    """
    config = dict(runtime="scriptw", public=True,
                  bindings=[dict(type="kv", binding="KV"), dict(type="memory", binding="M")])
    with tempfile.TemporaryDirectory() as tmp, launch(elf, Path(tmp)) as (port, post, _):
        post("/v1/deploy", dict(name="w", source=source, assets=[], server_modules=[],
                                config=config, temporary=False))
        assert json.loads(get(port, "")) == ["12/18/17", "value/1", "value", "done"]
        assert "out of fuel" in json.loads(get(port, "fuel", 500))["error"]
        assert json.loads(get(port, "")) == ["12/18/17", "value/2", "value", "done"]
    print("PASS exception unwinding, suspended storage calls and recovery after fuel exhaustion", flush=True)


def exercise(elf):
    from goose_durability import check_durability
    from goose_storage_regression import check_storage
    exercise_family(elf, socket.AF_INET, "127.0.0.1")
    exercise_family(elf, socket.AF_INET6, "::1")
    check_http(elf)
    check_module_transfer(elf)
    check_response_cache(elf)
    check_services(elf)
    check_output_limit(elf)
    check_worker_execution(elf)
    check_durability(elf, get, scriptw_metrics)
    check_storage(elf)


if __name__ == "__main__":
    main()
