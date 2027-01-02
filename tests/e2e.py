#!/usr/bin/env python3
"""End-to-end integration test suite for the Goose rewrite of `dd`.

Exercises `out/dd_server` and `out/dd` CLI across:
- Control plane auth, health/readiness/metrics, admin drain/resume/checkpoint
- Deploying & invoking example workers (hello, router, memory, cache, cache-vary, wait-until-kv)
- Static assets + `_headers` custom header matching
- Pure-Wasm workers (`dd_alloc` + `dd_handle` and `dd_alloc` + `dd_fetch`)
- ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`)
- Scriptw async fetch, KV, restart, and service bindings (JS to JS, Scriptw and pure Wasm)
- Outbound redirects, gzip decoding and WebCrypto (digests, HMAC, AES-GCM, PBKDF2, HKDF, randomness)
- Structured memory values (Date, Map, Set, Uint8Array, BigInt)
- RFC 6455 WebSockets (`tx.accept()` + `wake(event)` text/binary/close)
- Scoped deploy tokens on public `/v1/deploy` (allow, capability denial, revoke)
- Deployment lifecycle (`list-deployments`, `inspect-deployment`, `rollback`, `undeploy`)
"""

import argparse
import base64
import ctypes
import ctypes.util
import gzip
import hashlib
import hmac
import http.client
import http.server
import itertools
import json
import os
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import platform
import tempfile
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_req(
    port: int,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def decode_variant(coding, data, size):
    if coding == "gzip":
        return gzip.decompress(data)
    if coding == "deflate":
        return zlib.decompress(data)
    # Use the decoders installed with the native development packages.
    output = ctypes.create_string_buffer(size)
    if coding == "br":
        decode = ctypes.CDLL(ctypes.util.find_library("brotlidec")).BrotliDecoderDecompress
        n = ctypes.c_size_t(size)
        assert decode(ctypes.c_size_t(len(data)), data, ctypes.byref(n), output) == 1
        assert n.value == size
    else:
        assert coding == "zstd"
        decode = ctypes.CDLL(ctypes.util.find_library("zstd")).ZSTD_decompress
        decode.restype = ctypes.c_size_t
        assert decode(output, ctypes.c_size_t(size), data, ctypes.c_size_t(len(data))) == size
    return output.raw


def check_encodings(port):
    host = {"Host": "encoded.example.com"}
    original = b"response text " * 2048

    def get(accept, path="/", **extra):
        return http_req(port, "GET", path, {**host, "Accept-Encoding": accept, **extra})

    for i, (accept, codec) in enumerate([
        ("gzip;q=0.25, BR;q=1", "br"), ("br;q=0, gzip", "gzip"),
        ("deflate", "deflate"), ("br;q=0, *;q=0.75", "zstd"),
    ]):
        status, headers, data = get(accept)
        assert status == 200 and headers.get("content-encoding") == codec, headers
        assert int(headers["content-length"]) == len(data) < len(original)
        assert headers["vary"].lower() == "origin, accept-encoding"
        assert headers["etag"] == 'W/"source"'
        if i:
            assert headers["x-dd-cache"] == "HIT"
        assert decode_variant(codec, data, len(original)) == original
    for accept in ("identity", "br;q=0", "gzip;q=0.5, identity", "br;q=1.5", ""):
        status, headers, body = get(accept)
        assert status == 200 and body == original and "content-encoding" not in headers
        assert headers["etag"] == '"source"' and headers["vary"].lower() == "origin, accept-encoding"
    assert get("*;q=0")[0] == 406
    assert get("br", **{"Cache-Control": "no-transform"})[2] == original
    assert get("br", Range="bytes=0-8")[2] == original
    for path in ("/no-transform", "/event", "/binary", "/partial", "/encoded"):
        status, headers, body = get("gzip", path)
        assert body == original and headers.get("content-encoding") == ("custom" if path == "/encoded" else None)
    assert get("br", "/small")[2] == b"short"
    status, headers, body = get("gzip, identity;q=0", "/small")
    assert status == 200 and gzip.decompress(body) == b"short"
    status, headers, body = http_req(port, "HEAD", "/", {**host, "Accept-Encoding": "gzip"})
    assert status == 200 and not body and headers["content-encoding"] == "gzip"
    assert int(headers["content-length"]) == len(get("gzip")[2])

    # The second response must not overtake an asynchronous compression job.
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        sock.sendall(b"GET / HTTP/1.1\r\nHost: encoded.example.com\r\nAccept-Encoding: gzip\r\n\r\n"
                     b"GET /small HTTP/1.1\r\nHost: encoded.example.com\r\nConnection: close\r\n\r\n")
        sock.shutdown(socket.SHUT_WR)
        with sock.makefile("rb") as wire:
            for expected in [original, b"short"]:
                assert wire.readline().startswith(b"HTTP/1.1 200 ")
                fields = http.client.parse_headers(wire)
                data = wire.read(int(fields["Content-Length"]))
                assert (gzip.decompress(data) if fields.get("Content-Encoding") else data) == expected
            assert not wire.read(1)


def open_websocket(pub_port: int, worker: str, path="/ws") -> socket.socket:
    # Raw RFC 6455 WebSocket handshake + text + binary + close
    ws_sock = socket.create_connection(("127.0.0.1", pub_port), timeout=5)
    try:
        key = base64.b64encode(b"0123456789abcdef").decode()
        hs = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {worker}.example.com\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode()
        ws_sock.sendall(hs)
        resp_hdr = b""
        while b"\r\n\r\n" not in resp_hdr:
            # The first frame may share a TCP write with the handshake.
            part = ws_sock.recv(1)
            assert part, resp_hdr
            resp_hdr += part
        assert b"101 Switching Protocols" in resp_hdr, resp_hdr
        expected_accept = base64.b64encode(
            hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
        ).decode()
        assert expected_accept.encode() in resp_hdr, resp_hdr

        return ws_sock
    except BaseException:
        ws_sock.close()
        raise


def check_websocket(pub_port: int, worker: str, origin: int | None = None) -> None:
    ws_sock = open_websocket(pub_port, worker)
    try:
        ws_sock.sendall(ws_encode_client_frame(1, b"hello-ws"))
        op, data = ws_recv_frame(ws_sock)
        assert op == 1 and data == b"hello-ws", (op, data)

        ws_sock.sendall(ws_encode_client_frame(2, b"\x00\x7f\xff"))
        op, data = ws_recv_frame(ws_sock)
        assert op == 2 and data == b"\x00\x7f\xff", (op, data)

        # A ping can interrupt a multi-frame character without dispatching
        # an incomplete message. A following binary message has its own opcode.
        ws_sock.sendall(ws_encode_client_frame(1, b"hello-\xe2", fin=False)
                        + ws_encode_client_frame(9, b"ping"))
        assert ws_recv_frame(ws_sock) == (10, b"ping")
        ws_sock.sendall(ws_encode_client_frame(0, b"\x82", fin=False)
                        + ws_encode_client_frame(0, b"\xac"))
        assert ws_recv_frame(ws_sock) == (1, "hello-€".encode())
        ws_sock.sendall(ws_encode_client_frame(2, b"", fin=False)
                        + ws_encode_client_frame(0, b"\x00\xff"))
        assert ws_recv_frame(ws_sock) == (2, b"\x00\xff")

        if origin is not None:
            for host, expected in [("127.0.0.1", b"decoded"), ("localhost", b"denied")]:
                endpoint = f"http://{host}:{origin}/final"
                ws_sock.sendall(ws_encode_client_frame(1, endpoint.encode()))
                assert ws_recv_frame(ws_sock) == (1, expected)

        ws_sock.sendall(ws_encode_client_frame(1, b"bye"))
        op, data = ws_recv_frame(ws_sock)
        assert op == 8 and struct.unpack("!H", data[:2])[0] == 1000 and data[2:] == b"done", (
            op,
            data,
        )
    finally:
        ws_sock.close()


def check_fragment_errors(port: int):
    for frames, code in [
        (ws_encode_client_frame(0, b"orphan"), 1002),
        (ws_encode_client_frame(1, b"a", fin=False) + ws_encode_client_frame(2, b"b"), 1002),
        (ws_encode_client_frame(2, b"a" * 524288, fin=False)
         + ws_encode_client_frame(0, b"b" * 524289), 1009),
    ]:
        with open_websocket(port, "cws") as sock:
            sock.sendall(frames)
            op, data = ws_recv_frame(sock)
            assert op == 8 and struct.unpack("!H", data[:2])[0] == code, (op, data[:40])


@contextmanager
def outbound_origin(address="127.0.0.1", port=0):
    class Server(http.server.ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in address else socket.AF_INET

    class Origin(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/files/report%202026.pdf?q=two%20words":
                if self.headers.get("X-Empty") != "" or self.headers.get("X-Test") != "a;b":
                    self.send_error(400)
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"report")
                return
            if self.path == "/start":
                self.send_response(302)
                self.send_header("Location", "/final")
                self.send_header("X-First", "discard")
                self.end_headers()
                return
            if self.path != "/final":
                self.send_error(404)
                return
            payload = gzip.compress(b"decoded")
            self.send_response(200)
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("X-Final", "yes")
            self.end_headers()
            self.wfile.write(payload)

    with Server((address, port), Origin) as origin:
        thread = threading.Thread(target=origin.serve_forever)
        thread.start()
        try:
            yield origin.server_port
        finally:
            origin.shutdown()
            thread.join()


def check_outbound(port: int, origin_port: int) -> None:
    check_websocket(port, "cws", origin_port)
    url = f"http://127.0.0.1:{origin_port}/start"
    st, _, body = http_req(port, "GET", "/outbound", {"Host": "cws.example.com", "X-Endpoint": url})
    assert st == 200, (st, body)
    assert json.loads(body) == {
        "status": 200, "body": "decoded", "first": None, "final": "yes",
        "encoding": None, "length": None, "manual": 302, "location": "/final",
        "url": url.replace("/start", "/final"), "followed": True, "cloned": True,
        "manualRedirect": False, "directRedirect": False, "report": "report",
    }, body


def run_cli(
    cli_bin: str,
    server_url: str,
    token: str,
    args: list[str],
    expect_ok: bool = True,
) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["DD_PRIVATE_TOKEN"] = token
    proc = subprocess.run(
        [cli_bin, "--server", server_url, *args],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if expect_ok and proc.returncode != 0:
        raise AssertionError(
            f"CLI failed ({proc.returncode}): {args}\nstdout={proc.stdout}\nstderr={proc.stderr}"
        )
    return proc


def check_cli_logins(cli_bin: str, project: Path, server: str, admin: str):
    project.mkdir()
    cli = str((ROOT / cli_bin).resolve())
    env = dict(os.environ, HOME=str(project))
    for key in ("DD_SERVER", "DD_TOKEN", "DD_PRIVATE_TOKEN", "PRIVATE_BEARER_TOKEN"):
        env.pop(key, None)

    def run(*args, **overrides):
        result = subprocess.run([cli, *args], cwd=project, env={**env, **overrides},
                                text=True, capture_output=True, timeout=10)
        assert result.returncode == 0, (args[0], result.stderr)
        return result.stdout.strip()

    other = "https://other.invalid/dd"
    (project / "dd.json").write_text(json.dumps({
        "base_url": other, "name": "login-test", "entrypoint": "worker.js",
    }))
    (project / "worker.js").write_text('export default {fetch(){return new Response("ok")}}')
    run("--server", server + "/", "auth", "login", "--token", admin)
    assert run("auth", "status") == "not authenticated"
    assert run("auth", "status", DD_SERVER=server) == "authenticated"
    assert run("--server", server + "/other", "auth", "status") == "not authenticated"

    run("auth", "login", "--token", "other-local-fixture")
    assert run("--server", other + "/", "auth", "status") == "authenticated"
    # Both deployment forms accept a server override after the command.
    run("deploy", "login-test", "worker.js", "--server", server + "/")
    run("deploy-config", "dd.json", "--server", server)
    run("auth", "logout", DD_SERVER=server)
    assert run("auth", "status") == "authenticated"
    assert run("--server", server, "auth", "status") == "not authenticated"
    run("list-deployments", DD_SERVER=server, DD_TOKEN=admin)
    run("auth", "logout")
    # Old builds stored a token without its server. Never infer its owner.
    (project / ".config/dd/auth.json").write_text('{"token":"unscoped-fixture"}')
    assert run("auth", "status") == "not authenticated"
    assert run("--server", server, "auth", "status") == "not authenticated"


def leb_u32(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def wasm_section(sec_id: int, payload: bytes) -> bytes:
    return bytes([sec_id]) + leb_u32(len(payload)) + payload


def wasm_vec(items: list[bytes]) -> bytes:
    return leb_u32(len(items)) + b"".join(items)


def wasm_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return leb_u32(len(b)) + b


def build_static_wasm_worker(export: str, msg: bytes) -> bytes:
    """Return a static frame at offset 64, keeping the request at offset 256."""
    # Types: 0=(i32)->(i32), 1=(i32,i32)->(i64)
    t0 = b"\x60\x01\x7f\x01\x7f"
    t1 = b"\x60\x02\x7f\x7f\x01\x7e"
    type_sec = wasm_section(1, wasm_vec([t0, t1]))
    func_sec = wasm_section(3, wasm_vec([b"\x00", b"\x01"]))
    mem_sec = wasm_section(5, wasm_vec([b"\x00\x01"]))  # min 1 page
    exp_sec = wasm_section(
        7,
        wasm_vec(
            [
                wasm_str("memory") + b"\x02\x00",
                wasm_str("dd_alloc") + b"\x00\x00",
                wasm_str(export) + b"\x00\x01",
            ]
        ),
    )
    # fn 0: dd_alloc -> i32.const 256
    f0 = b"\x00\x41\x80\x02\x0b"
    # fn 1: worker -> i64.const ((len << 32) | 64)
    packed = (len(msg) << 32) | 64
    # signed LEB128 for i64
    leb = bytearray()
    v = packed
    while True:
        b = v & 0x7F
        v >>= 7
        if (v == 0 and (b & 0x40) == 0) or (v == -1 and (b & 0x40) != 0):
            leb.append(b)
            break
        leb.append(b | 0x80)
    f1 = b"\x00\x42" + bytes(leb) + b"\x0b"
    code_sec = wasm_section(
        10,
        wasm_vec([leb_u32(len(f0)) + f0, leb_u32(len(f1)) + f1]),
    )
    # Data segment at offset 64: active mem 0, i32.const 64, end
    data_seg = b"\x00\x41\xc0\x00\x0b" + leb_u32(len(msg)) + msg
    data_sec = wasm_section(11, wasm_vec([data_seg]))
    return b"\x00asm\x01\x00\x00\x00" + type_sec + func_sec + mem_sec + exp_sec + code_sec + data_sec


def build_pure_wasm_handle_worker() -> bytes:
    return build_static_wasm_worker("dd_handle", b"wasm-handle-ok")


def wasm_pairs(headers: list[tuple[bytes, bytes]]) -> bytes:
    return b"".join(struct.pack("<II", len(k), len(v)) + k + v for k, v in headers)


def wasm_response(status: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bytes:
    return struct.pack("<III", status, len(headers), len(body)) + wasm_pairs(headers) + body


def build_pure_wasm_fetch_worker() -> bytes:
    frame = wasm_response(201, [(b"x-wasm", b"yes")], b"wasm-fetch-ok")
    return build_static_wasm_worker("dd_fetch", frame)


def build_wasm_sum_worker() -> bytes:
    """Sum a nonempty POST body backwards and return its little-endian i32 sum."""
    code = bytes.fromhex(
        "01 01 7f 03 40 "                 # local sum, loop
        "20 02 20 01 41 01 6b 22 01 "     # sum, --len
        "20 00 6a 2d 00 00 6a 21 02 "     # sum += load8_u(len + ptr)
        "20 01 0d 00 0b "                 # repeat while len
        "41 00 20 02 36 02 00 "           # store sum at 0
        "42 80 80 80 80 c0 00 0b"         # return 4 << 32
    )
    return build_wasm_function("dd_handle", code)


def build_wasm_function(export: str, code: bytes) -> bytes:
    return (
        b"\x00asm\x01\x00\x00\x00"
        + wasm_section(1, wasm_vec([b"\x60\x02\x7f\x7f\x01\x7e"]))
        + wasm_section(3, wasm_vec([b"\x00"]))
        + wasm_section(5, wasm_vec([b"\x00\x01"]))
        + wasm_section(7, wasm_vec([wasm_str("memory") + b"\x02\x00", wasm_str(export) + b"\x00\x00"]))
        + wasm_section(10, wasm_vec([leb_u32(len(code)) + code]))
    )


def build_wasm_request_echo() -> bytes:
    """Reserve 12 bytes before the dd_fetch input for a response returning the entire request frame."""
    alloc = bytes.fromhex("00 41 0c 0b")
    fetch = bytes.fromhex(
        "00 41 00 41 c8 01 36 02 00 "    # status 200, zero headers in fresh memory
        "41 08 20 01 36 02 00 "           # response body length = request frame length
        "20 01 41 0c 6a ad 42 20 86 0b"   # return (length + 12) << 32
    )
    return (
        b"\x00asm\x01\x00\x00\x00"
        + wasm_section(1, wasm_vec([b"\x60\x01\x7f\x01\x7f", b"\x60\x02\x7f\x7f\x01\x7e"]))
        + wasm_section(3, wasm_vec([b"\x00", b"\x01"]))
        + wasm_section(5, wasm_vec([b"\x00\x01"]))
        + wasm_section(7, wasm_vec([wasm_str("memory") + b"\x02\x00",
                                    wasm_str("dd_alloc") + b"\x00\x00", wasm_str("dd_fetch") + b"\x00\x01"]))
        + wasm_section(10, wasm_vec([leb_u32(len(code)) + code for code in (alloc, fetch)]))
    )


def check_wasm_request_headers(cli, directory, private, token, public):
    """Check request headers and the full binary exchange on direct and service calls."""
    def deploy(name, module):
        wasm = directory / (name + ".wasm")
        wasm.write_bytes(module)
        run_cli(cli, private, token, ["deploy", name, str(wasm), "--public"])

    deploy("echo-frame", build_wasm_request_echo())
    # No allocator. Return the incoming body at address zero with its original length.
    deploy("echo-body", build_wasm_function("dd_handle", bytes.fromhex("00 20 01 ad 42 20 86 0b")))
    cookies = [(b"set-cookie", b"a=1"), (b"set-cookie", b"b=2")]
    data = b"\0a\xff"
    reply = wasm_response(201, cookies, data) + b"unused"
    # Return the request body as the reply frame. Exercise malformed frames
    # without consuming one deployment history entry for each case.
    deploy("echo-reply", build_wasm_function("dd_fetch", bytes.fromhex(
        "01 01 7f "                        # local body length
        "20 00 28 02 0c 22 02 ad 42 20 86 "  # load32(ptr + 12) << 32
        "20 00 20 01 6a 20 02 6b ad 84 0b"   # | (ptr + size - body length)
    )))
    proxy = directory / "proxy.js"
    proxy.write_text("""
export default {async fetch(r, env) {
  if (r.url.endsWith("/body")) return env.BODY.fetch("http://internal/", {method:"POST", body:await r.arrayBuffer()});
  if (r.url.endsWith("/reply")) return env.REPLY.fetch("http://internal/", {method:"POST", body:await r.arrayBuffer()});
  return env.ECHO.fetch("http://internal/input", {
    method: "POST", headers: {"X-Source": "service", "Content-Type": "text/plain"}, body: "payload"
  });
}};
""")
    run_cli(cli, private, token, ["deploy", "echo-proxy", str(proxy), "--public", "--service-binding", "ECHO=echo-frame",
                                  "--service-binding", "BODY=echo-body", "--service-binding", "REPLY=echo-reply"])
    for worker, source in [("echo-frame", "direct"), ("echo-proxy", "service")]:
        st, _, frame = http_req(public, "POST", "/input", {
            "Host": worker + ".example.com", "X-Source": "direct", "Content-Type": "text/plain"
        }, b"payload")
        assert st == 200, (worker, st, frame)
        method, url, count, size = struct.unpack_from("<IIII", frame)
        assert frame[16:16 + method] == b"POST"
        offset = 16 + method + url
        headers = []
        for _ in range(count):
            k, v = struct.unpack_from("<II", frame, offset)
            offset += 8
            headers.append((frame[offset:offset + k].lower(), frame[offset + k:offset + k + v]))
            offset += k + v
        assert (b"x-source", source.encode()) in headers and (b"content-type", b"text/plain") in headers, headers
        assert size == 7 and frame[offset:] == b"payload", frame

    # Verify the full ordered input frame, including bytes outside ASCII. The
    # development transport headers have no special meaning on a public server.
    host = b"echo-frame.example.com"
    fields = [(b"host", host), (b"x-tag", b"caf\xe9"), (b"x-tag", b'caf\xc3\xa9"\\\tend'),
              (b"x-dd-dev-request-host", b"visible"), (b"x-dd-dev-request-url", b"visible"),
              (b"content-length", str(len(data)).encode())]
    # Exercise the next byte of the little-endian field count.
    fields.extend((b"x-index", str(i).encode()) for i in range(252))
    url = b"http://" + host + b"/input?q=1"
    expected = struct.pack("<IIII", 4, len(url), len(fields), len(data)) + b"POST" + url + wasm_pairs(fields) + data
    with closing(http.client.HTTPConnection("127.0.0.1", public, timeout=15)) as conn:
        conn.putrequest("POST", "/input?q=1", skip_host=True, skip_accept_encoding=True)
        for name, value in fields:
            conn.putheader(name, value)
        conn.endheaders(data)
        res = conn.getresponse()
        assert (res.status, res.read()) == (200, expected)
        for worker in ("echo-reply", "echo-proxy"):
            conn.request("POST", "/reply", reply, {"Host": worker + ".example.com"})
            res = conn.getresponse()
            assert (res.status, res.read()) == (201, data)
            assert res.headers.get_all("set-cookie") == ["a=1", "b=2"]

    page = bytes(range(256)) * 256
    for worker in ("echo-body", "echo-proxy"):
        for payload in (b"", page):
            st, response_headers, body = http_req(public, "POST", "/body", {"Host": worker + ".example.com"}, payload)
            assert (st, body) == (200, payload), (worker, st, body[:100])
            assert response_headers["content-type"] == "application/octet-stream", response_headers

    st, _, body = http_req(public, "POST", "/body", {"Host": "echo-body.example.com"}, page + b"\0")
    assert st == 500 and b"out of bounds" in body, (st, body[:100])

    bad_name = [(b"bad name", b"x")]
    for frame, error in [
        (b"\0" * 11, "truncated dd_fetch response"),
        (struct.pack("<III", 200, 1, 0), "truncated dd_fetch header"),
        (wasm_response(200, cookies, b"")[:-1], "truncated dd_fetch header value"),
        (wasm_response(200, [], b"x")[:-1], "truncated dd_fetch body"),
        (wasm_response(200, bad_name, b"x")[:-1], "truncated dd_fetch body"),
        (wasm_response(200, bad_name, b""), "invalid worker header"),
        (wasm_response(200, [(b"x", b"a\nb")], b""), "invalid worker header"),
    ]:
        st, _, body = http_req(public, "POST", "/", {"Host": "echo-reply.example.com"}, frame)
        assert st == 500 and json.loads(body)["error"] == error, (st, error, body)


def build_wasm_clock_worker() -> bytes:
    """Call the imported clock via a table, then increment a byte in guest memory."""
    addr = b"\x41\xc0\x00"  # i32.const 64
    code = (
        b"\x00" + addr + addr + b"\x2d\x00\x00"  # load8_u
        b"\x41\x00\x11\x00\x00"  # call_indirect type 0, table 0, slot 0
        b"\x42\x00\x55\x6a\x3a\x00\x00"  # add (now_ms() > 0) and store8
        b"\x42\xc0\x80\x80\x80\x10\x0b"  # return (1 << 32) | 64
    )
    return (
        b"\x00asm\x01\x00\x00\x00"
        + wasm_section(1, wasm_vec([b"\x60\x00\x01\x7e", b"\x60\x02\x7f\x7f\x01\x7e"]))
        + wasm_section(2, wasm_vec([wasm_str("dd") + wasm_str("now_ms") + b"\x00\x00"]))
        + wasm_section(3, wasm_vec([b"\x01"]))
        + wasm_section(4, wasm_vec([b"\x70\x00\x01"]))  # funcref table
        + wasm_section(5, wasm_vec([b"\x00\x01"]))
        + wasm_section(7, wasm_vec([wasm_str("memory") + b"\x02\x00", wasm_str("dd_handle") + b"\x00\x01"]))
        + wasm_section(9, wasm_vec([b"\x00\x41\x00\x0b\x01\x00"]))  # slot 0 = imported clock
        + wasm_section(10, wasm_vec([leb_u32(len(code)) + code]))
    )


def build_add_wasm_module() -> bytes:
    """Tiny Wasm module exporting add(i32, i32) -> i32 for CompiledWasm ES import test."""
    t0 = b"\x60\x02\x7f\x7f\x01\x7f"
    type_sec = wasm_section(1, wasm_vec([t0]))
    func_sec = wasm_section(3, wasm_vec([b"\x00"]))
    exp_sec = wasm_section(7, wasm_vec([wasm_str("add") + b"\x00\x00"]))
    # local.get 0, local.get 1, i32.add, end
    body = b"\x00\x20\x00\x20\x01\x6a\x0b"
    code_sec = wasm_section(10, wasm_vec([leb_u32(len(body)) + body]))
    return b"\x00asm\x01\x00\x00\x00" + type_sec + func_sec + exp_sec + code_sec


def ws_encode_client_frame(opcode: int, payload: bytes, *, fin=True) -> bytes:
    mask = b"\x12\x34\x56\x78"
    out = bytearray()
    out.append((0x80 if fin else 0) | (opcode & 0x0F))
    n = len(payload)
    if n < 126:
        out.append(0x80 | n)
    elif n < 65536:
        out.append(0x80 | 126)
        out.extend(struct.pack("!H", n))
    else:
        out.append(0x80 | 127)
        out.extend(struct.pack("!Q", n))
    out.extend(mask)
    for i, b in enumerate(payload):
        out.append(b ^ mask[i & 3])
    return bytes(out)


def ws_recv_frame(sock: socket.socket) -> tuple[int, bytes]:
    def recv_exact(n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("unexpected EOF on websocket")
            buf.extend(chunk)
        return bytes(buf)

    hdr = recv_exact(2)
    opcode = hdr[0] & 0x0F
    length = hdr[1] & 0x7F
    if length == 126:
        length = struct.unpack("!H", recv_exact(2))[0]
    elif length == 127:
        length = struct.unpack("!Q", recv_exact(8))[0]
    payload = recv_exact(length)
    return opcode, payload


def check_asset_allowance(cli, private, admin, public):
    minted = run_cli(cli, private, admin, [
        "mint-token", "--id", "small", "--worker", "small", "--public",
        "--max-asset-bytes", "3", "--max-uses", "1",
    ])
    record = json.loads(minted.stdout)
    assert record["capabilities"]["max_asset_bytes"] == 3
    headers = {"Authorization": "Bearer " + record["token"], "Content-Type": "application/json"}

    def deploy(asset, module):
        payload = {
            "name": "small", "config": {"public": True},
            "source": 'export default {fetch(){return new Response("ok")}}',
            "assets": [{"path": "/a", "content_base64": base64.b64encode(asset).decode()}],
            "server_modules": [{"path": "b.txt", "type": "Text",
                                "content_base64": base64.b64encode(module).decode()}],
        }
        return http_req(public, "POST", "/v1/deploy", headers, json.dumps(payload).encode())

    for a, b in [(b"abcd", b""), (b"", b"abcd"), (b"ab", b"cd")]:
        st, _, body = deploy(a, b)
        assert st == 403 and b"max_asset_bytes" in body, (st, body)
    # Padding is not charged and refusals did not consume the single use.
    assert deploy(b"ab", b"c")[0] == 200
    assert deploy(b"ab", b"c")[0] == 401


def check_writable_order(cli, directory, private, admin, public):
    worker = directory / "writable.js"
    worker.write_text("""
function source(value) {
  return new ReadableStream({start(c) { c.enqueue(value); c.close(); }});
}
export default { async fetch(r) {
  if (r.url.endsWith("/pipe")) {
    const calls = [];
    const sink = new WritableStream({
      write(v) { calls.push(v); },
      close() { calls.push("close"); },
      abort() { calls.push("unexpected abort"); },
    });
    const error = new Error("failed");
    const broken = new ReadableStream({start(c) { c.error(error); }});
    try { await broken.pipeTo(sink, {preventAbort:true}); } catch (e) { calls.push(e === error); }
    await source("a").pipeTo(sink, {preventClose:true});
    await source("b").pipeTo(sink);
    for (const preventCancel of [true, false]) {
      const input = new ReadableStream({
        start(c) { c.enqueue(1); },
        cancel(reason) { calls.push(reason === error ? "cancel" : "wrong"); },
      });
      const bad = new WritableStream({write() { throw error; }});
      try { await input.pipeTo(bad, {preventCancel}); } catch (e) { calls.push(e === error); }
    }
    const controller = new AbortController();
    const waiting = new ReadableStream();
    const target = new WritableStream({abort(reason) { calls.push(reason === error ? "abort" : "wrong"); }});
    const pending = waiting.pipeTo(target, {signal: controller.signal, preventCancel:true});
    controller.abort(error);
    try { await pending; } catch (e) { calls.push(e === error); }
    calls.push(waiting.locked, target.locked);
    return Response.json(calls);
  }
  if (r.url.endsWith("/pressure")) {
    const turn = () => new Promise(resolve => setTimeout(resolve, 1));
    const steps = [];
    const t = new TransformStream({
      transform(n, c) {
        steps.push(n);
        if (n !== 0) c.enqueue(n);
      },
    });
    const w = t.writable.getWriter();
    const writes = [w.write(0), w.write(1), w.write(2)];
    await turn();
    const before = steps.slice();
    const reader = t.readable.getReader();
    const first = await reader.read();
    await turn();
    const after = steps.slice();
    const reason = new Error("cancelled");
    await reader.cancel(reason);
    const rejected = [];
    for (const p of [...writes, w.closed]) {
      try { await p; } catch (e) { rejected.push(e === reason); }
    }
    const blocked = new TransformStream();
    const writer = blocked.writable.getWriter();
    const pending = writer.write(1);
    await turn();
    await writer.abort(reason);
    for (const p of [pending, writer.closed, blocked.readable.getReader().read()]) {
      try { await p; } catch (e) { rejected.push(e === reason); }
    }
    const ac = new AbortController();
    const target = new TransformStream();
    const pipe = source(1).pipeTo(target.writable, {signal: ac.signal});
    await turn();
    ac.abort(reason);
    try { await pipe; } catch (e) { rejected.push(e === reason); }
    let upstream;
    const input = new ReadableStream({start(c) { upstream = c; c.enqueue(1); }});
    const downstream = new TransformStream();
    const failing = input.pipeTo(downstream.writable);
    await turn();
    upstream.error(reason);
    try { await failing; } catch (e) { rejected.push(e === reason); }
    return Response.json([before, first.value, after, steps, rejected,
      target.writable.locked, input.locked, downstream.writable.locked]);
  }
  if (r.url.endsWith("/terminate")) {
    const calls = [];
    const t = new TransformStream({
      async transform(v, c) {
        calls.push(v);
        c.enqueue(v);
        c.enqueue("tail");
        c.terminate();
        c.terminate();
        await Promise.resolve();
        calls.push("finished");
      },
      flush() { calls.push("unexpected flush"); },
    });
    const reader = t.readable.getReader();
    const writer = t.writable.getWriter();
    const first = writer.write("first");
    const queued = writer.write("queued");
    const closed = writer.closed.catch(e => { calls.push("closed"); return e; });
    const chunks = [(await reader.read()).value, (await reader.read()).value, (await reader.read()).done];
    await reader.closed;
    await first;
    const reason = await closed;
    const errors = [reason instanceof TypeError];
    for (const p of [queued, writer.write("late"), writer.ready, writer.close()]) {
      try { await p; } catch (e) { errors.push(e === reason); }
    }

    // Termination must also wake a write that has no downstream reader.
    let controller;
    const blocked = new TransformStream({start(c) { controller = c; }});
    const w = blocked.writable.getWriter();
    const pending = w.write("blocked");
    await new Promise(resolve => setTimeout(resolve, 1));
    controller.terminate();
    const stopped = await w.closed.catch(e => e);
    try { await pending; } catch (e) { errors.push(e === stopped && e instanceof TypeError); }
    const done = (await blocked.readable.getReader().read()).done;

    // A close already running flush finishes normally.
    const flushing = new TransformStream({flush(c) { c.enqueue("last"); c.terminate(); }});
    const finalWriter = flushing.writable.getWriter();
    const finalReader = flushing.readable.getReader();
    await finalWriter.close();
    await finalWriter.closed;
    return Response.json([calls, chunks, errors, done,
      (await finalReader.read()).value, (await finalReader.read()).done]);
  }
  if (r.url.endsWith("/transform")) {
    const t = new TransformStream({
      async start(c) {
        c.enqueue("prefix");
        await new Promise(resolve => setTimeout(resolve, 5));
        this.ready = true;
      },
      transform(v, c) { c.enqueue(this.ready ? v : "early"); },
      flush(c) { c.enqueue("suffix"); },
    });
    const reader = source("a").pipeThrough(t, {preventClose:true}).getReader();
    const events = [(await reader.read()).value, (await reader.read()).value];
    for (let i = 0; i < 50 && t.writable.locked; ++i) await Promise.resolve();
    const piping = source("b").pipeTo(t.writable);
    events.push((await reader.read()).value, (await reader.read()).value, (await reader.read()).done);
    await piping;
    const error = new Error("startup");
    const bad = new TransformStream({
      async start() { await Promise.resolve(); throw error; },
      transform() { events.push("unexpected transform"); },
      flush() { events.push("unexpected flush"); },
    });
    const w = bad.writable.getWriter();
    const read = bad.readable.getReader();
    for (const p of [w.write(1), w.close(), w.closed, read.read(), read.closed]) {
      try { await p; } catch (e) { events.push(e === error); }
    }
    return Response.json(events);
  }
  const startup = [];
  const sink = {
    async start(controller) {
      startup.push("start");
      await new Promise(resolve => setTimeout(resolve, 5));
      this.controller = controller;
      startup.push("ready");
    },
    write(v, controller) { startup.push(this.controller === controller ? v : "wrong controller"); },
    close() { startup.push("close"); },
  };
  const out = new WritableStream(sink).getWriter();
  startup.push("queued");
  await Promise.all([out.write("write"), out.close(), out.closed]);
  const failure = new Error("init failed");
  const failed = new WritableStream({
    async start() { await Promise.resolve(); throw failure; },
    write() { startup.push("unexpected write"); },
    close() { startup.push("unexpected close"); },
  }).getWriter();
  for (const op of [failed.write("x"), failed.close(), failed.closed]) {
    try { await op; } catch (e) { startup.push(e === failure); }
  }
  try { new WritableStream({start() { throw failure; }}); }
  catch (e) { startup.push(e === failure); }
  const events = [];
  const stream = new TransformStream({
    async transform(v, controller) {
      events.push("start" + v);
      await new Promise(resolve => setTimeout(resolve, 5));
      controller.enqueue(v);
      events.push("end" + v);
    },
    flush(controller) { events.push("flush"); controller.enqueue("end"); }
  });
  const reader = stream.readable.getReader();
  const writer = stream.writable.getWriter();
  const a = writer.write("a");
  const b = writer.write("b");
  const closing = writer.close();
  const chunks = [];
  for (;;) {
    const row = await reader.read();
    if (row.done) break;
    chunks.push(row.value);
  }
  await Promise.all([a, b, closing, writer.closed]);
  const bad = new WritableStream({
    write(v) { events.push(v); throw new Error("failed"); },
    close() { events.push("unexpected close"); }
  }).getWriter();
  const errors = [];
  const pending = [bad.write("first"), bad.write("second"), bad.close(), bad.closed];
  for (const p of pending) {
    try { await p; } catch (e) { errors.push(e.message); }
  }
  return Response.json([events, chunks, errors, startup]);
}};
""")
    run_cli(cli, private, admin, ["deploy", "writable", str(worker), "--public"])
    st, _, body = http_req(public, "GET", "/pipe", {"Host": "writable.example.com"})
    assert st == 200 and json.loads(body) == [
        True, "a", "b", "close", True, "cancel", True, "abort", True, False, False,
    ], (st, body)
    st, _, body = http_req(public, "GET", "/pressure", {"Host": "writable.example.com"})
    assert st == 200 and json.loads(body) == [
        [], 1, [0, 1], [0, 1], [True] * 7, False, False, False,
    ], (st, body)
    st, _, body = http_req(public, "GET", "/terminate", {"Host": "writable.example.com"})
    assert st == 200 and json.loads(body) == [
        ["first", "finished", "closed"], ["first", "tail", True], [True] * 6, True, "last", True,
    ], (st, body)
    st, _, body = http_req(public, "GET", "/transform", {"Host": "writable.example.com"})
    assert st == 200 and json.loads(body) == [
        "prefix", "a", "b", "suffix", True, True, True, True, True, True,
    ], (st, body)
    st, _, body = http_req(public, "GET", "/", {"Host": "writable.example.com"})
    assert st == 200 and json.loads(body) == [
        ["starta", "enda", "startb", "endb", "flush", "first"],
        ["a", "b", "end"], ["failed"] * 4,
        ["start", "queued", "ready", "write", "close", True, True, True, True],
    ], (st, body)


def check_memory_effects(cli, directory, private, admin, public, data_dir):
    worker = directory / "effects.js"
    worker.write_text("""
export default {async fetch(r, env) {
  const room = env.M.get("box");
  if (r.url.endsWith("/read")) return Response.json(await room.read(tx => tx.get("count")));
  if (r.url.endsWith("/observe")) {
    let n = 0;
    for (let i = 0; i < 100; ++i) n += await room.atomic(tx => tx.get("count"));
    return new Response(String(n));
  }
  if (r.url.endsWith("/delete")) {
    await room.atomic(tx => tx.delete("missing"));
    return new Response("ok");
  }
  if (r.url.endsWith("/only")) {
    await room.atomic(tx => tx.emit("only", 7));
    return new Response("ok");
  }
  const fail = r.url.endsWith("/fail");
  const result = await room.atomic(tx => {
    const n = (tx.get("count") ?? 0) + 1;
    tx.put("count", n);
    tx.emit("changed", n);
    tx.emit(fail ? "reject" : "audit", {n});
    return n;
  }, {idempotencyKey: fail ? "failure" : "once"});
  return Response.json(result);
}};
""")
    for name, flags in [("effectjs", []), ("effectsw", ["--scriptw"])]:
        run_cli(cli, private, admin, ["deploy", name, str(worker), "--public", "--memory-binding", "M", *flags])

        def get(path):
            return http_req(public, "GET", path, {"Host": name + ".example.com"})[::2]

        assert get("/") == get("/") == (200, b"1")
        assert get("/only") == (200, b"ok")
        for shard in (data_dir / "state").glob("shard-*.db"):
            with closing(sqlite3.connect(shard)) as db:
                rows = db.execute("SELECT kind,ordinal,revision,payload_blob,status FROM memory_outbox "
                                  "WHERE worker=? ORDER BY revision,ordinal", (name,)).fetchall()
                if not rows:
                    continue
                assert [(r[0], r[1], r[4]) for r in rows] == [
                    ("changed", 0, "pending"), ("audit", 1, "pending"), ("only", 0, "pending")]
                assert rows[0][2] == rows[1][2] < rows[2][2]
                assert json.loads(rows[0][3])["r"] == 1 and json.loads(rows[2][3])["r"] == 7
                assert json.loads(rows[1][3])["o"][0]["e"] == [["n", 1]]
                def revision():
                    return db.execute("SELECT max_version FROM memory_meta WHERE worker=? AND entity_key='box'",
                                      (name,)).fetchone()[0]

                before = revision()
                changes = db.execute("PRAGMA data_version").fetchone()
                assert get("/observe") == (200, b"100")
                assert revision() == before and db.execute("PRAGMA data_version").fetchone() == changes
                assert get("/delete") == (200, b"ok") and revision() > before
                # Force failure after the first insert. State, command replay
                # and both effects must roll back together.
                db.execute("CREATE TRIGGER reject_test_effect BEFORE INSERT ON memory_outbox "
                           "WHEN NEW.kind='reject' BEGIN SELECT RAISE(ABORT,'test rollback'); END")
                try:
                    assert get("/fail")[0] == 500
                    assert get("/read") == (200, b"1")
                    for table, count in [("memory_outbox", 3), ("memory_commands", 1)]:
                        assert db.execute(f"SELECT count(*) FROM {table} WHERE worker=?", (name,)).fetchone() == (count,)
                finally:
                    db.execute("DROP TRIGGER reject_test_effect")
                break
        else:
            raise AssertionError(f"no outbox entries for {name}")


def check_temporary_deployments(cli, directory, private, token, public, start_server, wait_ready):
    data = directory / "temporary"
    worker = directory / "temporary.js"
    worker.write_text('export default {fetch() {return new Response("live")}}')

    def deploy(name, *flags):
        result = run_cli(cli, private, token, ["deploy", name, str(worker), "--public", *flags])
        return json.loads(result.stdout)["deployment_id"]

    def status(name):
        return http_req(public, "GET", "/", {"Host": name + ".example.com"})[0]

    proc = start_server(data)
    try:
        wait_ready(proc)
        for name in ("stale", "live", "renew", "permanent"):
            deploy(name, "--temporary")
    finally:
        proc.terminate()
        proc.wait(timeout=5)

    # Move the deadlines in the stopped fixture instead of waiting an hour.
    with closing(sqlite3.connect(data / "control.db")) as db, db:
        deadline = int(time.time() * 1000) + 3000
        db.execute("UPDATE deployments SET expires_at_ms = CASE WHEN worker_name='stale' THEN 1 ELSE ? END",
                   (deadline,))
        expired_id = db.execute("SELECT deployment_id FROM deployments WHERE worker_name='live'").fetchone()[0]

    proc = start_server(data)
    try:
        wait_ready(proc)
        assert status("stale") == 404 and status("live") == 200
        renewed = deploy("renew", "--temporary")
        permanent = deploy("permanent")
        rejected = run_cli(cli, private, token, ["deploy", "permanent", str(worker), "--temporary"],
                           expect_ok=False)
        assert rejected.returncode and json.loads(rejected.stdout)["code"] == "conflict", rejected
        # The idle event loop must clear the pointer without a request to the expired worker.
        with closing(sqlite3.connect(data / "control.db")) as db:
            while True:
                active = dict(db.execute("SELECT worker_name, deployment_id FROM active_deployments"))
                if "live" not in active:
                    break
                assert time.time() < deadline / 1000 + 3, active
                time.sleep(0.05)
            assert active == {"renew": renewed, "permanent": permanent}, active
        assert status("live") == 404
        assert status("renew") == 200 and status("permanent") == 200
        rollback = run_cli(cli, private, token, ["rollback", "live", expired_id], expect_ok=False)
        assert rollback.returncode and json.loads(rollback.stdout)["code"] == "conflict", rollback
        assert status("live") == 404
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def check_http_bodies(cli, directory, private, token, public):
    worker = directory / "bodies.js"
    worker.write_text("""
export default {async fetch(r) {
  const path = new URL(r.url).pathname;
  if (path === "/stream") return new Response(new ReadableStream({}), {headers: {"content-type": "text/plain"}});
  if (path === "/explicit") return new Response(null, {headers: {"content-length": "123"}});
  if (path === "/small") return new Response("héllo");
  if (path === "/empty") return new Response("");
  if (path === "/large") return new Response("response text ".repeat(2048));
  if (path === "/upload") {
    const parts = new FormData();
    parts.append('first"\\nline', "text");
    parts.append('file"\\r\\npart', new Blob([new Uint8Array([0, 255, 1])]), 'a"b\\rc\\nd%20.txt');
    const req = new Request(r.url, {method: "POST", body: parts});
    const parsed = await req.clone().formData();
    const file = parsed.get('file"\\r\\npart');
    return Response.json([await req.text(), parsed.get('first"\\r\\nline'), file.name, Array.from(await file.bytes())]);
  }
  if (path === "/response") {
    const params = new URLSearchParams("intent=checkout&email=a%2Bb%40example.com");
    const fields = await new Response(params).formData();
    const parts = new FormData();
    parts.append("x", "first");
    parts.append("x", "second");
    parts.append("file", new File([new Uint8Array([0,255,1])], "a;b.bin"));
    const data = await new Response(parts).formData();
    return Response.json([fields.get("email"), data.getAll("x"), data.get("file").name,
                          Array.from(await data.get("file").bytes())]);
  }
  let form;
  try { form = await r.formData(); }
  catch (e) { return Response.json([e.name, r.bodyUsed], {status: 400}); }
  let second;
  try { await r.text(); } catch (e) { second = e.name; }
  const file = form.get("file");
  return Response.json([form.get("intent"), form.getAll("slug"), r.bodyUsed, second,
    file ? [file instanceof File, file.name, file.type, Array.from(await file.bytes())] : null]);
}};
""")
    run_cli(cli, private, token, ["deploy", "bodies", str(worker), "--public"])
    host = {"Host": "bodies.example.com"}
    for path, codec in [("/small", "identity"), ("/large", "gzip")]:
        headers = {**host, "Accept-Encoding": codec}
        st, get_headers, data = http_req(public, "GET", path, headers)
        assert st == 200 and data
        st, head, body = http_req(public, "HEAD", path, headers)
        assert st == 200 and not body and int(head["content-length"]) == len(data), head
        assert head.get("content-encoding") == get_headers.get("content-encoding")
    st, headers, body = http_req(public, "HEAD", "/empty", host)
    assert st == 200 and not body and headers["content-length"] == "0", headers
    st, headers, body = http_req(public, "HEAD", "/explicit", host)
    assert st == 200 and not body and headers["content-length"] == "123", headers
    for codec in ("identity", "gzip, identity;q=0"):
        st, headers, body = http_req(public, "HEAD", "/stream", {**host, "Accept-Encoding": codec})
        assert st == 200 and not body and "content-length" not in headers, headers

    def post(media, data):
        st, _, body = http_req(public, "POST", "/", {**host, "Content-Type": media}, data)
        return st, json.loads(body)

    result = post("application/x-www-form-urlencoded; charset=UTF-8",
                  b"intent=add+to+cart&slug=tea%2Bmilk&slug=%E2%82%AC")
    assert result == (200, ["add to cart", ["tea+milk", "€"], True, "TypeError", None]), result
    media = 'multipart/form-data; boundary="part"'
    payload = b"\xff\x00\r\n--part-extra\r\n\x80"
    data = (b'--part\r\nContent-Disposition: form-data; name="intent"\r\n\r\ncheckout\r\n'
            b'--part\r\ncontent-disposition: form-data; name="slug"\r\n\r\ncaf\xc3\xa9\r\n'
            b'--part\r\nContent-Disposition: form-data; name="file"; filename="a;b.bin"\r\n'
            b'Content-Type: application/octet-stream\r\n\r\n' + payload + b'\r\n--part--\r\n')
    result = post(media, data)
    assert result == (200, ["checkout", ["café"], True, "TypeError",
                            [True, "a;b.bin", "application/octet-stream", list(payload)]]), result
    for invalid, data in [(media, data[:-10]), ("multipart/form-data", data), ("text/plain", b"x=1")]:
        assert post(invalid, data) == (400, ["TypeError", True])
    st, _, body = http_req(public, "GET", "/response", host)
    assert st == 200 and json.loads(body) == ["a+b@example.com", ["first", "second"], "a;b.bin", [0, 255, 1]], body
    st, _, body = http_req(public, "GET", "/upload", host)
    assert st == 200, body
    wire, text, filename, data = json.loads(body)
    assert 'Content-Disposition: form-data; name="first%22%0D%0Aline"\r\n\r\ntext\r\n' in wire, wire
    assert 'name="file%22%0D%0Apart"; filename="a%22b%0Dc%0Ad%20.txt"\r\n' in wire, wire
    assert (text, filename, data) == ("text", 'a"b\rc\nd%20.txt', [0, 255, 1])


def check_web_apis(cli, directory, private, token, public):
    urls = directory / "url-params.js"
    urls.write_text("""
export default { async fetch(r) {
  if (r.url.endsWith("/url-encoding")) {
    const u = new URL("https://a b:p@ss@example.test/files/report 2026.pdf?q=café &x=%20#hi there");
    const first = u.href;
    u.pathname = "a ?#%20😀";
    u.search = "?q=two words#'";
    u.hash = "#a b#c";
    u.username = "user/name";
    u.password = "a:b";
    return Response.json([first, u.href, u.searchParams.get("q")]);
  }
  if (r.url.endsWith("/pull")) {
    let calls = 0;
    const delayed = new ReadableStream({pull(c) {
      calls++;
      // Bound the old microtask loop so it fails without exhausting the worker.
      if (calls === 1) setTimeout(() => {
        if (calls < 10) { c.enqueue("timer"); c.close(); }
      }, 5);
      if (calls === 10) { c.enqueue("spin"); c.close(); }
    }});
    const result = await delayed.getReader().read();
    let next = 0;
    const reader = new ReadableStream({async pull(c) {
      await Promise.resolve();
      c.enqueue(++next);
      if (next === 2) c.close();
    }}).getReader();
    const pair = await Promise.all([reader.read(), reader.read()]);
    return Response.json([calls, result.value, pair[0].value, pair[1].value]);
  }
  if (r.url.endsWith("/release")) {
    let source, cancelled = false;
    const stream = new ReadableStream({
      start(c) { source = c; },
      cancel() { cancelled = true; },
    });
    const old = stream.getReader();
    const pending = [old.read(), old.read(), old.closed];
    old.releaseLock();
    const next = stream.getReader();
    const first = next.read();
    old.releaseLock();
    pending.push(old.read(), old.cancel());
    source.enqueue("first");
    source.enqueue("second");
    source.close();
    // Closing the source does not finish a reader with queued data.
    pending.push(next.closed);
    next.releaseLock();
    const last = stream.getReader();
    const errors = [];
    for (const p of pending) {
      try { await p; } catch (e) { errors.push(e.name); }
    }
    const second = await last.read();
    await last.closed;
    return Response.json([errors, cancelled, (await first).value, second.value, (await last.read()).done]);
  }
  if (r.url.endsWith("/stream-read")) {
    const message = new Response(new ReadableStream({start(c) {
      c.enqueue("first"); c.enqueue("second"); c.close();
    }}));
    const reader = message.body.getReader();
    const before = message.bodyUsed;
    const pending = reader.read();
    const after = message.bodyUsed;
    await pending;
    reader.releaseLock();
    try { return new Response(await message.text()); }
    catch (e) { return Response.json([before, after, e.name]); }
  }
  if (r.url.endsWith("/stream-error")) {
    const failure = new Error("producer failed");
    const reader = new ReadableStream({start(c) {
      c.enqueue("discard");
      c.error(failure);
    }}).getReader();
    reader.closed.catch(() => {});
    try { return new Response((await reader.read()).value); }
    catch (e) { return new Response(e === failure ? "rejected" : "wrong error"); }
  }
  const url = new URL("https://old.test/?stale=1");
  const params = url.searchParams;
  url.href = "https://example.test/next?a=1#hash";
  url.searchParams.set("a", "2");
  const first = [url.search, url.href, params.get("a")];
  url.search = "?b=3";
  params.append("c", "4");
  return Response.json([first, params === url.searchParams, url.href]);
}};
""")
    for name, flags in [("url-js", []), ("url-sw", ["--scriptw"])]:
        run_cli(cli, private, token, ["deploy", name, str(urls), "--public", *flags])
        st, _, body = http_req(public, "GET", "/", {"Host": name + ".example.com"})
        assert st == 200 and json.loads(body) == [
            ["?a=2", "https://example.test/next?a=2#hash", "2"], True, "https://example.test/next?b=3&c=4#hash"
        ], (name, st, body)
        st, _, body = http_req(public, "GET", "/url-encoding", {"Host": name + ".example.com"})
        assert st == 200 and json.loads(body) == [
            "https://a%20b:p%40ss@example.test/files/report%202026.pdf?q=caf%C3%A9%20&x=%20#hi%20there",
            "https://user%2Fname:a%3Ab@example.test/a%20%3F%23%20%F0%9F%98%80?q=two%20words%23%27#a%20b#c",
            "two words#'",
        ], (name, st, body)
        st, _, body = http_req(public, "GET", "/pull", {"Host": name + ".example.com"})
        assert st == 200 and json.loads(body) == [1, "timer", 1, 2], (name, st, body)
        st, _, body = http_req(public, "GET", "/stream-error", {"Host": name + ".example.com"})
        assert (st, body) == (200, b"rejected"), (name, st, body)
        st, _, body = http_req(public, "GET", "/release", {"Host": name + ".example.com"})
        assert st == 200 and json.loads(body) == [
            ["TypeError"] * 6, False, "first", "second", True,
        ], (name, st, body)
        st, _, body = http_req(public, "GET", "/stream-read", {"Host": name + ".example.com"})
        assert st == 200 and json.loads(body) == [False, True, "TypeError"], (name, st, body)

    worker = directory / "web-values.js"
    shim = ROOT / "packages/dd-vite/src/shims/node_async_hooks.js"
    worker.write_text(shim.read_text() + """
const storage = new AsyncLocalStorage();
const weak = new WeakMap();
function resolveWeak(resolve, key) { resolve(weak.get(weak.get(key))); }
function discardBuffer() {
  const key = {};
  weak.set(key, {key, bytes: new Uint8Array(2200000)});
}
export default { async fetch(r) {
  if (r.url.endsWith("/iterate")) {
    async function consume(stream, mode) {
      for await (const chunk of stream) {
        if (mode === "return") return chunk;
        if (mode === "throw") throw new Error("body");
        if (mode !== "end") break;
      }
    }
    const rows = [];
    for (const mode of ["break", "return", "throw", "reject", "end"]) {
      const events = [];
      const stream = new ReadableStream({
        start(c) { c.enqueue(1); if (mode === "end") c.close(); },
        async cancel() {
          await new Promise(resolve => setTimeout(resolve, 1));
          events.push("cancelled");
          if (mode === "reject") throw new Error("cleanup");
        },
      });
      try { await consume(stream, mode); } catch (e) { events.push(e.message); }
      rows.push([events.slice(), stream.locked]);
    }
    return Response.json(rows);
  }
  if (r.url.endsWith("/weak")) {
    // The timer is the only owner of the first key across a GC boundary.
    // Unreachable cycles must disappear to stay inside the worker budget.
    discardBuffer();
    return new Response(await new Promise(resolve => {
      const first = {}, second = {};
      weak.set(second, "alive");
      weak.set(first, second);
      setTimeout(resolveWeak, 1, resolve, first);
    }));
  }
  if (r.url.endsWith("/async-context")) {
    // Both branches await the same promise. Its resolver runs in a third context.
    let release;
    const gate = new Promise(resolve => { release = resolve; });
    const read = () => storage.getStore()?.name;
    const branch = name => storage.run({name}, async () => {
      const then = gate.then(read);
      await gate;
      const timer = await new Promise(resolve => setTimeout(() => resolve(read()), 1));
      const micro = await new Promise(resolve => queueMicrotask(() => resolve(read())));
      try { storage.run({name: "nested"}, () => { throw new Error("stop"); }); } catch {}
      return [await then, timer, micro, read()];
    });
    const left = branch("left"), right = branch("right");
    storage.run({name: "resolver"}, release);
    discardBuffer();
    return Response.json([read(), await left, await right, read()]);
  }
  if (r.url.endsWith("/null-body")) {
    const rows = [];
    for (const method of ["GET", "HEAD"]) {
      // React Router forwards request.body when constructing the RSC request.
      rows.push(new Request(r.url, {method, body: r.body}).body);
      try { new Request(r.url, {method, body: ""}); } catch (e) { rows.push(e.name); }
      const post = new Request(r.url, {method: "POST", body: "payload"});
      try { new Request(post, {method, body: null}); } catch (e) { rows.push(e.name); }
    }
    return Response.json(rows);
  }
  if (r.url.endsWith("/timers")) {
    const calls = [];
    const record = (a, b) => calls.push(a + b);
    clearTimeout(setTimeout(record, 0, "cancel", "timeout"));
    clearInterval(setInterval(record, 1, "cancel", "interval"));
    await new Promise(resolve => setTimeout((a, b) => { record(a, b); resolve(); }, 0, "one", "shot"));
    await new Promise(resolve => {
      const id = setInterval((a, b) => {
        record(a, b);
        if (calls.length >= 3) { clearInterval(id); resolve(); }
      }, 1, "re", "peat");
    });
    return Response.json(calls);
  }
  if (r.url.endsWith("/decoders")) {
    const bytes = a => new Uint8Array(a);
    const le = new TextDecoder(" UTF-16 ");
    const be = new TextDecoder("utf-16be", {ignoreBOM: true});
    const win = new TextDecoder("latin1");
    const parts = [le.encoding, be.encoding, win.encoding,
      le.decode(bytes([65, 0, 66, 0])), win.decode(bytes([128, 233])),
      be.decode(bytes([254, 255, 0, 65])),
      le.decode(bytes([255]), {stream:true}),
      le.decode(bytes([254, 61, 216, 0]), {stream:true}),
      le.decode(bytes([222])), le.decode(bytes([0, 216, 65, 0])),
      le.decode(bytes([65]))];
    try { new TextDecoder("utf-16be", {fatal:true}).decode(bytes([220, 0])); }
    catch (e) { parts.push(e.name); }
    try { new TextDecoder("not-an-encoding"); } catch (e) { parts.push(e.name); }
    return Response.json(parts);
  }
  if (r.url.endsWith("/body-used")) {
    const request = new Request(r.url, {method: "POST", body: "hello"});
    const response = new Response("world");
    const reader = request.body.getReader();
    await reader.read();
    reader.releaseLock();
    for await (const chunk of response.body) {}
    const result = [];
    for (const msg of [request, response]) {
      result.push(msg.bodyUsed);
      try { msg.clone(); } catch (e) { result.push(e.name); }
      try { await msg.text(); } catch (e) { result.push(e.name); }
    }
    return Response.json(result);
  }
  const base = new URL("https://example.test/account/callback?code=123#old");
  const urls = [new URL("", base).href, new URL("  ", base.href).href, new URL("next", base).href];
  const cached = [];
  for (const status of [200, 204, 205, 304]) {
    const key = r.url + status;
    await caches.default.put(key, new Response(status === 200 ? "" : null, {status}));
    const hit = await caches.default.match(key);
    cached.push([hit.status, hit.body === null]);
  }
  const chunks = [];
  for (const fatal of [false, true]) {
    const d = new TextDecoder("utf-8", {fatal});
    const more = a => d.decode(new Uint8Array(a), {stream: true});
    const prefix = new Uint8Array([0xef, 0xbb]);
    chunks.push(d.decode(prefix, {stream: true}));
    prefix.fill(0);
    chunks.push(more([0xbf, 65, 0xe2]), more([]), more([0x82, 0xac, 0xf0, 0x9f]));
    chunks.push(more([0x98, 0x80]), more([0xef, 0xbb, 0xbf]), d.decode());
    chunks.push(more([0xe2, 0x82]));
    try { chunks.push(d.decode()); } catch (e) { chunks.push(e.name); }
    chunks.push(d.decode(new Uint8Array([0xef, 0xbb, 0xbf, 66])));
    chunks.push(more([0xe2, 0x82]));
    try { chunks.push(more([67])); } catch (e) { chunks.push(e.name); }
  }
  return Response.json([urls, cached, chunks]);
}};
""")
    run_cli(cli, private, token, ["deploy", "web-values", str(worker), "--public", "--cache"])
    st, _, body = http_req(public, "GET", "/iterate", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == [
        [["cancelled"], False], [["cancelled"], False], [["cancelled", "body"], False],
        [["cancelled", "cleanup"], False], [[], False],
    ], (st, body)
    for _ in range(8):
        st, _, body = http_req(public, "GET", "/weak", {"Host": "web-values.example.com"})
        assert (st, body) == (200, b"alive"), (st, body)
    st, _, body = http_req(public, "GET", "/async-context", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == [None, ["left"] * 4, ["right"] * 4, None], (st, body)
    st, _, body = http_req(public, "GET", "/null-body", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == [None, "TypeError", "TypeError"] * 2, (st, body)
    st, _, body = http_req(public, "GET", "/timers", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == ["oneshot", "repeat", "repeat"], (st, body)
    st, _, body = http_req(public, "GET", "/decoders", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == [
        "utf-16le", "utf-16be", "windows-1252", "AB", "€é", "\ufeffA",
        "", "", "😀", "�A", "�", "TypeError", "RangeError",
    ], (st, body)
    st, _, body = http_req(public, "GET", "/body-used", {"Host": "web-values.example.com"})
    assert st == 200 and json.loads(body) == [True, "TypeError", "TypeError"] * 2, (st, body)
    st, _, body = http_req(public, "GET", "/", {"Host": "web-values.example.com"})
    assert st == 200, (st, body)
    urls, cached, chunks = json.loads(body)
    base = "https://example.test/account/callback?code=123"
    assert urls == [base, base, "https://example.test/account/next"], urls
    assert cached == [[200, False], [204, True], [205, True], [304, True]], cached
    prefix = ["", "A", "", "€", "😀", "\ufeff", "", ""]
    assert chunks == prefix + ["\ufffd", "B", "", "\ufffdC"] + prefix + ["TypeError", "B", "", "TypeError"], chunks


def check_storage_values(cli, directory, private, token, public, data_dir):
    worker = directory / "storage-values.js"
    worker.write_text("""
export default {async fetch(r, env) {
  if (r.url.endsWith("/pages")) {
    const kv = env.PAGES;
    for (const key of ["", "a", "π", "πa", "πb", "π😀", "😀", "\U0010ffff"]) await kv.put(key, key);
    await kv.delete("πb");
    const keys = [];
    let cursor;
    for (let i = 0; i < 9; i++) {
      const [row] = await kv.list({cursor, limit: 1});
      if (!row) break;
      keys.push(row.key);
      cursor = row.key;
    }
    const after = async cursor => (await kv.list({prefix: "π", cursor})).map(row => row.key);
    return Response.json([keys, await after("a"), await after("π"), await after("πb"),
      await after("😀"), await kv.list({prefix: "\U0010ffff"})]);
  }
  if (r.url.endsWith("/partial")) {
    const entity = env.M.get("partial");
    await entity.atomic(tx => {
      for (let i = 0; i < 32; ++i) tx.put("k" + i, {n:i});
      tx.put("huge", "a".repeat(5000));
    });
    let expired, nested;
    const checks = [];
    try { await entity.read(view => { expired = view; view.get("k9"); throw Error("stop"); }); }
    catch (e) { checks.push(e.message); }
    try { expired.get("k9"); } catch (e) { checks.push(e.message); }
    try { await entity.read(async view => view.get("k9")); } catch (e) { checks.push(e.message); }
    const page = await entity.read(view => {
      nested = entity.read(v => v.get("k9")).catch(e => e.message);
      const n = view.get("k9");
      n.n = -1;
      return [view.get("k9").n, view.get("missing"), view.get("missing"), view.get("huge").length,
        view.list({prefix:"k2", reverse:true, limit:2}).map(row => row.value.n), view.list().length];
    });
    return Response.json([checks, await nested, page]);
  }
  if (r.url.endsWith("/list")) {
    const kv = env.KV;
    await kv.put("r:d", new Uint8Array([9, 255]).buffer);
    await kv.put("r:a", "123");
    await kv.put("r:b", {n: 1});
    await kv.put("r:c", new Uint8Array([8, 0]));
    await kv.put("r:0", "removed");
    await kv.delete("r:0");
    const rows = await kv.list({prefix: "r:"});
    return Response.json([await kv.list({prefix: "r:", limit: 2}), rows.length,
      rows[2].key, rows[2].value instanceof Uint8Array, Array.from(rows[2].value),
      rows[3].key, rows[3].value instanceof ArrayBuffer, Array.from(new Uint8Array(rows[3].value)),
      await kv.list({prefix: "missing:"})]);
  }
  if (r.url.endsWith("/merge")) {
    const kv = env.KV, want = await r.json(), failed = [];
    await Promise.all(want.map(row => kv.put(row.key, row.value)));
    for (const limit of [3, 32, 100, 1000]) {
      const rows = [];
      for (let cursor; rows.length < want.length; cursor = rows.at(-1).key) {
        const page = await kv.list({prefix: "m:", limit, cursor});
        rows.push(...page);
        if (page.length < limit) break;
      }
      if (JSON.stringify(rows) !== JSON.stringify(want)) failed.push(["list", limit, rows]);
    }
    const values = await Promise.all(want.map(row => kv.get(row.key)));
    want.forEach((row, i) => { if (JSON.stringify(values[i]) !== JSON.stringify(row.value)) failed.push(["get", row, values[i]]); });
    return Response.json(failed);
  }
  if (r.url.endsWith("/keys")) {
    const obj = {label: "hello"};
    Object.defineProperty(obj, "__proto__", {value: {n: 7}, enumerable: true});
    const room = env.M.get("keys");
    await room.atomic(tx => tx.put("obj", obj));
    let calls = 0;
    Object.defineProperty(Object.prototype, "label", {set() { calls++; }, configurable: true});
    try {
      const clone = structuredClone(obj);
      const stored = await room.read(tx => tx.get("obj"));
      const props = Object.getOwnPropertyDescriptor(clone, "__proto__");
      return Response.json([clone, stored, calls, Object.getPrototypeOf(stored) === Object.prototype,
        props && props.writable && props.configurable]);
    } finally { delete Object.prototype.label; }
  }
  const room = env.M.get("rows");
  if (r.method === "POST") {
    const bytes = new Uint8Array([7, 255, 0, 128, 9]);
    await env.KV.put("view", bytes.subarray(1, 4));
    await env.KV.put("buffer", bytes.buffer);
    await env.KV.put("empty", new Uint8Array(0));
    return Response.json(await room.atomic(tx => {
      tx.put("b", 2);
      tx.put("a", {n: 1});
      tx.put("gone", 0);
      tx.delete("gone");
      return tx.list();
    }));
  }
  const view = await env.KV.get("view");
  const buffer = await env.KV.get("buffer");
  const empty = await env.KV.get("empty");
  const raw = await env.KV.get("view", "arrayBuffer");
  const rows = await room.read(tx => [tx.list({prefix: "a"}), tx.list({limit: 0})]);
  return Response.json([view instanceof Uint8Array, Array.from(view), buffer instanceof ArrayBuffer,
    Array.from(new Uint8Array(buffer)), empty.byteLength, Array.from(new Uint8Array(raw)), rows]);
}};
""")
    run_cli(cli, private, token, ["deploy", "storage-values", str(worker), "--public",
                                 "--kv-binding", "KV", "--kv-binding", "PAGES", "--memory-binding", "M"])
    headers = {"Host": "storage-values.example.com"}
    st, _, body = http_req(public, "GET", "/pages", headers)
    assert st == 200 and json.loads(body) == [
        ["", "a", "π", "πa", "π😀", "😀", "\U0010ffff"], ["π", "πa", "π😀"], ["πa", "π😀"], ["π😀"],
        [], [{"key": "\U0010ffff", "value": "\U0010ffff"}],
    ], (st, body)
    st, _, body = http_req(public, "GET", "/partial", headers)
    assert st == 200 and json.loads(body) == [
        ["stop", "Memory transaction handle has expired", "Memory callback must be synchronous"],
        "Nested Memory transactions are not allowed", [9, None, None, 5000, [29, 28], 33],
    ], (st, body)
    first = {"key": "a", "value": {"n": 1}}
    st, _, body = http_req(public, "POST", "/", headers)
    assert st == 200 and json.loads(body) == [first, {"key": "b", "value": 2}], (st, body)
    st, _, body = http_req(public, "GET", "/", headers)
    assert st == 200 and json.loads(body) == [
        True, [255, 0, 128], True, [7, 255, 0, 128, 9], 0, [255, 0, 128], [[first], []]
    ], (st, body)
    st, _, body = http_req(public, "GET", "/keys", headers)
    obj = {"label": "hello", "__proto__": {"n": 7}}
    assert st == 200 and json.loads(body) == [obj, obj, 0, True, True], (st, body)

    st, _, body = http_req(public, "GET", "/list", headers)
    assert st == 200 and json.loads(body) == [
        [{"key": "r:a", "value": "123"}, {"key": "r:b", "value": {"n": 1}}],
        4, "r:c", True, [8, 0], "r:d", True, [9, 255], []
    ], (st, body)

    # A list merges 32 shards and reads a few rows of each at a time. Put the
    # first 40 keys in one shard, so that it has to be read again, and place
    # every character that JSON escapes at every offset of an 8-byte word.
    def shard_of(key):
        parts = (b"storage-values", b"KV", key.encode())
        return hashlib.sha256(b"".join(len(part).to_bytes(8, "big") + part for part in parts)).digest()[0] & 31

    together = itertools.islice((key for i in itertools.count() if shard_of(key := f"m:a{i:05}") == 7), 40)
    special = [chr(c) for c in [*range(32), 0x22, 0x5c, 0x21, 0x23, 0x5b, 0x5d, 0x7f, 0xa2, 0x20ac, 0xfeff, 0x1f600]]
    values = ["x" * (i % 17) + special[i % len(special)] + "y" * (i % 11) for i in range(260)]
    keys = [*together, *(f"m:b{i:05}" for i in range(260))]
    rows = [{"key": key, "value": value if i % 5 else {"n": [value, i]}}
            for i, (key, value) in enumerate(zip(keys, values[:40] + values))]
    st, _, body = http_req(public, "POST", "/merge", headers, json.dumps(rows).encode())
    assert st == 200 and json.loads(body) == [], (st, body[:2000])

    # Hold a read snapshot while the server writes a new WAL frame to the same shard.
    def checkpoint():
        return http_req(int(private.rsplit(":", 1)[1]), "POST", "/v1/admin/checkpoint",
                        {"Authorization": f"Bearer {token}"})

    for shard in (data_dir / "state").glob("shard-*.db"):
        with closing(sqlite3.connect(shard)) as db:
            db.execute("BEGIN")
            row = db.execute("SELECT 1 FROM worker_kv WHERE worker='storage-values' AND key='view'")
            if not row.fetchone():
                continue
            assert http_req(public, "POST", "/", headers)[0] == 200
            st, _, body = checkpoint()
            assert st == 503 and json.loads(body)["code"] == "storage_unavailable", (st, body)
            db.rollback()
            break
    else:
        raise AssertionError("missing storage-values shard")
    st, _, body = checkpoint()
    assert st == 200 and json.loads(body)["checkpoint"]["state_shards"] > 0, (st, body)


def check_storage_views(cli, directory, private, token, public):
    worker = directory / "views.js"
    worker.write_text("""
export default {async fetch(r, env) {
  const b = new ArrayBuffer(24);
  const i = new Int32Array(b, 4, 2);
  const f = new Float64Array(b, 16, 1);
  const u = new Uint8Array(b, 2, 6);
  i[0] = -42;
  f[0] = 2.5;
  const invalid = new Date(NaN);
  const x = {i, f, u, again: i, b, invalid, same: invalid, epoch: new Date(0), valid: new Date(37)};
  const a = x.array = new Array(6);
  a[0] = undefined;
  a[2] = i;
  a[4] = a;
  a.label = i;
  if (typeof DataView === "function") x.v = new DataView(b, 3, 10);
  const room = env.M.get("views");
  await room.atomic(tx => tx.put("x", x));
  function inspect(z) {
    return [z.i instanceof Int32Array, z.f instanceof Float64Array, z.u instanceof Uint8Array,
      z.i === z.again, z.i.buffer === z.b && z.f.buffer === z.b && z.u.buffer === z.b,
      z.b !== b, z.i.byteOffset, z.i.length, z.i[0], z.f[0], z.u.byteOffset, z.u.length,
      z.invalid instanceof Date, Number.isNaN(z.invalid.getTime()), z.invalid === z.same,
      z.epoch.getTime(), z.valid.getTime(),
      z.array.length, Object.keys(z.array), z.array[0] === undefined,
      z.array[2] === z.i, z.array[4] === z.array, z.array.label === z.i,
      z.v ? [z.v instanceof DataView, z.v.buffer === z.b, z.v.byteOffset, z.v.byteLength] : null];
  }
  const stored = await room.read(tx => tx.get("x"));
  return Response.json([inspect(stored), typeof structuredClone === "function" ? inspect(structuredClone(x)) : null]);
}};
""")
    for name, flags in [("views", []), ("views-sw", ["--scriptw"])]:
        run_cli(cli, private, token, ["deploy", name, str(worker), "--public", "--memory-binding", "M", *flags])
        st, _, body = http_req(public, "GET", "/", {"Host": name + ".example.com"})
        assert st == 200, (name, st, body)
        stored, clone = json.loads(body)
        expected = [True] * 6 + [4, 2, -42, 2.5, 2, 6, True, True, True, 0, 37,
                                6, ["0", "2", "4", "label"], True, True, True, True, [True, True, 3, 10]]
        assert stored == expected, (name, body)
        if not flags or clone is not None:
            assert clone == expected, (name, body)


def check_scriptw_modules(cli, directory, private, token, public):
    site = directory / "scriptw-graph"
    site.mkdir()
    config = site / "dd.json"
    modules = [
        {"type": "ESModule", "path": "lib/lazy.js", "file": "lazy.js"},
        {"type": "Json", "path": "config.json"},
        {"type": "Text", "path": "message.txt"},
        {"type": "Data", "path": "data.bin"},
    ]
    spec = {"name": "graph", "entrypoint": "app.js", "config": {"public": True, "runtime": "scriptw"},
            "server_modules": modules}
    (site / "app.js").write_text("""
const key = {};
const context = globalThis.__dd_async_context;
function branch(value, delay) {
  return context.runWithAsyncLocalStore(key, value, async () => {
    await Promise.resolve();
    const before = context.getAsyncLocalStore(key);
    const during = await new Promise(resolve => {
      setTimeout(() => resolve(context.getAsyncLocalStore(key)), delay);
    });
    return before + during + context.getAsyncLocalStore(key);
  });
}
export default { async fetch(req) {
  const path = new URL(req.url).pathname;
  if (path === "/state") return new Response(String(globalThis.evaluations || 0));
  if (path === "/context") {
    const values = await Promise.all([branch("A", 2), branch("B", 0)]);
    return Response.json([...values, context.getAsyncLocalStore(key) === undefined]);
  }
  if (path !== "/read") return new Response("private", {status:404});
  const name = req.headers.get("x-module");
  try {
    const [a,b] = await Promise.all([import(name), import("./lib/lazy.js")]);
    return Response.json([a === b, a.answer, globalThis.evaluations]);
  } catch { return new Response("missing", {status:404}); }
}};
""")
    (site / "config.json").write_text('{"value":40}')
    (site / "message.txt").write_text("ok")
    (site / "data.bin").write_bytes(bytes([0, 255]))
    (site / "lazy.js").write_text("""
import cfg from "../config.json" with {type:"json"};
import message from "../message.txt" with {type:"text"};
import data from "../data.bin" with {type:"bytes"};
globalThis.evaluations = (globalThis.evaluations || 0) + 1;
export const answer = [cfg.value, message, data[1]];
""")
    def get(path, module="./lib/lazy.js"):
        status, _, body = http_req(public, "GET", path, {"Host": "graph.example.com", "x-module": module})
        return status, body

    config.write_text(json.dumps(spec))
    for value in (40, 41):
        (site / "config.json").write_text(json.dumps({"value": value}))
        run_cli(cli, private, token, ["deploy-config", str(config)])
        assert get("/state") == (200, b"0")
        assert get("/lib/lazy.js") == (404, b"private")
        assert get("/read", "../app.js") == (404, b"missing")
        for _ in range(2):
            status, body = get("/read")
            assert status == 200 and json.loads(body) == [True, [value, "ok", 255], 1], (status, body)
    status, body = get("/context")
    assert status == 200 and json.loads(body) == ["AAA", "BBB", True], (status, body)
    # The compiler finds these texts through declarations, assignments and calls.
    source = site / "eval.js"
    source.write_text("""
function run(code) { return eval(code) }
let text = "2*3", number = "9*9";
const before = run(text);
text = "7*8";
const after = run(text);
export default { fetch() { return Response.json([before, after, run(String(number))]) } }
""")
    run_cli(cli, private, token, ["deploy", "eval", str(source), "--public"])
    status, _, body = http_req(public, "GET", "/", {"Host": "eval.example.com"})
    assert status == 200 and json.loads(body) == [6, 56, 81], (status, body)
    modules.append({"type": "Text", "path": "./message.txt"})
    config.write_text(json.dumps(spec))
    result = run_cli(cli, private, token, ["deploy-config", str(config)], expect_ok=False)
    assert result.returncode and "duplicate Scriptw module" in result.stdout, result
    assert get("/read")[0] == 200


def check_config_modules(cli, directory, private, token, public):
    site = directory / "modules"
    site.mkdir()
    (site / "settings.json").write_text('{"value":40}')
    (site / "first.js").write_text('globalThis.order = "first";')
    (site / "extra.js").write_text('import "./first.js"; globalThis.order += "-extra"; export const add = 2;')
    (site / "last.js").write_text('globalThis.order += "-last";')
    (site / "lazy.js").write_text("""
import {add} from "./extra.js";
import "./last.js";
globalThis.runs = (globalThis.runs || 0) + 1;
export const answer = await Promise.resolve(add);
""")
    (site / "a.js").write_text("""
export let a = 1;
export function bump() { a++; }
export const local = "left";
export default 0;
export * from "./b.js";
""")
    (site / "b.js").write_text('export const b = 2; export * from "./a.js"; export const local = "right";')
    (site / "both.js").write_text('export * from "./a.js"; export * from "./b.js"; export {a as alias} from "./b.js";')
    (site / "app.js").write_text("""
import cfg from "./settings.json" with {type:"json"};
import * as left from "./a.js";
import {a as throughB} from "./b.js";
export default {async fetch(req) {
  if (req.url.endsWith("/cycle")) {
    const right = await import("./b.js");
    const both = await import("./both.js");
    const old = throughB;
    left.bump();
    return Response.json([old, throughB, right.a, left.b, left.local, right.local,
      "default" in right, both.a, both.alias, "local" in both]);
  }
  const before = globalThis.runs || 0;
  const [a,b] = await Promise.all([import("./lib/lazy.js"), import("./lib/lazy.js")]);
  return Response.json([before, globalThis.runs, a === b, cfg.value + a.answer, globalThis.order]);
}};
""")
    config = site / "dd.json"
    modules = [
        {"type": "Json", "path": "./settings.json"},
        {"kind": "ESModule", "path": "lib/lazy.js", "file": "lazy.js"},
        {"type": "ESModule", "path": "lib/extra.js", "file": "./extra.js"},
        {"type": "ESModule", "path": "lib/first.js", "file": "./first.js"},
        {"type": "ESModule", "path": "lib/last.js", "file": "./last.js"},
        {"type": "ESModule", "path": "./a.js"},
        {"type": "ESModule", "path": "./b.js"},
        {"type": "ESModule", "path": "./both.js"},
    ]
    spec = {"name": "modules", "entrypoint": "app.js", "public": True, "server_modules": modules}
    offline = f"http://127.0.0.1:{free_port()}"
    packaged = json.loads(run_cli(cli, offline, "", [
        "package-deploy", "modules", str(site / "app.js"), "--temporary", "--public"
    ]).stdout)
    assert packaged["source"] == (site / "app.js").read_text()
    assert packaged["temporary"] and packaged["config"]["public"]
    for case in json.loads((ROOT / "fixtures/config/deploy-config.json").read_text()):
        if "deployment" not in case:
            continue
        config.write_text(json.dumps({"name": "modules", "entrypoint": "app.js", **case["deployment"]}))
        packaged = json.loads(run_cli(cli, offline, "", ["package-deploy-config", str(config)]).stdout)
        assert packaged["config"] == case["expected"], (case["name"], packaged["config"])
    for assets in (False, True):
        if assets:
            spec["assets_dir"] = "."
            (site / "public.txt").write_text("public")
        config.write_text(json.dumps(spec))
        packaged = json.loads(run_cli(cli, offline, "", [
            "package-deploy-config", str(config), "--raw-source", "--allow-outside-config-root"
        ]).stdout)
        assert packaged["source"] == (site / "app.js").read_text()
        assert len(packaged["server_modules"]) == len(modules)
        assert base64.b64decode(packaged["server_modules"][1]["content_base64"]) == (site / "lazy.js").read_bytes()
        assert [a["path"].lstrip("/") for a in packaged["assets"]] == (["public.txt"] if assets else [])
        if assets:
            st, _, body = http_req(int(private.rsplit(":", 1)[1]), "POST", "/v1/deploy",
                                   {"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                                   json.dumps(packaged).encode())
            assert st == 200 and json.loads(body)["ok"], (st, body)
        else:
            run_cli(cli, private, token, ["deploy-config", str(config)])
        for path, before in [("/", 0), ("/lazy.js", 1), ("/settings.json", 1)]:
            st, _, body = http_req(public, "GET", path, {"Host": "modules.example.com"})
            if os.environ.get("DD_SCRIPTW_IDLE_MS") == "0":
                before = 0
            assert st == 200 and json.loads(body) == [before, 1, True, 42, "first-extra-last"], (path, st, body)
        st, _, body = http_req(public, "GET", "/cycle", {"Host": "modules.example.com"})
        assert st == 200 and json.loads(body) == [1, 2, 2, 2, "left", "right", False, 2, 2, False], (st, body)
    modules[1]["file"] = "missing.js"
    config.write_text(json.dumps(spec))
    result = run_cli(cli, private, token, ["deploy-config", str(config)], expect_ok=False)
    assert result.returncode != 0 and "missing.js" in result.stderr, result


def check_worker_runtime(cli, directory, private, token, public, origin_port=0):
    def deploy(name, source, *flags):
        file = directory / (name + ".js")
        file.write_text(source)
        run_cli(cli, private, token, ["deploy", name, str(file), "--public", *flags])

    def get(name, path="/", **headers):
        return http_req(public, "GET", path, {"Host": name + ".example.com", **headers})

    deploy("native-dispatch", """
export default { fetch() {
  function probe(a, b) { return [this, a, b, arguments.length]; }
  const proxy = new Proxy(probe, { apply(target, self, args) {
    return [self, args.length, args[0]];
  }});
  const bound = probe.bind("bound", 7);
  const calls = [probe.call("direct", 2, 3), probe.call(), bound.call(null, 8),
                 proxy.call(9, 10)];
  probe.call = () => "own";
  calls.push(probe.call(0));
  const view = new Uint16Array(3);
  const sizes = [view.length, view.byteLength];
  Object.defineProperty(view, "length", {value: 42});
  Object.defineProperty(view, "byteLength", {get() { return this.length + 1; }});
  sizes.push(view.length, view.byteLength);
  const getter = Object.getOwnPropertyDescriptor(
    Object.getPrototypeOf(Uint16Array.prototype), "byteLength").get;
  sizes.push(getter.call(view));
  try { getter.call({}); } catch (error) { sizes.push(error.name); }
  const sparse = [];
  sparse[100000] = 4;
  const wrapped = new Proxy(sparse, {get(t, k) { return k === "length" ? 9 : t[k]; }});
  return Response.json([calls, sizes, sparse.length, wrapped.length, "a🍋".length]);
}};
""")
    st, _, body = get("native-dispatch")
    assert st == 200 and json.loads(body) == [
        [["direct", 2, 3, 2], [None, None, None, 0], ["bound", 7, 8, 2], [9, 1, 10], "own"],
        [3, 6, 42, 43, 6, "TypeError"], 100001, 9, 3,
    ], (st, body)

    deploy("native-views", """
export default { fetch() {
  function failure(f) {
    try { f(); return "no error"; } catch (e) { return e.name; }
  }
  class Words extends Uint16Array {}
  const b = new ArrayBuffer(8, {maxByteLength: 16});
  const fixed = new Words(b, 2, 2);
  const tracking = new Words(b, 2);
  const start = [fixed instanceof Words, fixed instanceof Uint16Array,
    fixed.buffer === b, fixed.byteOffset, fixed.byteLength, tracking.length];
  b.resize(4);
  const shrunk = [fixed.byteOffset, fixed.byteLength, fixed.length, tracking.length,
    failure(() => fixed.set([]))];
  b.resize(10);
  const grown = [fixed.length, tracking.length, tracking.byteLength];
  const bytes = new Uint8Array([0, 1, 2, 3, 4]);
  bytes.set(bytes.subarray(0, 4), 1);
  const copy = new Uint8Array(bytes);
  bytes.set(bytes.subarray(1), 0);
  const shared = new Uint8Array([10, 11, 12, 13, 14, 15, 16, 17]);
  const wide = new Uint16Array(shared.buffer);
  wide.set(shared.subarray(0, 4));
  const detached = new Uint8Array(2);
  const errors = [failure(() => detached.set([1], {valueOf() { detached.buffer.transfer(); return 0; }})),
    failure(() => bytes.set(new BigUint64Array(0))), failure(() => new Words(b, 1)),
    failure(() => new Uint8Array(detached)), failure(() => bytes.set([1], Infinity)),
    failure(() => Uint8Array(1))];
  let reads = 0;
  const iter = { get [Symbol.iterator]() { reads++; return () => [257, 2].values(); } };
  const made = new Uint8Array(iter);
  made.set({length: 1, 0: 258}, 1);
  return Response.json([start, shrunk, grown, Array.from(copy), Array.from(bytes),
    Array.from(wide), errors, reads, Array.from(made)]);
}};
""")
    st, _, body = get("native-views")
    assert st == 200 and json.loads(body) == [
        [True, True, True, 2, 4, 3], [0, 0, 0, 1, "TypeError"], [2, 4, 8],
        [0, 0, 1, 2, 3], [0, 1, 2, 3, 3], [10, 11, 12, 13],
        ["TypeError", "TypeError", "RangeError", "TypeError", "RangeError", "TypeError"],
        1, [1, 2],
    ], body

    # Endless recursion, also through builtins, must reach scriptw's limit of
    # calls before the worker's native stack ends, so the worker can catch it.
    deploy("recursion", """
const nest = {
  plain: () => nest.plain() + 1,
  map: () => [1].map(nest.map),
  sort: () => [2, 1].sort(() => nest.sort()),
  replace: () => "aa".replace(/a/g, nest.replace),
  parse: () => JSON.parse("[1]", nest.parse),
  stringify: () => JSON.stringify({toJSON: nest.stringify}),
  proxy: () => new Proxy(nest.proxy, {})(),
  construct: () => Reflect.construct(class { constructor() { nest.construct(); } }, []),
  spread: (...a) => Math.max(...[1].map(() => nest.spread(...a))),
};
export default {async fetch() {
  await new Promise(done => setTimeout(done, 1));
  const out = {};
  for (const name in nest) try { nest[name](); } catch (e) { out[name] = e.name; }
  return Response.json(out);
}};
""")
    for _ in range(2):
        st, _, body = get("recursion")
        assert st == 200 and json.loads(body) == dict.fromkeys(
            ["plain", "map", "sort", "replace", "parse", "stringify", "proxy", "construct", "spread"],
            "RangeError"), (st, body)

    # Each worker gets its own global and web constructors. A pair of
    # overlapping service calls must keep independent Cache API namespaces.
    for name in ("left", "right"):
        deploy(name, """
globalThis.label = "NAME";
export default { async fetch(r) {
  const key = "https://service.test/item";
  await caches.default.put(key, new Response(globalThis.label, {headers: {"Cache-Control":"max-age=90"}}));
  await new Promise(resolve => setTimeout(resolve, 20));
  return new Response(await (await caches.default.match(key)).text());
}};
""".replace("NAME", name))
    deploy("caller", """
export default { async fetch(r, env) {
  const pair = await Promise.all([env.LEFT.fetch(r.url), env.RIGHT.fetch(r.url)]);
  return Response.json([typeof globalThis.label, typeof globalThis.__dd_invoke_fetch,
    await pair[0].text(), await pair[1].text(), new URL(r.url).protocol]);
}};
""", "--service-binding", "LEFT=left", "--service-binding", "RIGHT=right")
    st, _, body = get("caller")
    assert st == 200 and json.loads(body) == ["undefined", "undefined", "left", "right", "https:"], body

    deploy("variants", r"""
let n = 0;
export default { fetch(r) {
  if (r.url.endsWith("/validate")) {
    let rejected = 0;
    try { new Headers({"bad name":"a"}); } catch { rejected++; }
    try { new Headers().set("x-example", "first\nsecond"); } catch { rejected++; }
    return new Response(String(rejected));
  }
  const headers = new Headers({"Cache-Control":"public, max-age=60", "Vary":"Accept-Language"});
  if (r.url.endsWith("/zero")) headers.set("Cache-Control", "public, max-age=3600, s-maxage=0");
  if (r.url.endsWith("/shared")) headers.set("Cache-Control", 'S-MaxAge="60", max-age=0');
  if (r.url.endsWith("/private")) headers.set("Cache-Control", "s-maxage=60, private");
  if (r.url.endsWith("/conflict")) headers.set("Cache-Control", "s-maxage=0, s-maxage=60");
  if (r.url.endsWith("/session")) headers.set("Set-Cookie", "theme=day");
  return new Response(String(++n), {headers});
}};
""", "--cache")
    assert get("variants", "/validate")[2] == b"2"
    assert get("variants")[2] == b"1"
    assert get("variants", Cookie="theme=dark")[2] == b"2"
    assert get("variants", Authorization="Bearer fixture")[2] == b"3"
    assert get("variants")[2] == b"1"
    assert get("variants", **{"Accept-Language": "fr"})[2] == b"4"
    assert get("variants", "/session")[2] != get("variants", "/session")[2]

    for path, cached in [("/zero", False), ("/shared", True), ("/private", False), ("/conflict", False)]:
        first, second = get("variants", path), get("variants", path)
        assert first[0] == second[0] == 200 and (first[2] == second[2]) == cached, (path, first, second)

    site = directory / "site"
    site.mkdir()
    (site / "app.js").write_text('export default {fetch() {return new Response("fallback")}}')
    (site / "notes.txt").write_text("local")
    (site / "public.txt").write_text("published")
    (site / "index.html").write_text("home")
    (site / "_headers").write_text(
        "/*\n  Cache-Control: max-age=3600\n  X-Keep: yes\n  X-Rule: broad\n"
        "/index.html\n  ! cache-CONTROL\n  ! X-Rule\n  X-Rule: home\n"
    )
    config = site / "dd.json"
    config.write_text(json.dumps({"name": "site", "entrypoint": "./app.js", "public": True,
                                  "assets_dir": ".", "asset_excludes": ["/notes.txt"]}))
    run_cli(cli, private, token, ["deploy-config", str(config)])
    for path in ("/app.js", "/dd.json", "/notes.txt"):
        assert get("site", path)[2] == b"fallback", path
    st, headers, body = get("site", "/public.txt")
    assert (st, body) == (200, b"published") and headers["cache-control"] == "max-age=3600"
    st, headers, body = get("site", "/index.html")
    assert (st, body) == (200, b"home") and "cache-control" not in headers, headers
    assert headers["x-keep"] == "yes" and headers["x-rule"] == "home", headers

    # Missing roots and failed traversal must not publish a partial replacement.
    assets = site / "dist"
    config.write_text(json.dumps({"name": "site", "entrypoint": "./app.js", "assets_dir": "dist"}))
    for failure in ("dist", "broken.txt"):
        if failure == "broken.txt":
            (assets / "nested").mkdir(parents=True)
            (assets / "good.txt").write_text("ok")
            (assets / "nested" / failure).symlink_to("missing")
        for cmd in ("deploy", "package-deploy", "deploy-config", "package-deploy-config"):
            args = [str(config)] if cmd.endswith("config") else [
                "site", str(site / "app.js"), "--assets-dir", str(assets)]
            result = run_cli(cli, private, token, [cmd, *args], expect_ok=False)
            assert result.returncode and not result.stdout and failure in result.stderr, result
        assert get("site", "/index.html")[2] == b"home"
    (assets / "nested" / "broken.txt").unlink()
    package = run_cli(cli, private, token, ["package-deploy-config", str(config)])
    assert [a["path"] for a in json.loads(package.stdout)["assets"]] == ["/good.txt"]

    # No timing benchmark. A real HTTP response is held until the client
    # has seen the first compressed chunk and another request has completed.
    entered, release = threading.Event(), threading.Event()
    held_open, disconnected = threading.Event(), threading.Event()

    class Origin(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/hold":
                held_open.set()
                self.connection.settimeout(6)
                try:
                    if not self.connection.recv(1):
                        disconnected.set()
                except ConnectionResetError:
                    disconnected.set()
                except TimeoutError:
                    pass
                return
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", f"http://localhost:{self.server.server_port}/final")
                self.end_headers()
                return
            if self.path == "/wait":
                entered.set()
                release.wait(10)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"last")

    with http.server.ThreadingHTTPServer(("127.0.0.1", origin_port), Origin) as origin:
        thread = threading.Thread(target=origin.serve_forever)
        thread.start()
        try:
            url = f"http://127.0.0.1:{origin.server_port}"
            source = """
const base = "ORIGIN";
let controller;
const reason = {message: "cancelled"};
export default { async fetch(req) {
  if (req.url.endsWith("/encode")) {
    const enc = new TextEncoder();
    const out = [];
    for (const [s, n] of [["€", 0], ["€", 2], ["€", 3], ["a😀b", 4], ["😀b", 4]]) {
      const bytes = new Uint8Array(n + 2).fill(42);
      const {read, written} = enc.encodeInto(s, bytes.subarray(1, n + 1));
      out.push([read, written, Array.from(bytes), s.slice(read)]);
    }
    return Response.json(out);
  }
  if (req.url.endsWith("/relay")) return fetch(base + "/hold", {signal: req.signal});
  if (req.url.endsWith("/hold") || req.url.endsWith("/timeout")) {
    controller = new AbortController();
    const signal = req.url.endsWith("/timeout") ? AbortSignal.timeout(50) : controller.signal;
    if (signal === controller.signal) {
      // Neither kind of failing listener may prevent fetch from cancelling.
      signal.onabort = () => { throw new Error("onabort failed"); };
      signal.addEventListener("abort", () => { throw new Error("listener failed"); }, {once: true});
    }
    if (signal === controller.signal) controller.abort(reason);
    try {
      await fetch(new Request(base + "/hold", {signal}).clone());
      return new Response("unexpected success");
    } catch (e) { return new Response(e === reason ? "same reason" : e.name); }
  }
  if (req.url.endsWith("/views")) {
    const bytes = new Uint8Array([99, 0, 255, 128, 77]);
    return new Response(new ReadableStream({start(c) {
      c.enqueue(new Uint8Array(0));
      c.enqueue(new DataView(bytes.buffer, 2, 2));
      c.enqueue("done");
      for (let i = 0; i < 20; i++) c.enqueue(bytes.subarray(1, 4));
      c.close();
    }}), {headers: {"Content-Type":"text/plain"}});
  }
  if (req.url.endsWith("/stream")) {
    const enc = new TextEncoder();
    return new Response(new ReadableStream({
      start(c) { c.enqueue(enc.encode("first")); },
      async pull(c) {
      const last = await (await fetch(base + "/wait")).text();
      c.enqueue(enc.encode(last));
      c.close();
    }}), {headers: {"Content-Type":"text/plain"}});
  }
  if (req.url.endsWith("/tee")) {
    const [a,b] = new ReadableStream({async pull(c) {
      await new Promise(resolve => setTimeout(resolve, 5));
      c.enqueue("done"); c.close();
    }}).tee();
    const pair = await Promise.all([a.getReader().read(),b.getReader().read()]);
    return new Response(pair[0].value + pair[1].value);
  }
  try {
    const response = await fetch(base + new URL(req.url).pathname);
    return new Response(await response.text());
  } catch (e) { return new Response(e.message); }
}};
""".replace("ORIGIN", url)
            deploy("offline", source)
            deploy("outbound", source, "--egress-allow-host", "127.0.0.1")
            st, _, body = get("outbound", "/encode")
            assert st == 200 and json.loads(body) == [
                [0, 0, [42, 42], "€"], [0, 0, [42] * 4, "€"],
                [1, 3, [42, 226, 130, 172, 42], ""],
                [1, 1, [42, 97, 42, 42, 42, 42], "😀b"],
                [2, 4, [42, 240, 159, 152, 128, 42], "b"],
            ], (st, body)
            # Concurrent requests can run in separate Wasm stores. Exercise the
            # abort reason within its owning request, then cancel in-flight IO.
            assert get("outbound", "/hold")[2] == b"same reason"
            assert not held_open.is_set()
            # A reset while the handler awaits headers must abort the upstream.
            held_open.clear()
            disconnected.clear()
            with socket.create_connection(("127.0.0.1", public), timeout=5) as conn:
                conn.sendall(b"GET /relay HTTP/1.1\r\nHost: outbound.example.com\r\n\r\n")
                assert held_open.wait(3)
                conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            assert disconnected.wait(4)
            # Finishing only the request side still permits the response.
            with socket.create_connection(("127.0.0.1", public), timeout=5) as conn:
                conn.sendall(b"GET /final HTTP/1.1\r\nHost: outbound.example.com\r\n\r\n")
                conn.shutdown(socket.SHUT_WR)
                with http.client.HTTPResponse(conn) as response:
                    response.begin()
                    assert response.status == 200 and response.read() == b"last"
            assert get("outbound", "/timeout")[2] == b"TimeoutError"
            assert get("outbound", "/final")[2] == b"last"
            assert b"egress_allow_hosts" in get("offline", "/final")[2]
            assert b"egress_allow_hosts" in get("outbound", "/redirect")[2]
            assert get("outbound", "/tee")[2] == b"donedone"
            # Preserve binary view boundaries across an empty chunk and EOF.
            with closing(http.client.HTTPConnection("127.0.0.1", public, timeout=5)) as conn:
                for codec in ("identity", "gzip"):
                    conn.request("GET", "/views", headers={"Host": "outbound.example.com", "Accept-Encoding": codec})
                    response = conn.getresponse()
                    assert response.status == 200 and response.chunked
                    data = response.read()
                    if codec == "gzip":
                        data = zlib.decompress(data, 31)
                    assert data == bytes([255, 128]) + b"done" + bytes([0, 255, 128]) * 20, data
            with closing(http.client.HTTPConnection("127.0.0.1", public, timeout=5)) as conn:
                conn.request("GET", "/stream", headers={"Host": "outbound.example.com", "Accept-Encoding": "gzip"})
                response = conn.getresponse()
                assert response.status == 200, response.read()
                assert entered.wait(3)
                decoder = zlib.decompressobj(31)
                assert decoder.decompress(response.read1(1024)) == b"first"
                assert get("site", "/public.txt")[2] == b"published"
                release.set()
                assert decoder.decompress(response.read()) == b"last" and decoder.eof

            # Hold the first room's handler at a real I/O boundary. A
            # second socket in that room must queue, while another room
            # and an unrelated HTTP worker continue to make progress.
            entered.clear()
            release.clear()
            deploy("rooms", """
export default {
  fetch(r, env) {
    return env.ROOM.get(new URL(r.url).pathname).atomic(tx => tx.accept(r).response);
  },
  async wake(e) {
    if (e.type === "socketclose") {
      return e.stub.atomic(tx => tx.put("closed", e.code + ":" + e.reason));
    }
    if (e.data === "closed") {
      return e.stub.atomic(tx => tx.sockets.send(e.handle, tx.get("closed")));
    }
    if (e.data === "broadcast") {
      return e.stub.atomic(tx => {
        for (const handle of tx.sockets.list()) tx.sockets.send(handle, "room only");
      });
    }
    if (e.data === "hold") await fetch("ORIGIN/wait");
    if (e.data === "hang") await new Promise(() => {});
    await e.stub.atomic(tx => {
      const n = (tx.get("count") ?? 0) + 1;
      tx.put("count", n);
      tx.sockets.send(e.handle, e.data + ":" + n);
    });
  }
};
""".replace("ORIGIN", url), "--memory-binding", "ROOM", "--egress-allow-host", "127.0.0.1")
            def wait_for_sessions(count, pending):
                deadline = time.monotonic() + 3
                while True:
                    st, _, metrics = http_req(int(private.rsplit(":", 1)[1]), "GET", "/metrics",
                                              {"Authorization": f"Bearer {token}"})
                    assert st == 200
                    ws = {k: int(v) for line in metrics.splitlines() if line.startswith(b"dd_ws_")
                          for k, v in [line.split()]}
                    if (ws[b"dd_ws_sessions"], ws[b"dd_ws_pending"]) == (count, pending):
                        assert (ws[b"dd_ws_session_bytes"] == 0) == (count == 0), ws
                        return
                    assert time.monotonic() < deadline, ws
                    time.sleep(0.01)

            with open_websocket(public, "rooms", "/earlier") as earlier, \
                    open_websocket(public, "rooms", "/a") as first, \
                    open_websocket(public, "rooms", "/a") as second, \
                    open_websocket(public, "rooms", "/b") as other:
                first.sendall(ws_encode_client_frame(1, b"broadcast"))
                assert ws_recv_frame(first) == (1, b"room only")
                assert ws_recv_frame(second) == (1, b"room only")
                first.sendall(ws_encode_client_frame(1, b"hold"))
                assert entered.wait(3)
                second.sendall(ws_encode_client_frame(1, b"next"))
                # The close callback must wait for "hold". Reclaim an earlier
                # session in another room while these three wakes are pending.
                with open_websocket(public, "rooms", "/a") as leaving:
                    leaving.sendall(ws_encode_client_frame(8, struct.pack("!H", 1000) + b"bye"))
                    assert ws_recv_frame(leaving)[0] == 8
                earlier.close()
                wait_for_sessions(4, 3)
                other.sendall(ws_encode_client_frame(1, b"free"))
                assert ws_recv_frame(other) == (1, b"free:1")
                assert get("outbound", "/tee")[2] == b"donedone"
                release.set()
                assert ws_recv_frame(first) == (1, b"hold:1")
                assert ws_recv_frame(second) == (1, b"next:2")
                second.sendall(ws_encode_client_frame(1, b"hang"))
                op, data = ws_recv_frame(second)
                assert op == 8 and struct.unpack("!H", data[:2])[0] == 1011
                first.sendall(ws_encode_client_frame(1, b"again"))
                assert ws_recv_frame(first) == (1, b"again:3")
                first.sendall(ws_encode_client_frame(1, b"closed"))
                assert ws_recv_frame(first) == (1, b"1000:bye")
            wait_for_sessions(0, 0)
            # Scriptw settles waitUntil before returning a response. While
            # suspended on IO the server must continue to service drain.
            deploy("background", """
export default {async fetch(r, env, ctx) {
  const key = r.url.includes("/buffered") ? "buffered" : "streamed";
  if (r.url.endsWith("/read")) return new Response(await env.KV.get(key));
  ctx.waitUntil(fetch("ORIGIN/wait").then(resp => resp.text()).then(v => env.KV.put(key, v)));
  if (r.url.endsWith("/buffered")) return new Response("queued");
  return new Response(new ReadableStream({ start(c) { c.enqueue("sent"); c.close(); } }));
}};
""".replace("ORIGIN", url), "--kv-binding", "KV", "--egress-allow-host", "127.0.0.1")

            def admin(action):
                return http_req(int(private.rsplit(":", 1)[1]), "POST", "/v1/admin/" + action,
                                {"Authorization": "Bearer " + token})

            def begin_drain(pool):
                draining = pool.submit(admin, "drain")
                for _ in range(100):
                    if http_req(public, "GET", "/readyz")[0] == 503:
                        break
                    time.sleep(0.005)
                assert get("background", "/read")[0] == 503
                assert not draining.done()
                return draining

            # Drain must wait for the transfer and its subsequent KV write.
            entered.clear()
            release.clear()
            with ThreadPoolExecutor(2) as pool:
                ack = pool.submit(get, "background", "/buffered")
                try:
                    assert entered.wait(3)
                    assert not ack.done()
                    assert get("background", "/buffered/read")[2] == b""
                    draining = begin_drain(pool)
                finally:
                    release.set()
                assert ack.result(timeout=3)[2] == b"queued"
                assert draining.result(timeout=4)[0] == 200
                assert admin("resume")[0] == 200
                assert get("background", "/buffered/read")[2] == b"last"

            entered.clear()
            release.clear()
            with open_websocket(public, "rooms", "/drain") as room, ThreadPoolExecutor(2) as pool:
                streamed = pool.submit(get, "background")
                assert entered.wait(3)
                draining = begin_drain(pool)
                room.sendall(ws_encode_client_frame(1, b"later"))
                assert admin("checkpoint")[0] == 409
                release.set()
                assert streamed.result(timeout=3)[2] == b"sent"
                st, _, body = draining.result(timeout=4)
                assert st == 200 and json.loads(body)["drained"], (st, body)
                assert admin("checkpoint")[0] == 200
                assert admin("resume")[0] == 200
                assert get("background", "/read")[2] == b"last"
                assert ws_recv_frame(room) == (1, b"later:1")

            # A deadline must fail the snapshot client and leave admission
            # closed. The already accepted request can still complete.
            entered.clear()
            release.clear()
            with ThreadPoolExecutor(1) as pool:
                held = pool.submit(get, "outbound", "/wait")
                try:
                    assert entered.wait(3)
                    st, _, body = admin("drain")
                    report = json.loads(body)
                    assert st == 503 and not report["ok"] and not report["drained"], report
                    assert report["active_requests"] == 1 and not report["requests_drained"] and not report["runtime_drained"]
                    assert admin("checkpoint")[0] == 409
                    assert get("background", "/read")[0] == 503
                finally:
                    release.set()
                assert held.result(timeout=4)[2] == b"last"
                assert admin("drain")[0] == 200
                assert admin("resume")[0] == 200
        finally:
            release.set()
            origin.shutdown()
            thread.join()

    deploy("limited", """
export default {fetch(r) {
  if (r.url.endsWith("/busy")) {
    let n = 0;
    for (let i=0; i<3000000; ++i) n += i;
    return new Response(String(n));
  }
  return new Response("available");
}};
""")
    st, _, body = get("limited", "/busy")
    assert st == 500 and b"fuel" in body, (st, body)
    assert get("limited")[2] == b"available"

    # Separate Wasm stores must isolate prototype changes and traps.
    deploy("warm", """
let n = 0;
Array.prototype.local = "warm";
export default { fetch() { return new Response([].local + ++n); } };
""")
    assert get("warm")[2] == b"warm1"
    deploy("heap", """
export default { fetch(r) {
  if (r.url.endsWith("/large")) return new Response(new Uint8Array(80 * 1024 * 1024));
  return new Response(typeof [].local);
}};
""")
    assert get("heap")[2] == b"undefined"
    status, _, text = get("heap", "/large")
    assert status == 500 and (b"trapped" in text or b"memory" in text.lower()), (status, text[:120])
    assert get("heap")[2] == b"undefined"
    assert get("warm")[2] in (b"warm1", b"warm2")  # May have reached the 250 ms idle limit.


# These checks deploy their own workers on a fresh server. Keep tests that
# depend on earlier deployments, restarts or different settings in the full run.
WORKER_CHECKS = {
    "web-apis": check_web_apis,
    "http-bodies": check_http_bodies,
    "storage-values": check_storage_values,
    "storage-views": check_storage_views,
    "memory-effects": check_memory_effects,
    "writable-order": check_writable_order,
}
MODULE_CHECKS = {
    "config-modules": check_config_modules,
    "scriptw-modules": check_scriptw_modules,
}
FOCUSED_CHECKS = {**WORKER_CHECKS, "wasm-headers": check_wasm_request_headers, **MODULE_CHECKS}


def main() -> None:
    parser = argparse.ArgumentParser()
    server = parser.add_mutually_exclusive_group()
    server.add_argument("--server", default=str(ROOT / "out" / "dd_server"))
    server.add_argument("--standalone", action="store_true", help="Run out/dd_server_goose with a static loopback HTTP route")
    parser.add_argument("--cli", default=str(ROOT / "out" / "dd"))
    parser.add_argument("--only", choices=FOCUSED_CHECKS, action="append",
                        help="run one independent worker check on a fresh server instead of the full suite")
    # Older callers pass this flag. The regular compiler now runs these cases.
    parser.add_argument("--scriptw-preview", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.only and len(args.only) > 1:
        parser.error("--only accepts one check per run")
    selected = args.only[0] if args.only else None

    warm_workers = os.environ.get("DD_SCRIPTW_IDLE_MS") != "0"
    pub_port = free_port()
    priv_port = free_port()
    # Standalone DD needs the exact test origin before server startup.
    origin_port = free_port() if args.standalone else 0
    priv_url = f"http://127.0.0.1:{priv_port}"
    pub_url = f"http://127.0.0.1:{pub_port}"
    admin_token = "e2e-admin-secret"

    with tempfile.TemporaryDirectory(prefix="dd-e2e-") as tmp:
        tmp_path = Path(tmp)
        data_dir = tmp_path / "data"
        log_path = tmp_path / "server.log"
        log_f = open(log_path, "w+")

        def start_server(directory, public=pub_port, private=priv_port, **env):
            options = ["--bind-public-addr", f"127.0.0.1:{public}",
                       "--bind-private-addr", f"127.0.0.1:{private}",
                       "--private-token", admin_token, "--public-base-domain", "example.com"]
            cwd = None
            if args.standalone:
                directory.mkdir(mode=0o700, exist_ok=True)
                cwd = directory
                routes = directory / "http.routes"
                if not routes.exists():
                    routes.write_text(f"127.0.0.1:{origin_port} 127.0.0.1\n")
                cmd = [ROOT / "out" / "dd_server_goose", "--allow-files", "."]
                for key in sorted(set(env) | {"DD_SCRIPTW_IDLE_MS"}):
                    cmd.extend(["--allow-env", key])
                cmd.extend(["--", "--data-dir=", "--http-routes", routes.name, *options])
            else:
                cmd = [args.server, *options, "--data-dir", str(directory)]
            return subprocess.Popen(cmd, cwd=cwd, env=dict(os.environ, **env), stdout=log_f, stderr=log_f)

        def wait_ready(proc, timeout=15, port=priv_port, expected=200):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline and proc.poll() is None:
                try:
                    if http_req(port, "GET", "/readyz")[0] == expected:
                        return
                except OSError:
                    pass
                time.sleep(0.05)
            if proc.poll() is not None:
                raise RuntimeError(f"dd_server exited during startup with status {proc.returncode}")
            raise RuntimeError(f"dd_server startup exceeded {timeout}s")

        def run_check(check):
            extra = (data_dir,) if check in (check_storage_values, check_memory_effects) else ()
            check(args.cli, tmp_path, priv_url, admin_token, pub_port, *extra)

        if not selected:
            check_temporary_deployments(args.cli, tmp_path, priv_url, admin_token, pub_port, start_server, wait_ready)
        proc = start_server(data_dir)
        try:
            wait_ready(proc)
            if selected:
                run_check(FOCUSED_CHECKS[selected])
                print(f"PASS focused check: {selected}")
                return

            # 1. Health, metrics, unauthorized deploy check
            st, _, body = http_req(pub_port, "GET", "/healthz")
            assert st == 200 and json.loads(body).get("ok") is True, (st, body)
            st, _, body = http_req(
                priv_port, "GET", "/metrics", {"Authorization": f"Bearer {admin_token}"}
            )
            assert st == 200 and b"dd_" in body, (st, body)
            st, _, _ = http_req(
                priv_port, "POST", "/v1/deploy", {"content-type": "application/json"}, b"{}"
            )
            assert st == 401, f"expected 401 unauthorized, got {st}"
            check_cli_logins(args.cli, tmp_path / "cli-home", priv_url, admin_token)
            print("PASS 1/10: healthz, readyz, metrics, auth enforcement")

            # Check the native dependencies for the restart fixture early.
            subprocess.run([ROOT / "build.sh", "restore-fixture"], check=True, env=dict(os.environ, DD_FAST="1"))

            # 2. Deploy & invoke hello.js + router.js via CLI
            res = run_cli(
                args.cli, priv_url, admin_token, ["deploy", "hello", "examples/hello.js", "--public"]
            )
            hello_v1 = json.loads(res.stdout)["deployment_id"]
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "hello.example.com"})
            assert st == 200 and b"hello" in body.lower(), (st, body)
            inv = run_cli(args.cli, priv_url, admin_token, ["invoke", "hello", "--path", "/"])
            assert "hello" in inv.stdout.lower(), inv.stdout

            run_cli(
                args.cli, priv_url, admin_token, ["deploy", "router", "examples/router.js", "--public"]
            )
            st, _, body = http_req(
                pub_port, "POST", "/echo", {"Host": "router.example.com"}, b"ping-pong"
            )
            assert st == 200 and body == b"ping-pong", (st, body)
            st, _, _ = http_req(pub_port, "PUT", "/nope", {"Host": "router.example.com"})
            assert st == 404, st
            print("PASS 2/10: CLI deploy/invoke + public Host routing (hello, router)")

            for check in WORKER_CHECKS.values():
                run_check(check)
            # 3. Memory + structured values (Date, Map, Set, Uint8Array, BigInt) + waitUntil KV
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "mem", "examples/memory.js", "--public", "--memory-binding", "USER_MEMORY"],
            )
            st, _, body = http_req(pub_port, "GET", "/?user=alice", {"Host": "mem.example.com"})
            assert st == 200 and json.loads(body)["ok"] is True, (st, body)

            struct_src = tmp_path / "struct_worker.js"
            struct_src.write_text(
                """
export default {
  async fetch(request, env) {
    const stub = env.M.get("k1");
    if (request.method === "POST") {
      await stub.atomic(tx => {
        tx.put("rich", {
          d: new Date(1700000000000),
          m: new Map([["a", 1], ["b", 2]]),
          s: new Set(["x", "y"]),
          u: new Uint8Array([1, 2, 3, 255]),
          bi: 9007199254740993123n,
        });
      });
      return new Response("stored");
    }
    const v = await stub.read(tx => tx.get("rich"));
    return Response.json({
      dateMs: v.d instanceof Date ? v.d.getTime() : -1,
      mapSize: v.m instanceof Map ? v.m.size : -1,
      mapB: v.m.get("b"),
      setHasY: v.s instanceof Set && v.s.has("y"),
      u8: v.u instanceof Uint8Array ? Array.from(v.u) : [],
      bi: typeof v.bi === "bigint" ? v.bi.toString() : "",
    });
  },
};
"""
            )
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "struct-mem", str(struct_src), "--public", "--memory-binding", "M"],
            )
            st, _, _ = http_req(pub_port, "POST", "/", {"Host": "struct-mem.example.com"})
            assert st == 200
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "struct-mem.example.com"})
            assert st == 200
            sv = json.loads(body)
            assert sv == {
                "dateMs": 1700000000000,
                "mapSize": 2,
                "mapB": 2,
                "setHasY": True,
                "u8": [1, 2, 3, 255],
                "bi": "9007199254740993123",
            }, sv

            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "wu", "examples/wait-until-kv.js", "--public", "--kv-binding", "MY_KV"],
            )
            st, _, _ = http_req(
                pub_port, "GET", "/queue", {"Host": "wu.example.com", "x-request-id": "req-42"}
            )
            assert st in (200, 202), st
            deadline = time.monotonic() + 3
            while True:
                st, _, body = http_req(
                    pub_port, "GET", "/status", {"Host": "wu.example.com", "x-request-id": "req-42"}
                )
                assert st == 200 and body in (b"pending", b"done"), (st, body)
                if body == b"done":
                    break
                assert time.monotonic() < deadline, body
                time.sleep(0.01)
            print("PASS 3/10: Memory structured values (Date/Map/Set/Uint8Array/BigInt) + waitUntil KV")

            # 4. Cache API + Cache-Vary
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "cache-demo", "examples/cache.js", "--public", "--cache"],
            )
            st, _, b1 = http_req(pub_port, "GET", "/item", {"Host": "cache-demo.example.com"})
            st2, _, b2 = http_req(pub_port, "GET", "/item", {"Host": "cache-demo.example.com"})
            assert st == 200 and st2 == 200 and b1 == b"fresh: /item" and b2 == b1

            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "cache-vary", "examples/cache-vary.js", "--public"],
            )
            _, _, fr = http_req(
                pub_port, "GET", "/greet", {"Host": "cache-vary.example.com", "Accept-Language": "fr"}
            )
            _, _, es = http_req(
                pub_port, "GET", "/greet", {"Host": "cache-vary.example.com", "Accept-Language": "es"}
            )
            _, _, fr2 = http_req(
                pub_port, "GET", "/greet", {"Host": "cache-vary.example.com", "Accept-Language": "fr"}
            )
            assert fr == b"salut" and es == b"hola" and fr2 == b"salut", (fr, es, fr2)
            encoded = tmp_path / "encoded.js"
            encoded.write_text(r"""
export default {
  fetch(req) {
    const headers = { "Content-Type": "text/plain", "Vary": "Origin", "ETag": '"source"',
                      "Cache-Control": "public, max-age=60" };
    if (req.url.endsWith("/small")) return new Response("short");
    if (req.url.endsWith("/no-transform")) headers["Cache-Control"] = "public, NO-TRANSFORM";
    if (req.url.endsWith("/event")) headers["Content-Type"] = "text/event-stream; charset=utf-8";
    if (req.url.endsWith("/binary")) headers["Content-Type"] = "image/png";
    if (req.url.endsWith("/encoded")) headers["Content-Encoding"] = "custom";
    return new Response("response text ".repeat(2048), { headers, status: req.url.endsWith("/partial") ? 206 : 200 });
  }
};
""")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "encoded", str(encoded), "--public", "--cache"])
            check_encodings(pub_port)
            print("PASS 4/10: Cache API + Vary header negotiation")

            # 5. Static assets + `_headers` + worker route
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                [
                    "deploy",
                    "site",
                    "examples/static-assets-site/worker.js",
                    "--public",
                    "--assets-dir",
                    "examples/static-assets-site/assets",
                ],
            )
            st, hdrs, body = http_req(pub_port, "GET", "/styles.css", {"Host": "site.example.com"})
            assert st == 200 and "text/css" in hdrs.get("content-type", ""), (st, hdrs)
            assert "cache-control" in hdrs, hdrs
            st, _, body = http_req(pub_port, "GET", "/api/time", {"Host": "site.example.com"})
            assert st == 200 and b"now" in body, (st, body)
            print("PASS 5/10: Static assets + `_headers` rules + worker fallback")

            # 6. Pure-Wasm workers (dd_handle and dd_fetch)
            wasm_handle_path = tmp_path / "handle.wasm"
            wasm_handle_path.write_bytes(build_pure_wasm_handle_worker())
            run_cli(
                args.cli, priv_url, admin_token, ["deploy", "wasm-h", str(wasm_handle_path), "--public"]
            )
            st, _, body = http_req(pub_port, "POST", "/", {"Host": "wasm-h.example.com"}, b"in")
            assert st == 200 and body == b"wasm-handle-ok", (st, body)

            wasm_fetch_path = tmp_path / "fetch.wasm"
            wasm_fetch_path.write_bytes(build_pure_wasm_fetch_worker())
            run_cli(
                args.cli, priv_url, admin_token, ["deploy", "wasm-f", str(wasm_fetch_path), "--public"]
            )
            st, hdrs, body = http_req(pub_port, "GET", "/x", {"Host": "wasm-f.example.com"})
            assert st == 201 and hdrs.get("x-wasm") == "yes" and body == b"wasm-fetch-ok", (
                st,
                hdrs,
                body,
            )
            run_check(check_wasm_request_headers)
            # Fill the 16-module pool and reuse both original slots with a
            # different worker. A stale handle must reload the original worker.
            clock_path = tmp_path / "clock.wasm"
            clock = build_wasm_clock_worker()
            for generation in range(16):
                clock_path.write_bytes(clock + wasm_section(0, wasm_str(str(generation))))
                run_cli(args.cli, priv_url, admin_token, ["deploy", "clock", str(clock_path), "--public"])
            for _ in range(2):
                st, _, body = http_req(pub_port, "GET", "/", {"Host": "clock.example.com"})
                assert (st, body) == (200, b"\x01"), (st, body)  # fresh memory each time
            st, _, body = http_req(pub_port, "POST", "/", {"Host": "wasm-h.example.com"}, b"in")
            assert (st, body) == (200, b"wasm-handle-ok"), (st, body)
            st, _, body = http_req(pub_port, "GET", "/x", {"Host": "wasm-f.example.com"})
            assert (st, body) == (201, b"wasm-fetch-ok"), (st, body)

            sum_path = tmp_path / "sum.wasm"
            sum_path.write_bytes(build_wasm_sum_worker())
            run_cli(args.cli, priv_url, admin_token, ["deploy", "wasm-sum", str(sum_path), "--public"])
            for payload in (bytes(range(256)) * 2, b"\xff", b"second request"):
                st, _, body = http_req(pub_port, "POST", "/", {"Host": "wasm-sum.example.com"}, payload)
                assert (st, body) == (200, sum(payload).to_bytes(4, "little")), (st, body)

            # A bundled JS worker compiled by Scriptw. The inner promise is
            # pending at await, so completing this request requires resumption.
            compiled = tmp_path / "compiled.js"
            compiled.write_text(
                """
let count = 0;
async function nested(text) {
  return await new Promise(resolve => Promise.resolve().then(() => resolve(text + "!")));
}
export default {
  async fetch(req, env) {
    if (req.url.endsWith("/source")) return new Response((x => x * x).toString());
    count++;
    const old = await env.STORE.get("k");
    if (req.url.endsWith("/spin")) { while (true) {} }
    const result = await nested(await req.text());
    await env.STORE.put("k", result);
    return Response.json({
      old, count, result, path: new URL(req.url).pathname, test: req.headers.get("x-test")
    }, {status: 201, headers: {"X-Origin": "scriptw"}});
  }
};
"""
            )
            compiled_config = tmp_path / "compiled.json"
            compiled_config.write_text(json.dumps({
                "schema_version": 1, "name": "compiled", "entrypoint": compiled.name,
                "public": True, "bindings": [{"type": "kv", "binding": "STORE"}],
                "config": {"public": False, "runtime": "scriptw", "bindings": []},
            }))
            run_cli(args.cli, priv_url, admin_token, ["deploy-config", str(compiled_config)])
            compiled_host = {"Host": "compiled.example.com", "x-test": "present"}
            for text, old in [("first", None), ("second", "first!")]:
                if old:
                    # Exhaust fuel on a warmed instance after resuming from KV.
                    # The next call needs fresh globals, fuel and bridge state.
                    st, _, body = http_req(pub_port, "GET", "/spin", compiled_host)
                    assert st == 500 and b"fuel" in body.lower(), (st, body)
                st, hdrs, body = http_req(pub_port, "POST", "/check?q=1", compiled_host, text.encode())
                assert st == 201 and hdrs["x-origin"] == "scriptw", (st, hdrs, body)
                assert json.loads(body) == {
                    "old": old, "count": 1, "result": text + "!", "path": "/check", "test": "present"
                }, body

            # React Router embeds a worker function's source in its scroll restoration script.
            st, _, body = http_req(pub_port, "GET", "/source", compiled_host)
            assert (st, body) == (200, b"x => x * x"), (st, body)

            # Memory is shared across worker instances. Exercise the same
            # entity on multiple lanes and check that repeated GETs stay live.
            stateful = tmp_path / "stateful.js"
            stateful.write_text("""
export default {
  async fetch(request, env) {
    const m = env.EXAMPLE_MEMORY;
    const memory = m.get(m.idFromName("vite-hono"));
    const path = new URL(request.url).pathname;
    if (path === "/ws") return memory.atomic(tx => tx.accept(request).response);
    if (path === "/welcome" || path === "/decline") {
      return memory.atomic(tx => {
        const accepted = tx.accept(request);
        tx.sockets.send(accepted.handle, "hello");
        tx.sockets.send(accepted.handle, new Uint8Array([0, 255]));
        tx.sockets.close(accepted.handle, 1000, "done");
        tx.sockets.send(accepted.handle, "after close");
        return path === "/welcome" ? accepted.response : new Response("declined", {status: 403});
      });
    }
    if (path === "/abort") {
      try {
        await memory.atomic(tx => { tx.put("requests", -1); throw new Error("abort"); });
      } catch (e) { if (e.message !== "abort") throw e; }
      return Response.json(await memory.read(tx => tx.get("requests")));
    }
    if (path.startsWith("/grow")) {
      const bytes = new Uint8Array(786432);
      const old = bytes[786431];
      bytes[786431] = 123;
      return Response.json([old, bytes[786431]]);
    }
    if (path === "/timer") {
      let cancelled = false;
      const timer = setTimeout(() => { cancelled = true; }, 1);
      clearTimeout(timer);
      const start = Date.now();
      await new Promise(resolve => setTimeout(resolve, 10));
      return Response.json([crypto.randomUUID(), cancelled, Date.now() - start]);
    }
    if (path === "/observe") {
      const current = tx => tx.get("requests");
      const now = await memory.atomic(current);
      const first = await memory.atomic(current, { idempotencyKey: "observation" });
      return Response.json([now, first]);
    }
    if (path === "/pair") {
      const update = tx => { const n = (tx.get("pair") ?? 0) + 1; tx.put("pair", n); return n; };
      return Response.json(await Promise.all([memory.atomic(update), memory.atomic(update)]));
    }
    if (path === "/point") {
      return Response.json(await m.get("pages").read(tx => tx.get("row-7")));
    }
    if (path === "/follow") {
      const pages = m.get("pages");
      const pair = await pages.read(tx => [tx.get("row-7"), tx.get("row-5")]);
      const list = await pages.read(tx => [tx.get("row-7"), tx.list({ prefix: "row-" }).length]);
      try {
        await pages.read(tx => { tx.get("row-7"); throw new Error("cancel"); });
      } catch (e) { if (e.message !== "cancel") throw e; }
      return Response.json([pair, list, await pages.atomic(tx => tx.get("row-7"))]);
    }
    if (path === "/json-keys") {
      const text = await request.text();
      let rows;
      try { rows = JSON.parse(text); }
      catch (err) { return new Response("invalid", { status: 400 }); }
      rows[0].id = 99;
      return Response.json(rows);
    }
    if (path === "/pages") {
      const large = m.get("pages");
      await large.atomic(tx => {
        tx.put("a", "x".repeat(5000));
        for (let i = 0; i < 8; i++) tx.put("row-" + i, i);
      });
      const before = await large.read(tx => [tx.get("a").length, tx.get("row-7"), tx.get("absent")]);
      const merged = await large.atomic(tx => {
        const deleted = tx.delete("row-6");
        tx.put("row-7", 70);
        tx.put("row-9", 90);
        const page = tx.list({ prefix: "row-", reverse: true, limit: 3 });
        return [deleted, tx.get("row-6"), page];
      });
      const after = await large.read(tx => [tx.get("row-6"), tx.get("row-7"), tx.list().length]);
      return Response.json([before, merged, after]);
    }
    if (path === "/profile") {
      const profile = { items: ["tea"], bytes: new Uint8Array([0, 255]), prefs: new Map([["color", "blue"]]) };
      profile.self = profile;
      await memory.atomic(tx => { tx.put("profile", profile); });
      return new Response("stored");
    }
    if (path === "/read") {
      const p = await memory.read(tx => tx.list({ prefix: "pro" })[0].value);
      return Response.json([p.items[0], p.bytes[1], p.prefs.get("color"), p.self === p]);
    }
    const result = await memory.atomic(tx => {
      const next = (tx.get("requests") ?? 0) + 1;
      tx.put("requests", next);
      return next;
    }, { idempotencyKey: path === "/once" ? "once" : "" });
    return Response.json(result);
  },
  async wake(event) {
    if (event.type !== "socketmessage") return;
    await event.stub.atomic(tx => {
      if (event.data === "bye") tx.sockets.close(event.handle, 1000, "done");
      else tx.sockets.send(tx.sockets.list()[0], event.data);
    });
  }
};
""")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "stateful", str(stateful),
                    "--scriptw", "--public", "--memory-binding", "EXAMPLE_MEMORY"])

            def scriptw_metric(metric=b"dd_scriptw_reused_results"):
                st, _, rows = http_req(priv_port, "GET", "/metrics", {"Authorization": f"Bearer {admin_token}"})
                assert st == 200
                return int(next(line.split()[1] for line in rows.splitlines()
                                if line.startswith(metric + b" ")))

            def state(path):
                st, _, body = http_req(pub_port, "GET", path, {"Host": "stateful.example.com"})
                assert st == 200, (st, body)
                return body

            with ThreadPoolExecutor(max_workers=4) as clients:
                assert sorted(map(int, clients.map(state, ["/inc"] * 8))) == list(range(1, 9))
            # Two large allocations must each start zeroed.
            for path in ("/grow1", "/grow2"):
                assert json.loads(state(path)) == [0, 123]
            ids = set()
            for _ in range(2):
                uid, cancelled, elapsed = json.loads(state("/timer"))
                assert len(uid) == 36 and uid[14] == "4" and not cancelled and elapsed >= 9
                ids.add(uid)
            assert len(ids) == 2
            assert state("/abort") == b"8"
            assert json.loads(state("/pair")) == [1, 2]
            assert json.loads(state("/observe")) == [8, 8]
            assert state("/once") == state("/once") == b"9"
            assert json.loads(state("/observe")) == [9, 8]
            assert json.loads(state("/pages")) == [
                [5000, 7, None],
                [True, None, [{"key": "row-9", "value": 90}, {"key": "row-7", "value": 70},
                              {"key": "row-5", "value": 5}]],
                [None, 70, 9]
            ]
            assert state("/point") == b"70"
            points = scriptw_metric(b"dd_scriptw_memory_point_hits")
            assert state("/point") == b"70"
            if os.environ.get("DD_SCRIPTW_MEMO") != "0":
                assert scriptw_metric(b"dd_scriptw_memory_point_hits") == points + 1
            # The first key can be local. Additional keys and lists must
            # inherit its revision, and throwing must release the reader.
            local = scriptw_metric(b"dd_scriptw_local_memory_reads")
            assert json.loads(state("/follow")) == [[70, 5], [70, 8], 70]
            if warm_workers and os.environ.get("DD_SCRIPTW_MEMO") != "0":
                assert scriptw_metric(b"dd_scriptw_local_memory_reads") > local
            # The next point read must observe a commit outside the scheduler.
            for shard in (data_dir / "state").glob("shard-*.db"):
                db = sqlite3.connect(shard)
                try:
                    entity = "worker='stateful' AND binding='EXAMPLE_MEMORY' AND entity_key='pages'"
                    if not db.execute(f"SELECT 1 FROM memory_meta WHERE {entity}").fetchone():
                        continue
                    with db:
                        db.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
                        revision = db.execute("SELECT version FROM state_floor WHERE singleton=1").fetchone()[0]
                        db.execute(f"UPDATE memory_meta SET max_version=? WHERE {entity}", (revision,))
                        db.execute(f"UPDATE memory_state SET value=?,version=? WHERE {entity} AND item_key='row-7'",
                                   (b'{"$dd":1,"o":[],"r":71}', revision))
                    break
                finally:
                    db.close()
            assert state("/point") == b"71"

            # A parse failure must not leak cached names into the next input.
            # Exercise collisions, raw escapes, duplicate names and byte lengths
            # on either side of the eight-byte string comparison boundary.
            keys_host = {"Host": "stateful.example.com"}
            st, _, body = http_req(pub_port, "POST", "/json-keys", keys_host, b'[{"id": 8, "id":]')
            assert (st, body) == (400, b'invalid'), (st, body)
            raw = (br'[{"id":1,"enabled":true,"q":1,"a":2,"aa":3,"ab":4,"a":7},'
                   br'{"id":2,"enabled":false,"\u0061":5,"a":6,"a\"b":8,"a\"b":9},'
                   br'{"id":3, "12345678":8, "12345679":9, "123456789":1, "123456788":2}]')
            expected = json.loads(raw)
            expected[0]["id"] = 99
            st, _, body = http_req(pub_port, "POST", "/json-keys", keys_host, raw)
            assert st == 200 and json.loads(body) == expected, (st, body)

            assert state("/profile") == b"stored"
            assert json.loads(state("/read")) == ["tea", 255, "blue", True]

            # The same compiled module can serve multiple worker names. Keep
            # nested JS state and persisted bindings scoped to the deployment,
            # and wait for async work even when fetch returns synchronously.
            warm = tmp_path / "warm.js"
            warm.write_text(r"""
const state = { calls: 0 };
async function save(env, value) { await env.STORE.put("k", value); }
export default {
  fetch(req, env, ctx) {
    if (env.marker || env.STORE.marker || ctx.marker) throw new Error("stale request context");
    env.marker = env.STORE.marker = ctx.marker = true;
    state.calls++;
    const value = req.headers.get("x-value");
    if (value) ctx.waitUntil(save(env, value));
    return new Response("line\n" + state.calls + "\n" + (value || "-"));
  }
};
""")
            for name in ("warm-a", "warm-b"):
                run_cli(args.cli, priv_url, admin_token,
                        ["deploy", name, str(warm), "--scriptw", "--public", "--kv-binding", "STORE"])
            # A half-close leaves all three pipelined requests outstanding.
            # Both suspended KV writes must respond before the health probe.
            with socket.create_connection(("127.0.0.1", pub_port), timeout=15) as conn:
                conn.sendall(b"GET / HTTP/1.1\r\nHost: warm-a.example.com\r\nX-Value: first\r\n\r\n"
                             b"GET / HTTP/1.1\r\nHost: warm-a.example.com\r\nX-Value: second\r\n\r\n"
                             b"GET /healthz HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
                conn.shutdown(socket.SHUT_WR)
                with conn.makefile("rb") as stream:
                    second = b"line\n2\nsecond" if warm_workers else b"line\n1\nsecond"
                    for expected in [b"line\n1\nfirst", second, b'{"ok":true}']:
                        assert stream.readline().startswith(b"HTTP/1.1 200 ")
                        headers = http.client.parse_headers(stream)
                        assert stream.read(int(headers["Content-Length"])) == expected

            for name, value, count in [("warm-a", "one", 3), ("warm-b", "two", 1), ("warm-a", "three", 4)]:
                st, _, body = http_req(pub_port, "GET", "/", {"Host": name + ".example.com", "X-Value": value})
                assert (st, body) == (200, f"line\n{count if warm_workers else 1}\n{value}".encode()), (st, body)
            for name, value in [("warm-a", "three"), ("warm-b", "two")]:
                run_cli(args.cli, priv_url, admin_token,
                        ["deploy", name, str(compiled), "--scriptw", "--public", "--kv-binding", "STORE"])
                st, _, body = http_req(pub_port, "GET", "/", {"Host": name + ".example.com"})
                assert st == 201 and json.loads(body)["old"] == value, (st, body)

            # Vary bodies and keys across requests on the same connection.
            # Parsed keys can equal static names, be escaped or repeated,
            # and outgrow the object's initial property storage.
            records = tmp_path / "records.js"
            records.write_text("""
export default {
  async fetch(req) {
    let row;
    try { row = await req.json(); }
    catch (e) { return new Response("bad json", { status: 400 }); }
    const key = req.headers.get("x-field");
    const scratch = new Uint8Array(64);
    const prior = scratch[23];
    scratch[23] = row.id;
    return Response.json([row.id, row[key], row.items[0].price, prior, row.optional || null]);
  }
};
""")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "records", str(records), "--scriptw", "--public"])
            with closing(http.client.HTTPConnection("127.0.0.1", pub_port, timeout=10)) as client:
                for key, raw, expected in [
                    ("label", br'{"id":7,"label":"a","items":[{"price":1.5}],"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"optional":true,"la\u0062el":"last"}',
                     [7, "last", 1.5, 0, True]),
                    ("emoji", br'{"id":2,"emoji":"\uD83C\uDF0E","items":[{"price":0}]}',
                     [2, "🌎", 0, 0, None]),
                    ("nested", br'{"id":4,"nested":{"a":"\u0000\b\f\u001f"},"items":[{"price":3e2}]}',
                     [4, {"a": "\0\b\f\x1f"}, 300, 0, None]),
                    ("other", br'{"items":[{"price":-28}],"other":"x\ny","id":13}',
                     [13, "x\ny", -28, 0, None]),
                ]:
                    client.request("POST", "/", raw, {"Host": "records.example.com", "X-Field": key})
                    response = client.getresponse()
                    body = response.read()
                    assert response.status == 200 and json.loads(body) == expected, body
                client.request("POST", "/", b'{"id":01}', {"Host": "records.example.com"})
                response = client.getresponse()
                assert response.status == 400 and response.read() == b"bad json"

            # Both lanes start with the initialized heap, then mutate it
            # independently while suspended. A second instance must never
            # see the first request's globals, typed array or grown pages.
            native = not args.standalone and sys.platform == "linux" and platform.machine() == "x86_64"
            resumes = b"dd_scriptw_resumes"
            if native:
                before = scriptw_metric(resumes)
            isolated = tmp_path / "isolated.js"
            isolated.write_text("""
const bytes = new Uint8Array(131072);
bytes[65537] = 37;
let visits = 10;
export default { async fetch(req) {
  const prior = bytes[65537];
  const value = req.url.endsWith("/a") ? 81 : 92;
  bytes[65537] = value;
  visits++;
  const grown = new Uint8Array(3000000);
  grown[2999999] = value;
  await new Promise(resolve => setTimeout(resolve, 120));
  return Response.json([prior, bytes[65537], visits, grown[0], grown[2999999],
    performance.timeOrigin, performance.now()]);
}};
""")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "isolated", str(isolated), "--public"])
            time.sleep(0.04)
            earliest = time.time() * 1000 - 5
            def isolated_request(path):
                st, _, body = http_req(pub_port, "GET", path, {"Host": "isolated.example.com"})
                assert st == 200, (st, body)
                return json.loads(body)
            with ThreadPoolExecutor(2) as clients:
                pair = list(clients.map(isolated_request, ["/a", "/b"]))
            for row, value in zip(pair, [81, 92]):
                assert row[:5] == [37, value, 11, 0, value], pair
                assert row[5] >= earliest and row[6] >= 100, row
            if native:
                # Each lane maps the parked worker privately.
                assert scriptw_metric(resumes) - before == 2

            # A time-dependent initializer runs once per live instance.
            clock = tmp_path / "clock.js"
            clock.write_text("const t = Date.now(); export default { fetch() { return new Response(String(t)); } };")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "clock", str(clock), "--scriptw", "--public"])
            time.sleep(0.04)
            earliest = time.time() * 1000 - 5
            st, _, first = http_req(pub_port, "GET", "/", {"Host": "clock.example.com"})
            assert float(first) >= earliest, first
            time.sleep(0.03)
            st2, _, second = http_req(pub_port, "GET", "/", {"Host": "clock.example.com"})
            assert st == st2 == 200
            assert (first == second if warm_workers else float(second) > float(first)), (first, second)

            # Warm instances must execute even byte-identical requests. Exercise a
            # read, a single mutation and a read-modify-write on the same key.
            replay = tmp_path / "replay.js"
            replay.write_text("""
let visits = 0;
export default {
  async fetch(req, env) {
    visits++;
    if (req.url.endsWith("/visits")) return new Response(String(visits));
    if (req.url.endsWith("/leave")) {
      setTimeout(() => { visits = -100; }, 0);
      return new Response(String(visits));
    }
    if (req.url.endsWith("/wait")) {
      await new Promise(resolve => setTimeout(resolve, 2));
      return new Response(String(visits));
    }
    if (req.url.endsWith("/fail")) throw new Error("retire this instance");
    if (req.url.endsWith("/clock")) return new Response(String(Date.now()));
    if (req.url.endsWith("/random")) return new Response(String(Math.random()));
    if (req.url.endsWith("/log")) { console.log("called"); return new Response("log"); }
    if (req.url.endsWith("/private")) return new Response("private", {headers: {"Cache-Control":"no-store"}});
    if (req.url.endsWith("/set")) {
      const value = req.headers.get("x-value");
      await env.STORE.put("k", value);
      return new Response(value);
    }
    if (req.url.endsWith("/delete")) { await env.STORE.delete("k"); return new Response("gone"); }
    const value = await env.STORE.get("k");
    if (req.url.endsWith("/append")) await env.STORE.put("k", value + "!");
    return new Response(value || "missing");
  }
};
""")
            deploy_replay = ["deploy", "replay", str(replay), "--scriptw", "--public", "--kv-binding", "STORE"]
            run_cli(args.cli, priv_url, admin_token, deploy_replay)

            def fetch_replay(path, value=None):
                headers = {"x-value": value} if value is not None else {}
                st, _, result = http_req(pub_port, "GET", path, {"Host": "replay.example.com", **headers})
                assert st == 200, (st, result)
                return result

            for i in range(1, 5):
                assert int(fetch_replay("/visits")) == (i if warm_workers else 1)
            assert int(fetch_replay("/leave")) == (5 if warm_workers else 1)
            assert int(fetch_replay("/wait")) == (6 if warm_workers else 1)
            assert http_req(pub_port, "GET", "/fail", {"Host": "replay.example.com"})[0] == 500
            assert fetch_replay("/visits") == b"1"

            # A first observation records only a fingerprint. Repeat it
            # to store the plan and exercise the hit on the third call.
            for _ in range(2):
                assert fetch_replay("/set", "one") == b"one"
            hits = scriptw_metric()
            assert fetch_replay("/set", "one") == b"one"
            for _ in range(3):
                assert fetch_replay("/") == b"one"
            if warm_workers:
                assert scriptw_metric() == hits
            elif os.environ.get("DD_SCRIPTW_MEMO") != "0":
                assert scriptw_metric() == hits + 2

            # Every unique input must run the handler. Warm workers can
            # resume the same authorized KV read without a scheduler hop.
            local_reads = scriptw_metric(b"dd_scriptw_local_kv_reads")
            for index in range(70):
                assert fetch_replay(f"/fresh/{index}") == b"one"

            if warm_workers and os.environ.get("DD_SCRIPTW_MEMO") != "0":
                assert scriptw_metric(b"dd_scriptw_local_kv_reads") > local_reads

            # Another SQLite writer can commit while both the row and
            # complete response are cached. Both must observe its commit.
            for shard in (data_dir / "state").glob("shard-*.db"):
                db = sqlite3.connect(shard)
                try:
                    row = "worker='replay' AND binding='STORE' AND key='k'"
                    if not db.execute(f"SELECT 1 FROM worker_kv WHERE {row}").fetchone():
                        continue
                    with db:
                        db.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
                        db.execute(f"UPDATE worker_kv SET value=?, version=(SELECT version FROM state_floor) WHERE {row}",
                                   (b"external",))
                    break
                finally:
                    db.close()
            else:
                raise AssertionError("missing replay shard")
            assert fetch_replay("/") == b"external"
            assert fetch_replay("/set", "two") == b"two"
            assert fetch_replay("/") == b"two"
            assert fetch_replay("/set", "one") == b"one"
            assert fetch_replay("/append") == b"one"
            assert fetch_replay("/append") == b"one!"
            assert fetch_replay("/append") == b"one!!"
            assert fetch_replay("/") == b"one!!!"
            assert fetch_replay("/delete") == b"gone"
            assert fetch_replay("/") == b"missing"
            hits = scriptw_metric()
            fetch_replay("/clock")
            first = fetch_replay("/clock")
            time.sleep(0.03)
            assert float(fetch_replay("/clock")) > float(first)
            for path in ("/log", "/private", "/random"):
                for _ in range(3):
                    fetch_replay(path)
            assert scriptw_metric() == hits
            replay.write_text('export default { fetch() { return new Response("new"); } };')
            run_cli(args.cli, priv_url, admin_token, deploy_replay)
            assert fetch_replay("/set", "one") == b"new"

            # Rejected deployments must leave the active version untouched.
            invalid = tmp_path / "invalid.js"
            invalid.write_text("import x from './missing.js'; export default x;")
            rejected = run_cli(args.cli, priv_url, admin_token,
                               ["deploy", "compiled", str(invalid), "--scriptw"], expect_ok=False)
            assert rejected.returncode and "bundled worker" in rejected.stdout, rejected
            invalid.write_text("export default { fetch: 123 };")
            rejected = run_cli(args.cli, priv_url, admin_token,
                               ["deploy", "compiled", str(invalid), "--scriptw"], expect_ok=False)
            assert rejected.returncode and "missing fetch handler" in rejected.stdout, rejected
            invalid.write_text("throw new Error('init failed'); export default { fetch() {} };")
            rejected = run_cli(args.cli, priv_url, admin_token,
                               ["deploy", "compiled", str(invalid), "--scriptw"], expect_ok=False)
            assert rejected.returncode and "init failed" in rejected.stdout, rejected
            bad_abi = tmp_path / "module.wasm"
            bad_abi.write_bytes(build_add_wasm_module())
            rejected = run_cli(args.cli, priv_url, admin_token,
                               ["deploy", "wasm-f", str(bad_abi)], expect_ok=False)
            assert rejected.returncode and "worker ABI" in rejected.stdout, rejected
            run_cli(args.cli, priv_url, admin_token,
                    ["deploy", "compiled-router", "examples/router.js", "--scriptw", "--public"])
            st, _, body = http_req(pub_port, "POST", "/echo", {"Host": "compiled-router.example.com"}, b"echo")
            assert (st, body) == (200, b"echo"), (st, body)
            # The direct HTTP frame carries byte lengths and a raw body.
            payload = ("α\x00\n\\\"猫" * 2048).encode()
            st, hdrs, body = http_req(pub_port, "POST", "/echo", {"Host": "compiled-router.example.com"}, payload)
            assert st == 200 and hdrs["content-type"] == "text/plain" and body == payload, (st, hdrs, len(body))
            st, fields, compressed = http_req(pub_port, "POST", "/echo", {
                "Host": "compiled-router.example.com", "Accept-Encoding": "gzip"
            }, payload)
            assert st == 200 and fields["content-encoding"] == "gzip" and gzip.decompress(compressed) == payload

            # The compiler supplies the web constructors and KV methods.
            # Exercise them across an async boundary, including two bindings
            # with the same key and a rejected background task.
            api = tmp_path / "web-api.js"
            api.write_text(r"""
export default {
  async fetch(req, env, ctx) {
    if (req.url.endsWith("/form")) {
      // Hono caches the incoming bytes and parses a new Response.
      const copy = new Response(await req.arrayBuffer(), { headers: req.headers });
      const fields = await copy.formData();
      const pairs = [];
      fields.forEach((value, key) => pairs.push([key, value]));
      let consumed = false;
      try { await copy.text(); } catch { consumed = true; }
      return Response.json([pairs, fields.getAll("name"), req.bodyUsed, consumed]);
    }
    if (req.url.endsWith("/binary")) {
      const data = await req.arrayBuffer();
      return new Response(new Uint8Array(data, 1, data.byteLength - 2));
    }
    if (req.url.endsWith("/stream")) {
      const encoder = new TextEncoder();
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode("first\n"));
          setTimeout(() => {
            controller.enqueue(new Uint8Array(0));
            controller.enqueue(encoder.encode("second 猫\n"));
            controller.close();
          }, 150);
        }
      }), { headers: { "X-Stream": "yes", "Content-Length": "1", "Content-Type": "text/plain" } });
    }
    if (req.url.endsWith("/broken")) {
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("partial"));
          setTimeout(() => controller.error(new Error("broken")), 10);
        }
      }), { headers: { "Content-Type": "text/plain" } });
    }
    if (req.url.endsWith("/reject")) {
      ctx.waitUntil(Promise.reject(new Error("task failed")));
      return new Response("unreachable");
    }
    if (req.url.endsWith("/pending")) return new Promise(() => {});
    const h = new Headers([["X-A", "first"], ["x-A", "second"], ["X-Drop", "x"]]);
    h.delete("x-drop");
    h.set("x-a", "kept");
    try { h.set("x-a", "bad\nvalue"); } catch (e) {}
    const copy = new Request(req.url, {method: "PUT", headers: h, body: await req.text()});
    h.append("x-late", "only in original");
    const data = await copy.json();
    const write = env.LEFT.put, read = env.RIGHT.get;
    await write("k", data.left);
    await env.RIGHT.put("k", data.right);
    let caught = false;
    const invalid = new Response("{").json();
    try { await invalid; } catch (e) { caught = true; }
    return Response.json([
      req instanceof Request, copy.headers instanceof Headers, copy.method,
      copy.headers.get("X-A"), h.has("X-DROP"), copy.headers.has("x-late"), caught,
      await env.LEFT.get("k"), await read("k")
    ], {status: 201, headers: {"X-Worker": "web"}});
  }
};
""")
            run_cli(args.cli, priv_url, admin_token, [
                "deploy", "web-api", str(api), "--scriptw", "--public",
                "--kv-binding", "LEFT", "--kv-binding", "RIGHT",
            ])
            api_host = {"Host": "web-api.example.com"}
            for content_type, payload, pairs in [
                ("application/x-www-form-urlencoded; charset=UTF-8",
                 b"name=one+two&name=%E7%8C%AB", [["name", "one two"], ["name", "猫"]]),
                ('multipart/form-data; boundary="ddtest"',
                 b'--ddtest\r\nContent-Disposition: form-data; name="name"\r\n\r\nabc\r\n--ddtest--\r\n',
                 [["name", "abc"]]),
            ]:
                st, _, body = http_req(pub_port, "POST", "/form", {**api_host, "Content-Type": content_type}, payload)
                assert st == 200 and json.loads(body) == [pairs, [v for k, v in pairs], True, True], (st, body)
            with closing(http.client.HTTPConnection("127.0.0.1", pub_port, timeout=15)) as conn:
                conn.request("GET", "/stream", headers={**api_host, "Accept-Encoding": "gzip"})
                response = conn.getresponse()
                assert response.chunked and response.getheader("Content-Encoding") == "gzip"
                assert response.getheader("Content-Length") is None
                decoder = zlib.decompressobj(31)
                assert decoder.decompress(response.read1(1024)) == b"first\n"
                first = time.monotonic()
                assert decoder.decompress(response.read()) == "second 猫\n".encode() and decoder.eof
                assert time.monotonic() - first > 0.03, "compressor held the first chunk"
                conn.request("GET", "/stream", headers=api_host)
                response = conn.getresponse()
                assert response.status == 200 and response.chunked and response.getheader("X-Stream") == "yes"
                assert response.getheader("Content-Length") is None
                assert response.read(6) == b"first\n"
                first = time.monotonic()
                assert response.read() == "second 猫\n".encode()
                assert time.monotonic() - first > 0.03, "response was buffered"
                # The next response must start exactly after the terminating chunk.
                conn.request("POST", "/binary", body=b"a\0\x80\xffz", headers=api_host)
                assert conn.getresponse().read() == b"\0\x80\xff"
                # Exceed the server's 64 KiB read size and reuse the same
                # connection for a different sequence of chunks.
                upload = [bytes([i]) * 4096 for i in range(40)]
                for parts in (upload, upload[::-1]):
                    conn.request("POST", "/binary", body=parts, headers=api_host, encode_chunked=True)
                    response = conn.getresponse()
                    assert response.status == 200 and response.read() == b"".join(parts)[1:-1]
                conn.request("GET", "/broken", headers=api_host)
                response = conn.getresponse()
                assert response.read(7) == b"partial"
                try:
                    response.read()
                except http.client.IncompleteRead:
                    pass
                else:
                    raise AssertionError("an errored stream must not send a successful terminator")
            with closing(http.client.HTTPConnection("127.0.0.1", pub_port, timeout=15)) as conn:
                conn.request("GET", "/broken", headers={**api_host, "Accept-Encoding": "gzip"})
                response = conn.getresponse()
                decoder = zlib.decompressobj(31)
                assert decoder.decompress(response.read1(1024)) == b"partial" and not decoder.eof
                try:
                    response.read()
                except http.client.IncompleteRead:
                    pass
                else:
                    raise AssertionError("an errored stream must not finish the gzip frame")
            for path, error in [("/reject", "task failed"), ("/pending", "did not settle")]:
                st, _, body = http_req(pub_port, "GET", path, api_host)
                assert st == 500 and error in json.loads(body)["error"], (st, body)
            for left, right in [("café", ""), ("", "猫")]:
                raw = json.dumps({"left": left, "right": right}).encode()
                st, hdrs, body = http_req(pub_port, "POST", "/", api_host, raw)
                assert st == 201 and hdrs["x-worker"] == "web", (st, hdrs, body)
                assert hdrs["content-type"] == "application/json"
                assert json.loads(body) == [True, True, "PUT", "kept", False, False, True, left, right], body

            print("PASS 6/10: wtime Wasm ABI, Scriptw async fetch, KV, and deployment validation")

            for check in MODULE_CHECKS.values():
                run_check(check)
            # 7. ES multi-module graph (ESModule + Json + Text + Data) + Service bindings (JS->JS & JS->Wasm)
            helper_js = tmp_path / "helper.js"
            helper_js.write_text("export function greet(x) { return 'hi:' + x; }\n")
            data_json = tmp_path / "cfg.json"
            data_json.write_text('{"ver":7}')
            note_txt = tmp_path / "note.txt"
            note_txt.write_text("hello-text")
            raw_bin = tmp_path / "raw.bin"
            raw_bin.write_bytes(b"\x01\x02\x03\x04")
            add_wasm = tmp_path / "add.wasm"
            add_wasm.write_bytes(build_add_wasm_module())
            multi_entry = tmp_path / "multi.js"
            multi_entry.write_text('import add from "./add.wasm"; export default {fetch(){return new Response(add)}}')
            failed = run_cli(args.cli, priv_url, admin_token,
                             ["deploy", "mixed", str(multi_entry), "--server-module", f"wasm:add.wasm={add_wasm}"],
                             expect_ok=False)
            assert "Scriptw server modules support" in failed.stdout
            multi_entry.write_text(
                """
import { greet } from "./helper.js";
import cfg from "./cfg.json" with {type:"json"};
import note from "./note.txt" with {type:"text"};
import raw from "./raw.bin" with {type:"bytes"};

export default {
  async fetch(request, env) {
    const jsSvc = await (await env.JS_SVC.fetch("http://internal/")).text();
    const compiled = await env.COMPILED.fetch("http://internal/from-service", {
      method: "POST", body: "third", headers: { "x-test": "service" }
    });
    const wasmSvc = await (await env.WASM_SVC.fetch("http://internal/x")).text();
    return Response.json({
      greet: greet("goose"),
      ver: cfg.ver,
      note,
      rawLen: raw.byteLength,
      jsSvc: jsSvc.trim(),
      wasmSvc, compiled: await compiled.json(),
    });
  },
};
"""
            )
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                [
                    "deploy",
                    "multi",
                    str(multi_entry),
                    "--public",
                    "--server-module",
                    f"esmodule:helper.js={helper_js}",
                    "--server-module",
                    f"json:cfg.json={data_json}",
                    "--server-module",
                    f"text:note.txt={note_txt}",
                    "--server-module",
                    f"data:raw.bin={raw_bin}",
                    "--service-binding",
                    "JS_SVC=hello",
                    "--service-binding",
                    "WASM_SVC=wasm-f",
                    "--service-binding",
                    "COMPILED=compiled",
                ],
            )
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "multi.example.com"})
            assert st == 200, (st, body)
            mv = json.loads(body)
            assert mv["greet"] == "hi:goose"
            assert mv["ver"] == 7
            assert mv["note"] == "hello-text"
            assert mv["rawLen"] == 4
            assert "hello" in mv["jsSvc"].lower()
            assert mv["wasmSvc"] == "wasm-fetch-ok"
            assert mv["compiled"] == {
                "count": 1, "old": "second!", "result": "third!", "path": "/from-service", "test": "service"
            }, mv
            print("PASS 7/10: ES multi-module graph (JS/JSON/Text/Data) + JS & Wasm service bindings")

            # 8. WebCrypto + RFC 6455 WebSockets
            crypto_ws = Path(__file__).with_name("crypto_ws.js")
            run_cli(
                args.cli,
                priv_url,
                admin_token,
                ["deploy", "cws", str(crypto_ws), "--public", "--memory-binding", "WS_MEM", "--egress-allow-host", "127.0.0.1"],
            )
            st, _, body = http_req(pub_port, "GET", "/crypto", {"Host": "cws.example.com"})
            assert st == 200, (st, body)
            cv = json.loads(body)
            assert cv["digestHex"] == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", cv
            assert cv["verified"] is True and cv["pt"] == "secret-msg" and cv["uuidLen"] == 36, cv

            assert cv["emptyLength"] == 0 and cv["rejected"] is True, cv
            assert cv["pbkdf"] == hashlib.pbkdf2_hmac("sha256", b"secret", b"salt", 2).hex(), cv
            prk = hmac.digest(b"salt", b"secret", "sha256")
            assert cv["hkdf"] == hmac.digest(prk, b"info\x01", "sha256").hex(), cv
            st, _, body = http_req(pub_port, "GET", "/keys", {"Host": "cws.example.com"})
            assert st == 200 and json.loads(body) == [
                [True, False, [], "{}"], "InvalidAccessError",
                [True, False, [], "{}"], "InvalidAccessError", True, "InvalidAccessError",
            ], (st, body)
            st, _, body = http_req(pub_port, "GET", "/tags", {"Host": "cws.example.com"})
            # Node createCipheriv("aes-128-gcm") with zero key and IV, AAD 090807 and plaintext 000102ff.
            vector = "0389d83115e9b7d5df22baa4b190bdc1f2de9b64"
            rows = [[vector[:8 + bits // 4], "000102ff", "OperationError"]
                    for bits in (32, 64, 96, 104, 112, 120, 128)]
            assert st == 200 and json.loads(body) == rows + ["OperationError"], (st, body)
            with outbound_origin(port=origin_port) as bound_port:
                check_outbound(pub_port, bound_port)
            check_fragment_errors(pub_port)

            st, _, body = http_req(pub_port, "GET", "/decline", {
                "Host": "stateful.example.com", "Upgrade": "websocket", "Connection": "Upgrade",
                "Sec-WebSocket-Key": "MDEyMzQ1Njc4OWFiY2RlZg==", "Sec-WebSocket-Version": "13",
            })
            assert (st, body) == (403, b"declined"), (st, body)
            with open_websocket(pub_port, "stateful", "/welcome") as sock:
                assert ws_recv_frame(sock) == (1, b"hello")
                assert ws_recv_frame(sock) == (2, b"\x00\xff")
                assert ws_recv_frame(sock) == (8, struct.pack("!H", 1000) + b"done")
                assert sock.recv(1) == b""
            check_websocket(pub_port, "stateful")
            print("PASS 8/10: WebCrypto, outbound redirects and gzip, RFC 6455 WebSockets")

            # 9. Scoped deploy tokens on public /v1/deploy + capability denial + revocation
            mint = json.loads(
                run_cli(
                    args.cli,
                    priv_url,
                    admin_token,
                    ["mint-token", "--id", "tok-e2e", "--worker", "scoped-w", "--public"],
                ).stdout
            )
            check_asset_allowance(args.cli, priv_url, admin_token, pub_port)
            scoped_tok = mint["token"]
            run_cli(
                args.cli, pub_url, scoped_tok, ["deploy", "scoped-w", "examples/hello.js", "--public"]
            )
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "scoped-w.example.com"})
            assert st == 200 and b"hello" in body.lower()

            scoped_binding = run_cli(args.cli, pub_url, scoped_tok,
                ["deploy", "scoped-w", "examples/hello.js", "--public", "--memory-binding", "ROOM"],
                expect_ok=False)
            assert scoped_binding.returncode != 0 and "binding" in scoped_binding.stdout, scoped_binding
            # Disallowed worker must be rejected (403)
            denied = run_cli(
                args.cli,
                pub_url,
                scoped_tok,
                ["deploy", "forbidden-w", "examples/hello.js", "--public"],
                expect_ok=False,
            )
            assert denied.returncode != 0
            toks = json.loads(run_cli(args.cli, priv_url, admin_token, ["list-tokens"]).stdout)
            assert any(t["id"] == "tok-e2e" for t in toks["tokens"]), toks
            run_cli(args.cli, priv_url, admin_token, ["delete-token", "tok-e2e"])
            revoked = run_cli(
                args.cli,
                pub_url,
                scoped_tok,
                ["deploy", "scoped-w", "examples/hello.js", "--public"],
                expect_ok=False,
            )
            assert revoked.returncode != 0
            print("PASS 9/10: Scoped deploy tokens (allow, capability denial, list, revoke)")

            # 10. Rollback, inspect, undeploy, admin checkpoint/drain/resume
            hello_v2_src = tmp_path / "hello_v2.js"
            hello_v2_src.write_text('export default { fetch() { return new Response("v2"); } };\n')
            run_cli(args.cli, priv_url, admin_token, ["deploy", "hello", str(hello_v2_src), "--public"])
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "hello.example.com"})
            assert st == 200 and body == b"v2", (st, body)

            deps = json.loads(
                run_cli(args.cli, priv_url, admin_token, ["list-deployments", "--worker", "hello"]).stdout
            )
            assert len(deps["deployments"]) >= 2, deps
            insp = json.loads(
                run_cli(args.cli, priv_url, admin_token, ["inspect-deployment", hello_v1]).stdout
            )
            assert insp["deployment"]["deployment_id"] == hello_v1, insp

            run_cli(args.cli, priv_url, admin_token, ["rollback", "hello", hello_v1])
            st, _, body = http_req(pub_port, "GET", "/", {"Host": "hello.example.com"})
            assert st == 200 and b"hello" in body.lower(), (st, body)

            run_cli(args.cli, priv_url, admin_token, ["undeploy", "hello"])
            st, _, _ = http_req(pub_port, "GET", "/", {"Host": "hello.example.com"})
            assert st == 404, st

            auth_hdr = {"Authorization": f"Bearer {admin_token}"}
            st, _, _ = http_req(priv_port, "POST", "/v1/admin/checkpoint", auth_hdr)
            assert st == 200, st
            st, _, _ = http_req(priv_port, "POST", "/v1/admin/drain", auth_hdr)
            assert st == 200, st
            st, _, _ = http_req(priv_port, "GET", "/readyz")
            assert st == 503, f"expected 503 while draining, got {st}"
            st, _, _ = http_req(priv_port, "POST", "/v1/admin/resume", auth_hdr)
            assert st == 200, st
            st, _, _ = http_req(priv_port, "GET", "/readyz")
            assert st == 200, st
            # Reopen the same SQLite data directory, including deployments
            # whose attempted replacement failed to compile or link.
            proc.terminate()
            proc.wait(timeout=5)
            # Eviction must discard the lane's globals here. A slow first
            # request can otherwise qualify it for restoration from disk.
            proc = start_server(data_dir, DD_SCRIPTW_PAUSE_MS="0")
            # A fresh process must restore compiled code but create new
            # stores, including for the stateful workers checked below.
            wait_ready(proc, 60)
            builds = b"dd_scriptw_compilations"
            restores = b"dd_scriptw_artifact_hits"
            assert scriptw_metric(builds) == 0
            assert scriptw_metric(restores) > 0
            status, _, body = http_req(pub_port, "GET", "/read", {
                "Host": "graph.example.com", "x-module": "./lib/lazy.js"})
            assert status == 200 and json.loads(body) == [True, [41, "ok", 255], 1], (status, body)
            assert state("/once") == b"9" and state("/inc") == b"10"
            assert json.loads(state("/read")) == ["tea", 255, "blue", True]
            st, _, body = http_req(pub_port, "POST", "/after", compiled_host, b"fourth")
            assert st == 201 and json.loads(body)["old"] == "third!", (st, body)
            st, _, body = http_req(pub_port, "GET", "/x", {"Host": "wasm-f.example.com"})
            assert (st, body) == (201, b"wasm-fetch-ok"), (st, body)

            # Fill the eight lanes, refresh the oldest one and force eviction.
            # Then replace one name repeatedly to check deployment isolation.
            changing = tmp_path / "changing.js"
            def visit(name, version, count):
                st, _, body = http_req(pub_port, "GET", "/", {"Host": name + ".example.com"})
                assert (st, body) == (200, f"{version}/{count if warm_workers else 1}".encode()), (name, st, body)

            for version in range(17):
                name = f"lane-{version}" if version < 8 else "changing"
                changing.write_text(
                    'let n = 0; export default { fetch() { return new Response("' + str(version) + '/" + (++n)); } };'
                )
                run_cli(args.cli, priv_url, admin_token,
                        ["deploy", name, str(changing), "--scriptw", "--public"])
                visit(name, version, 1)
                if version == 7:
                    visit("lane-0", 0, 2)
                if version == 8:
                    visit("lane-0", 0, 3)
                    visit("lane-1", 1, 1)
            # Parked workers stay mapped, so only other modules count toward the limit.
            parked = scriptw_metric(b"dd_scriptw_parked_workers") if native else 0
            assert 0 < scriptw_metric(b"dd_scriptw_cached_modules") <= 8 + parked
            if sys.platform == "linux" and platform.machine() == "x86_64":
                assert scriptw_metric(b"dd_scriptw_native_module_loads") > 0
            before = scriptw_metric(restores)
            compiled_count = scriptw_metric(builds)
            st, _, body = http_req(pub_port, "POST", "/evicted", compiled_host, b"fifth")
            assert st == 201 and json.loads(body)["old"] == "fourth!", (st, body)
            assert scriptw_metric(restores) == before + (not native) and scriptw_metric(builds) == compiled_count

            # Reuse code across deployments without sharing globals. A
            # binding change with identical JS must select another artifact.
            deploy_copy = ["deploy", "copy", str(changing), "--scriptw", "--public"]
            run_cli(args.cli, priv_url, admin_token, deploy_copy)
            visit("copy", 16, 1)
            assert scriptw_metric(builds) == compiled_count

            def artifact_files():
                if args.standalone:
                    return set(data_dir.glob("scriptw-*"))
                return set((data_dir / "scriptw-artifacts").iterdir())

            old_files = artifact_files()
            deploy_bound = deploy_copy + ["--kv-binding", "STORE"]
            run_cli(args.cli, priv_url, admin_token, deploy_bound)
            assert scriptw_metric(builds) == compiled_count + 1
            artifact, = artifact_files() - old_files
            # Corrupt the payload without changing the filename or length.
            # The next deployment repairs it, and the repaired copy loads.
            with artifact.open("r+b") as f:
                f.seek(-33, 2)
                last = f.read(1)
                f.seek(-33, 2)
                f.write(bytes([last[0] ^ 1]))
            for _ in range(2):
                run_cli(args.cli, priv_url, admin_token, deploy_bound)
                visit("copy", 16, 1)
                assert scriptw_metric(builds) == compiled_count + 2
            run_cli(args.cli, priv_url, admin_token,
                    ["deploy", "report", "examples/scriptw-preview.js", "--scriptw", "--public"])
            # The worker creates a new report for each request.
            # The Map must start empty, and Unicode and locale tables must
            # still give the same answer after the preceding invocation.
            for amount in (12000, 7000):
                raw = json.dumps([["café", amount], ["cafe\u0301", 345]]).encode()
                st, _, body = http_req(pub_port, "POST", "/", {"Host": "report.example.com"}, raw)
                assert st == 200 and json.loads(body) == [["café", f"{amount + 345:,}"]], body
            # Exercise collection between fetches with large temporary
            # buffers and a response held live while waitUntil runs.
            pressure = tmp_path / "pressure.js"
            pressure.write_text("""
let visits = 0;
export default {
  fetch(req, env, ctx) {
    const scratch = new Uint8Array(1800000);
    scratch[0] = 15;
    const result = new Response(req.headers.get("x-check") + "-" + (++visits));
    ctx.waitUntil(Promise.resolve().then(() => new Response("unused").text()));
    return result;
  }
};
""")
            run_cli(args.cli, priv_url, admin_token,
                    ["deploy", "pressure", str(pressure), "--scriptw", "--public"])
            for i in range(1, 8):
                st, _, body = http_req(pub_port, "GET", "/", {"Host": "pressure.example.com", "x-check": str(i)})
                assert (st, body) == (200, f"{i}-{i if warm_workers else 1}".encode()), (i, st, body)
            invalid.write_text("export default { fetch() { return import('./missing.js'); } };")
            rejected = run_cli(args.cli, priv_url, admin_token,
                               ["deploy", "report", str(invalid), "--scriptw"], expect_ok=False)
            assert rejected.returncode and "bundled worker" in rejected.stdout, rejected
            print("PASS Scriptw: private fields, iteration, Unicode, Intl and request-local reports")
            # Use a short idle timeout in a separate data directory. A
            # suspended fetch is still busy even after the timeout elapses.
            proc.terminate()
            proc.wait(timeout=5)
            # Test a cold start after expiry. tests/pause.py covers resuming.
            proc = start_server(tmp_path / "expiry", DD_SCRIPTW_IDLE_MS="250", DD_SCRIPTW_PAUSE_MS="0",
                                DD_PUBLIC_SCHEME="https", DD_WS_WAKE_TIMEOUT_MS="2000", DD_DRAIN_TIMEOUT_MS="1200")
            wait_ready(proc)
            changing.write_text("""
let n = 0;
export default {
  async fetch(req) {
    // Caught exceptions leave an allocator slab behind. A completed
    // request must still be reusable until the idle deadline.
    try { throw new Error("caught"); } catch {}
    if (req.url.endsWith("/pause")) await new Promise(resolve => setTimeout(resolve, 350));
    return new Response(String(++n));
  }
};
""")
            run_cli(args.cli, priv_url, admin_token, ["deploy", "idle", str(changing), "--scriptw", "--public"])
            idle_host = {"Host": "idle.example.com"}
            assert http_req(pub_port, "GET", "/", idle_host)[2] == b"1"
            assert http_req(pub_port, "GET", "/pause", idle_host)[2] == b"2"
            assert http_req(pub_port, "GET", "/", idle_host)[2] == b"3"
            time.sleep(0.4)
            assert http_req(pub_port, "GET", "/", idle_host)[2] == b"1"

            # Exercise the Scriptw bridge with independent SQLite
            # connections. The second server must also report a failed restore
            # until a replacement has actually been published.
            counter = tmp_path / "counter.js"
            counter.write_text("""
export default { async fetch(req, env) {
  const memory = env.ROOMS.get("lobby");
  if (req.url.endsWith("/offline")) {
    let calls = 0, failures = 0;
    for (const op of ["read", "atomic"]) {
      try { await memory[op](tx => { tx.get("n"); ++calls; }); }
      catch (e) { if (e.message === "Memory operation failed") ++failures; }
    }
    return new Response(calls + "/" + failures);
  }
  if (req.url.endsWith("/read")) {
    return new Response(String(await memory.read(tx => tx.get("n") ?? 0)));
  }
  try {
    const n = await memory.atomic(tx => {
      const next = (tx.get("n") ?? 0) + 1;
      // Widen the window for both processes to read the same revision.
      for (let i = 0; i < 50000; ++i) {}
      tx.put("n", next);
      return next;
    });
    return new Response(String(n));
  } catch (e) {
    if (e.name !== "MemoryConflictError") throw e;
    return new Response("conflict", { status: 409 });
  }
}};
""")
            run_cli(args.cli, priv_url, admin_token, [
                "deploy", "counter", str(counter), "--public", "--memory-binding", "ROOMS"])
            # Make the unopened shard unavailable. A failed read must never
            # return a fabricated value to the callback.
            host = {"Host": "counter.example.com"}
            blocked = tmp_path / "expiry" / "state"
            prepared = blocked.rename(tmp_path / "prepared-state")
            blocked.touch(exist_ok=False)
            try:
                assert http_req(pub_port, "GET", "/offline", host)[2] == b"0/2"
            finally:
                blocked.unlink()
                prepared.rename(blocked)
            assert http_req(pub_port, "GET", "/read", host)[2] == b"0"

            startup = tmp_path / "startup.js"
            deploy_startup = ["deploy", "startup", str(startup), "--public"]
            startup.write_text('export default { fetch() { return new Response("ok"); } }')
            run_cli(args.cli, priv_url, admin_token, deploy_startup)
            # Compile the faulty module and verify why it fails. A rejected
            # deployment must leave the live worker alone.
            faulty = 'throw new Error("offline");\n' + startup.read_text()
            startup.write_text(faulty)
            rejected = run_cli(args.cli, priv_url, admin_token, deploy_startup, expect_ok=False)
            assert rejected.returncode and json.loads(rejected.stdout)["error"] == "Error: offline", rejected
            startup_host = {"Host": "startup.example.com"}
            assert http_req(pub_port, "GET", "/", startup_host)[::2] == (200, b"ok")
            # Use the store's native save path to stage the rejected module
            # for the next boot, independent of how long compilation took.
            subprocess.run([ROOT / "out/dd_restore_fixture"], cwd=tmp_path, check=True)
            public2, private2 = free_port(), free_port()
            peer = start_server(tmp_path / "expiry", public2, private2)
            try:
                wait_ready(peer, port=private2, expected=503)
                auth = {"Authorization": f"Bearer {admin_token}"}
                for port in (public2, private2):
                    st, _, body = http_req(port, "GET", "/readyz")
                    report = json.loads(body)
                    assert st == 503 and not report["ready"] and not report["worker_restoration_ready"], report
                    assert report["restore_failure_count"] == 1, report
                assert http_req(public2, "GET", "/healthz")[0] == 200
                status = json.loads(http_req(private2, "GET", "/v1/admin/status", auth)[2])
                assert not status["ready"] and status["restoration_failures"] == ["startup"], status
                assert b"\ndd_ready 0\n" in http_req(private2, "GET", "/metrics", auth)[2]
                startup.write_text('export default { fetch() { return new Response("fixed"); } }')
                run_cli(args.cli, f"http://127.0.0.1:{private2}", admin_token, deploy_startup)
                assert http_req(public2, "GET", "/", startup_host)[::2] == (200, b"fixed")
                st, _, body = http_req(private2, "GET", "/readyz")
                assert st == 200 and json.loads(body)["restore_failure_count"] == 0, body

                assert http_req(public2, "GET", "/read", host)[2] == b"0"
                start = threading.Barrier(2)

                def increment(port):
                    start.wait(timeout=5)
                    st, _, body = http_req(port, "POST", "/", host)
                    if st == 409 and body == b"conflict":
                        st, _, body = http_req(port, "POST", "/", host)
                    assert st == 200, (st, body)
                    return int(body)

                with ThreadPoolExecutor(2) as pool:
                    assert sorted(pool.map(increment, [pub_port, public2])) == [1, 2]
                for port in (pub_port, public2):
                    assert http_req(port, "GET", "/read", host)[2] == b"2"
            finally:
                peer.terminate()
                peer.wait(timeout=5)
            check_worker_runtime(args.cli, tmp_path, priv_url, admin_token, pub_port, origin_port)
            print("PASS 10/10: deployment lifecycle, admin controls, restart and module cache eviction")
            print("\nALL 10 E2E SUITES PASSED!")
        except Exception:
            log_f.flush()
            log_f.seek(0)
            sys.stderr.write("\n--- dd_server stderr/stdout ---\n" + log_f.read() + "\n---\n")
            raise
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            log_f.close()


if __name__ == "__main__":
    main()
