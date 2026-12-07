"""Measure multi-worker scaling, POST, service bindings, and I/O concurrency: dd vs workerd."""
import argparse
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WORKER_BASIC = r"""
const ROWS = JSON.stringify(Array.from({ length: 128 }, (_, i) => ({ id: i, keep: (i & 1) === 0 })));
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/text") return new Response("hello world");
    if (url.pathname === "/json") {
      const rows = JSON.parse(ROWS);
      let count = 0, sum = 0;
      for (let i = 0; i < rows.length; i++) {
        if (rows[i].keep) { count++; sum += rows[i].id; }
      }
      return Response.json({ count, sum });
    }
    if (url.pathname === "/echo") {
      const data = await request.json();
      return Response.json({ ok: true, id: data.id, n: data.items.length });
    }
    return new Response("not found", { status: 404 });
  }
};
"""

WORKER_SVC_BACKEND = r"""
export default {
  fetch(request) {
    return new Response("backend:" + new URL(request.url).pathname);
  }
};
"""

WORKER_SVC_FRONT = r"""
export default {
  async fetch(request, env) {
    const r = await env.BACKEND.fetch("https://backend/ping");
    const txt = await r.text();
    return new Response("front->" + txt);
  }
};
"""


def make_tenant_worker(idx: int) -> str:
    return f"""
const TABLE = new Map();
for (let i = 0; i < 400; i++) {{
  TABLE.set("k" + i, {{ idx: {idx}, v: i * 3, s: "worker-{idx}-" + i }});
}}
export default {{
  fetch(request) {{
    const url = new URL(request.url);
    const hit = TABLE.get(url.searchParams.get("k") || "k10");
    return Response.json({{ w: {idx}, v: hit ? hit.v : -1 }});
  }}
}};
"""


def make_io_worker(origin_port: int) -> str:
    return f"""
export default {{
  async fetch() {{
    const res = await fetch("http://127.0.0.1:{origin_port}/item");
    const txt = await res.text();
    return new Response(txt);
  }}
}};
"""


def pick_ports(n: int) -> list[int]:
    socks = []
    ports = []
    try:
        for _ in range(n):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            socks.append(s)
    finally:
        for s in socks:
            s.close()
    return ports


def wait_tcp(port: int, proc=None, timeout: float = 60.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited early ({proc.returncode})")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.01)
    raise TimeoutError(f"port {port} did not open within {timeout}s")


def process_tree_stats(pid: int) -> dict:
    pending = [pid]
    visited = set()
    total_pss = 0
    total_threads = 0
    while pending:
        cur = pending.pop()
        if cur in visited:
            continue
        visited.add(cur)
        root = Path("/proc") / str(cur)
        try:
            for line in (root / "smaps_rollup").read_text().splitlines():
                if line.startswith("Pss:"):
                    total_pss += int(line.split()[1])
                    break
            tasks = list((root / "task").iterdir())
            total_threads += len(tasks)
            for t in tasks:
                try:
                    pending.extend(map(int, (t / "children").read_text().split()))
                except FileNotFoundError:
                    pass
        except (ProcessLookupError, FileNotFoundError):
            pass
    return {"pss_mib": round(total_pss / 1024.0, 2), "threads": total_threads}


def stop_proc(proc):
    if proc.poll() is None:
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()


def start_origin_server(delay_ms: int = 15):
    body = b'{"origin":"ok"}'
    raw_resp = (
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\n".encode()
        + b"Connection: keep-alive\r\n\r\n"
        + body
    )

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def setup(self):
            super().setup()
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        def log_message(self, format, *args):
            pass
        def do_GET(self):
            if delay_ms > 0:
                time.sleep(delay_ms / 1000.0)
            self.wfile.write(raw_resp)
            self.wfile.flush()

    class OriginHTTPServer(ThreadingHTTPServer):
        request_queue_size = 128

    srv = OriginHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port


def deploy_dd(priv_port: int, token: str, name: str, source: str, config: dict):
    body = json.dumps({"name": name, "source": source, "config": config}).encode()
    conn = http.client.HTTPConnection("127.0.0.1", priv_port, timeout=60)
    conn.request(
        "POST",
        "/v1/deploy",
        body=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        },
    )
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    if resp.status not in (200, 201):
        raise RuntimeError(f"dd deploy {name} failed: {resp.status} {data!r}")


def bench_seq(port: int, host: str, method: str, path: str, body=None, headers=None, warmup=80, count=800):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    conn.connect()
    conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    hdrs = {"Host": host}
    if headers:
        hdrs.update(headers)
    for _ in range(warmup):
        conn.request(method, path, body=body, headers=hdrs)
        r = conn.getresponse()
        r.read()
        if r.status != 200:
            raise RuntimeError(f"warmup {method} {host}{path} -> {r.status}")
    lats = []
    t_start = time.perf_counter()
    for _ in range(count):
        t0 = time.perf_counter()
        conn.request(method, path, body=body, headers=hdrs)
        r = conn.getresponse()
        data = r.read()
        t1 = time.perf_counter()
        if r.status != 200:
            raise RuntimeError(f"{method} {host}{path} -> {r.status} {data!r}")
        lats.append((t1 - t0) * 1e6)
    elapsed = time.perf_counter() - t_start
    conn.close()
    lats.sort()
    return {
        "p50_us": round(lats[len(lats) // 2], 1),
        "p95_us": round(lats[int(len(lats) * 0.95)], 1),
        "rps": round(count / elapsed, 1),
    }


def bench_concurrent(targets: list[tuple[int, str]], method: str, path: str, body=None, headers=None, clients=8, reqs_per_client=200):
    """targets is a list of (port, host) pairs. Reuses one persistent connection per distinct port per client."""
    def run_client(cid: int):
        conns = {}
        lats = []
        n = len(targets)
        try:
            for i in range(reqs_per_client):
                port, host = targets[(cid * 7 + i) % n]
                conn = conns.get(port)
                if conn is None:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
                    conn.connect()
                    conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    conns[port] = conn
                hdrs = {"Host": host}
                if headers:
                    hdrs.update(headers)
                t0 = time.perf_counter()
                conn.request(method, path, body=body, headers=hdrs)
                r = conn.getresponse()
                data = r.read()
                t1 = time.perf_counter()
                if r.status != 200:
                    raise RuntimeError(f"{method} {host}{path} -> {r.status} {data!r}")
                lats.append((t1 - t0) * 1e6)
        finally:
            for c in conns.values():
                c.close()
        return lats

    t_start = time.perf_counter()
    all_lats = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as ex:
        for f in [ex.submit(run_client, c) for c in range(clients)]:
            all_lats.extend(f.result())
    elapsed = time.perf_counter() - t_start
    all_lats.sort()
    return {
        "p50_us": round(all_lats[len(all_lats) // 2], 1),
        "p95_us": round(all_lats[int(len(all_lats) * 0.95)], 1),
        "p99_us": round(all_lats[int(len(all_lats) * 0.99)], 1),
        "rps": round(len(all_lats) / elapsed, 1),
        "elapsed_ms": round(elapsed * 1000.0, 1),
    }


def run_dd_round(dd_bin: str, origin_port: int, n_workers: int) -> dict:
    res = {}
    post_body = json.dumps({"id": 42, "items": [1, 2, 3, 4, 5, 6, 7, 8]}).encode()

    # 1. Single-worker POST + Service binding + I/O egress
    with tempfile.TemporaryDirectory(prefix="dd-sw-1-") as tmp:
        pub, priv = pick_ports(2)
        token = secrets.token_hex(16)
        env = {**os.environ, "DD_PRIVATE_TOKEN": token, "PUBLIC_BASE_DOMAIN": "dd.local"}
        with (Path(tmp) / "server.log").open("w+") as log:
            proc = subprocess.Popen(
                [dd_bin, "--bind-public-addr", f"127.0.0.1:{pub}", "--bind-private-addr", f"127.0.0.1:{priv}"],
                cwd=tmp, env=env, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                wait_tcp(priv, proc=proc)
                deploy_dd(priv, token, "hello", WORKER_BASIC, {"public": True})
                deploy_dd(priv, token, "backend", WORKER_SVC_BACKEND, {"public": False})
                deploy_dd(
                    priv, token, "front", WORKER_SVC_FRONT,
                    {"public": True, "bindings": [{"type": "service", "binding": "BACKEND", "service": "backend"}]},
                )
                deploy_dd(
                    priv, token, "io", make_io_worker(origin_port),
                    {"public": True, "egress_allow_hosts": [f"private:127.0.0.1:{origin_port}"]},
                )
                res["post_echo_seq"] = bench_seq(pub, "hello.dd.local", "POST", "/echo", body=post_body, headers={"Content-Type": "application/json"})
                res["post_echo_c8"] = bench_concurrent([(pub, "hello.dd.local")], "POST", "/echo", body=post_body, headers={"Content-Type": "application/json"}, clients=8, reqs_per_client=250)
                res["svc_binding_seq"] = bench_seq(pub, "front.dd.local", "GET", "/go", warmup=50, count=500)
                res["svc_binding_c8"] = bench_concurrent([(pub, "front.dd.local")], "GET", "/go", clients=8, reqs_per_client=150)
                bench_seq(pub, "io.dd.local", "GET", "/", warmup=2, count=4)
                res["io_egress_c32"] = bench_concurrent([(pub, "io.dd.local")], "GET", "/", clients=32, reqs_per_client=10)
            finally:
                stop_proc(proc)

    # 2. 48 distinct workers (multi-tenant c=8 + active/idle PSS)
    with tempfile.TemporaryDirectory(prefix="dd-sw-48-") as tmp:
        pub, priv = pick_ports(2)
        token = secrets.token_hex(16)
        env = {**os.environ, "DD_PRIVATE_TOKEN": token, "PUBLIC_BASE_DOMAIN": "dd.local"}
        with (Path(tmp) / "server.log").open("w+") as log:
            proc = subprocess.Popen(
                [dd_bin, "--bind-public-addr", f"127.0.0.1:{pub}", "--bind-private-addr", f"127.0.0.1:{priv}"],
                cwd=tmp, env=env, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                wait_tcp(priv, proc=proc)
                targets = []
                for i in range(n_workers):
                    name = f"w{i:03d}"
                    deploy_dd(priv, token, name, make_tenant_worker(i), {"public": True})
                    targets.append((pub, f"{name}.dd.local"))
                # Warm all 48 workers once
                bench_concurrent(targets, "GET", "/?k=k42", clients=8, reqs_per_client=8)
                multi = bench_concurrent(targets, "GET", "/?k=k42", clients=8, reqs_per_client=80)
                active = process_tree_stats(proc.pid)
                time.sleep(0.5)
                idle = process_tree_stats(proc.pid)
                res["multi_48_c8"] = {
                    **multi,
                    "active_pss_mib": active["pss_mib"],
                    "idle_pss_mib": idle["pss_mib"],
                    "threads": idle["threads"],
                }
            finally:
                stop_proc(proc)

    return res


def run_workerd_round(workerd_bin: str, origin_port: int, n_workers: int) -> dict:
    res = {}
    post_body = json.dumps({"id": 42, "items": [1, 2, 3, 4, 5, 6, 7, 8]}).encode()

    # 1. Single-worker POST + Service binding + I/O egress
    with tempfile.TemporaryDirectory(prefix="wd-sw-1-") as tmp:
        p = Path(tmp)
        (p / "basic.js").write_text(WORKER_BASIC)
        (p / "backend.js").write_text(WORKER_SVC_BACKEND)
        (p / "front.js").write_text(WORKER_SVC_FRONT)
        (p / "io.js").write_text(make_io_worker(origin_port))
        p_basic, p_front, p_io = pick_ports(3)
        (p / "config.capnp").write_text(f'''using W = import "/workerd/workerd.capnp";
const config :W.Config = (
  services = [
    (name = "internet", network = (allow = ["public", "private"])),
    (name = "hello", worker = (
      compatibilityDate = "2026-01-01",
      modules = [(name = "basic.js", esModule = embed "basic.js")],
    )),
    (name = "backend", worker = (
      compatibilityDate = "2026-01-01",
      modules = [(name = "backend.js", esModule = embed "backend.js")],
    )),
    (name = "front", worker = (
      compatibilityDate = "2026-01-01",
      modules = [(name = "front.js", esModule = embed "front.js")],
      bindings = [(name = "BACKEND", service = "backend")],
    )),
    (name = "io", worker = (
      compatibilityDate = "2026-01-01",
      modules = [(name = "io.js", esModule = embed "io.js")],
      globalOutbound = "internet",
    )),
  ],
  sockets = [
    (name = "basic_http", address = "127.0.0.1:{p_basic}", http = (), service = "hello"),
    (name = "front_http", address = "127.0.0.1:{p_front}", http = (), service = "front"),
    (name = "io_http", address = "127.0.0.1:{p_io}", http = (), service = "io"),
  ],
);
''')
        with (p / "server.log").open("w+") as log:
            proc = subprocess.Popen(
                [workerd_bin, "serve", "config.capnp"],
                cwd=tmp, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                wait_tcp(p_basic, proc=proc)
                res["post_echo_seq"] = bench_seq(p_basic, "hello.dd.local", "POST", "/echo", body=post_body, headers={"Content-Type": "application/json"})
                res["post_echo_c8"] = bench_concurrent([(p_basic, "hello.dd.local")], "POST", "/echo", body=post_body, headers={"Content-Type": "application/json"}, clients=8, reqs_per_client=250)
                res["svc_binding_seq"] = bench_seq(p_front, "front.dd.local", "GET", "/go", warmup=50, count=500)
                res["svc_binding_c8"] = bench_concurrent([(p_front, "front.dd.local")], "GET", "/go", clients=8, reqs_per_client=150)
                bench_seq(p_io, "io.dd.local", "GET", "/", warmup=2, count=4)
                res["io_egress_c32"] = bench_concurrent([(p_io, "io.dd.local")], "GET", "/", clients=32, reqs_per_client=10)
            finally:
                stop_proc(proc)

    # 2. 48 distinct workers (multi-tenant c=8 + active/idle PSS)
    with tempfile.TemporaryDirectory(prefix="wd-sw-48-") as tmp:
        p = Path(tmp)
        ports = pick_ports(n_workers)
        services = []
        sockets_cfg = []
        targets = []
        for i in range(n_workers):
            name = f"w{i:03d}"
            (p / f"{name}.js").write_text(make_tenant_worker(i))
            services.append(
                f'    (name = "{name}", worker = (compatibilityDate = "2026-01-01", modules = [(name = "{name}.js", esModule = embed "{name}.js")]))'
            )
            sockets_cfg.append(
                f'    (name = "s{i}", address = "127.0.0.1:{ports[i]}", http = (), service = "{name}")'
            )
            targets.append((ports[i], f"{name}.dd.local"))
        (p / "config.capnp").write_text(
            'using W = import "/workerd/workerd.capnp";\n'
            'const config :W.Config = (\n'
            '  services = [\n' + ",\n".join(services) + "\n  ],\n"
            '  sockets = [\n' + ",\n".join(sockets_cfg) + "\n  ],\n"
            ');\n'
        )
        with (p / "server.log").open("w+") as log:
            proc = subprocess.Popen(
                [workerd_bin, "serve", "config.capnp"],
                cwd=tmp, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                wait_tcp(ports[-1], proc=proc)
                # Warm all 48 workers once
                bench_concurrent(targets, "GET", "/?k=k42", clients=8, reqs_per_client=8)
                multi = bench_concurrent(targets, "GET", "/?k=k42", clients=8, reqs_per_client=80)
                active = process_tree_stats(proc.pid)
                time.sleep(0.5)
                idle = process_tree_stats(proc.pid)
                res["multi_48_c8"] = {
                    **multi,
                    "active_pss_mib": active["pss_mib"],
                    "idle_pss_mib": idle["pss_mib"],
                    "threads": idle["threads"],
                }
            finally:
                stop_proc(proc)

    return res


def med_tree(items):
    first = items[0]
    if isinstance(first, dict):
        return {k: med_tree([x[k] for x in items]) for k in first}
    if isinstance(first, (int, float)):
        return round(statistics.median(items), 2)
    return first


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dd", required=True)
    ap.add_argument("--workerd", required=True)
    ap.add_argument("--workers", type=int, default=48)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    srv, origin_port = start_origin_server(delay_ms=15)
    rounds = {"dd": [], "workerd": []}
    try:
        order = ["dd", "workerd"]
        for r in range(args.rounds):
            seq = order if r % 2 == 0 else list(reversed(order))
            for name in seq:
                print(f"round {r + 1} {name}...", flush=True)
                if name == "dd":
                    rounds["dd"].append(run_dd_round(args.dd, origin_port, args.workers))
                else:
                    rounds["workerd"].append(run_workerd_round(args.workerd, origin_port, args.workers))
    finally:
        srv.shutdown()

    medians = {k: med_tree(v) for k, v in rounds.items()}
    payload = {
        "rounds": args.rounds,
        "workers": args.workers,
        "medians": medians,
        "rounds_by_runtime": rounds,
    }
    args.output.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(medians, indent=2))


if __name__ == "__main__":
    main()
