"""Measure warm, sequential HTTP/1.1 requests to three local worker runtimes."""
import argparse
from contextlib import contextmanager
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import tempfile
import time

WORKER = Path(__file__).with_name("worker.js").resolve()
HOST = "hello.example.com"
EXPECTED = {"/text": b"hello", "/json": b'{"count":128,"total":2709}'}


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def process_tree_pss_kib(pid):
    """Linux proportional resident memory, including child processes."""
    pending = [pid]
    visited = set()
    total = 0
    while pending:
        current = pending.pop()
        if current in visited:
            continue
        visited.add(current)
        root = Path("/proc") / str(current)
        try:
            for line in (root / "smaps_rollup").read_text().splitlines():
                if line.startswith("Pss:"):
                    total += int(line.split()[1])
                    break
            for children in (root / "task").glob("*/children"):
                try:
                    pending.extend(map(int, children.read_text().split()))
                except FileNotFoundError:
                    pass  # A helper thread finished while sampling.
        except ProcessLookupError:
            pass
        except FileNotFoundError:
            if current == pid:
                raise
    return total


def request(conn, path):
    conn.request("GET", path, headers={"Host": HOST})
    response = conn.getresponse()
    body = response.read()
    if response.status != 200 or body != EXPECTED[path]:
        raise ValueError(f"{path}: HTTP {response.status}, {body[:180]!r}")


@contextmanager
def serve(name, bins, work):
    public, admin = port(), port()
    while admin == public:
        admin = port()
    addr = f"127.0.0.1:{public}"
    private = f"127.0.0.1:{admin}"
    env = {**os.environ, "DD_PRIVATE_TOKEN": secrets.token_hex(24), "PUBLIC_BASE_DOMAIN": "example.com"}
    shutil.copy(WORKER, work / "worker.js")
    if name == "dd":
        argv = [bins[name], "--bind-public-addr", addr, "--bind-private-addr", private]
    elif name == "workerd":
        (work / "config.capnp").write_text('using W = import "/workerd/workerd.capnp";\n'
          'const config :W.Config = (services = [(name = "hello", worker = ('
          'compatibilityDate = "2026-01-01", modules = [(name = "worker.js", esModule = embed "worker.js")]))],'
          f'sockets = [(name = "http", address = "{addr}", http = (), service = "hello")]);\n')
        argv = [bins[name], "serve", "config.capnp"]
    else:
        (work / "wrangler.jsonc").write_text(json.dumps({"name": "hello", "main": "worker.js",
                                                        "compatibility_date": "2026-01-01"}))
        argv = [bins[name], "dev", ".", "--no-watch", "--host", "127.0.0.1", "--port", str(public)]
    with (work / "server.log").open("w+") as log:
        proc = subprocess.Popen(argv, cwd=work, env=env, stdout=log, stderr=log, start_new_session=True)
        try:
            deadline = time.monotonic() + 90
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"{name} exited with {proc.returncode}")
                try:
                    with socket.create_connection(("127.0.0.1", admin if name == "dd" else public), timeout=1):
                        break
                except OSError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.1)
            if name == "dd":
                subprocess.run([bins["cli"], "--server", "http://" + private, "deploy", "hello",
                                "worker.js", "--public"], cwd=work, env=env, check=True,
                               stdout=log, stderr=log, timeout=60)
            conn = http.client.HTTPConnection("127.0.0.1", public, timeout=20)
            try:
                start = time.perf_counter_ns()
                request(conn, "/text")
                first_us = (time.perf_counter_ns() - start) / 1000
                yield conn, first_us, proc.pid
            finally:
                conn.close()
        except Exception:
            log.seek(0)
            print(log.read()[-2000:], flush=True)
            raise
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def measure(conn, path, count):
    for _ in range(50):
        request(conn, path)
    samples = []
    batch_start = time.perf_counter_ns()
    for _ in range(count):
        start = time.perf_counter_ns()
        request(conn, path)
        samples.append((time.perf_counter_ns() - start) / 1000)
    elapsed = time.perf_counter_ns() - batch_start
    samples.sort()
    return [statistics.median(samples), samples[math.ceil(0.95 * count) - 1], count * 1e9 / elapsed]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for tool in ["dd", "cli", "workerd", "celld"]:
        parser.add_argument("--" + tool, required=True)
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if min(args.requests, args.rounds) < 1:
        parser.error("requests and rounds must be positive")
    bins = {}
    for tool in ["dd", "cli", "workerd", "celld"]:
        exe = shutil.which(getattr(args, tool))
        if not exe:
            parser.error(f"{tool} binary not found")
        bins[tool] = str(Path(exe).resolve())
    results = {name: {path: [] for path in EXPECTED} for name in ("dd", "workerd", "celld")}
    first_results = {name: [] for name in results}
    memory_results = {name: [] for name in results}
    for i in range(args.rounds):
        order = list(results)
        for name in order[i % 3:] + order[:i % 3]:
            with tempfile.TemporaryDirectory() as tmp, serve(name, bins, Path(tmp)) as server:
                conn, first_us, pid = server
                first_results[name].append(first_us)
                for path in EXPECTED:
                    pair = measure(conn, path, args.requests)
                    results[name][path].append(pair)
                    print(f"round {i+1} {name} {path} {pair}", flush=True)
                conn.close()
                time.sleep(0.25)
                memory_results[name].append(process_tree_pss_kib(pid))
    for name, routes in results.items():
        print(f"{name} first {statistics.median(first_results[name]):.1f} µs, "
              f"idle {statistics.median(memory_results[name]) / 1024:.1f} MiB PSS")
        for path, rounds in routes.items():
            p50, p95, rps = map(statistics.median, zip(*rounds))
            print(f"{name} {path}: p50 {p50:.1f} µs, p95 {p95:.1f} µs, {rps:.0f} req/s")


if __name__ == "__main__":
    main()
