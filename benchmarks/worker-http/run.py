"""Measure warm, sequential HTTP/1.1 requests to local worker runtimes."""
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


def thread_runtime_ns(pid):
    times = {}
    for task in (Path("/proc") / str(pid) / "task").iterdir():
        try:
            key = (task.name, (task / "comm").read_text().strip())
            times[key] = int((task / "schedstat").read_text().split()[0])
        except (FileNotFoundError, ProcessLookupError):
            pass  # The thread exited while sampling.
    return times


def request(conn, path, expected):
    conn.request("GET", path, headers={"Host": HOST})
    response = conn.getresponse()
    body = response.read()
    if response.status != 200 or body != expected:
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
    is_dd = name in ("dd", "baseline-dd")
    if is_dd:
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
                    with socket.create_connection(("127.0.0.1", admin if is_dd else public), timeout=1):
                        break
                except OSError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.1)
            if is_dd:
                cli = bins.get("baseline-cli", bins["cli"]) if name == "baseline-dd" else bins["cli"]
                subprocess.run([cli, "--server", "http://" + private, "deploy", "hello",
                                "worker.js", "--public"], cwd=work, env=env, check=True,
                               stdout=log, stderr=log, timeout=60)
            conn = http.client.HTTPConnection("127.0.0.1", public, timeout=20)
            try:
                start = time.perf_counter_ns()
                request(conn, "/text", EXPECTED["/text"])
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


def measure(conn, path, expected, count, *, warmup=50, cpu_pid=None):
    for _ in range(warmup):
        request(conn, path, expected)
    before = thread_runtime_ns(cpu_pid) if cpu_pid is not None else None
    samples = []
    batch_start = time.perf_counter_ns()
    for _ in range(count):
        start = time.perf_counter_ns()
        request(conn, path, expected)
        samples.append((time.perf_counter_ns() - start) / 1000)
    elapsed = time.perf_counter_ns() - batch_start
    samples.sort()
    result = {
        "p50_us": statistics.median(samples),
        "p95_us": samples[math.ceil(0.95 * count) - 1],
        "rps": count * 1e9 / elapsed,
    }
    if before is not None:
        by_thread = {}
        for key, end_ns in thread_runtime_ns(cpu_pid).items():
            comm = key[1]
            by_thread[comm] = by_thread.get(comm, 0) + (end_ns - before.get(key, 0)) / (count * 1000)
        result["cpu_us_per_request_by_thread"] = by_thread
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for tool in ["dd", "cli", "workerd"]:
        parser.add_argument("--" + tool, required=True)
    parser.add_argument("--celld")
    parser.add_argument("--baseline-dd", help="optional second dd server")
    parser.add_argument("--baseline-cli", help="deploy CLI for --baseline-dd (defaults to --cli)")
    parser.add_argument("--thread-cpu", action="store_true", help="sample Linux server thread CPU time")
    parser.add_argument("--warmup", type=int, default=50, help="warmup requests per route")
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", type=Path, help="write per-round measurements as JSON")
    args = parser.parse_args()
    if min(args.requests, args.rounds) < 1 or args.warmup < 0:
        parser.error("requests and rounds must be positive, and warmup must be nonnegative")
    if args.baseline_cli and not args.baseline_dd:
        parser.error("--baseline-cli requires --baseline-dd")
    bins = {}
    for tool in ["dd", "cli", "workerd", "celld", "baseline-dd", "baseline-cli"]:
        value = getattr(args, tool.replace("-", "_"))
        if value is None:
            continue
        exe = shutil.which(value)
        if not exe:
            parser.error(f"{tool} binary not found")
        bins[tool] = str(Path(exe).resolve())
    results = {name: [] for name in ("dd", "workerd", "celld", "baseline-dd") if name in bins}
    for i in range(args.rounds):
        order = list(results)
        start = i % len(order)
        for name in order[start:] + order[:start]:
            with tempfile.TemporaryDirectory() as tmp, serve(name, bins, Path(tmp)) as server:
                conn, first_us, pid = server
                sample = {"first_us": first_us, "routes": {}}
                for path, expected in EXPECTED.items():
                    route = measure(conn, path, expected, args.requests, warmup=args.warmup,
                                    cpu_pid=pid if args.thread_cpu else None)
                    sample["routes"][path] = route
                    print(f"round {i+1} {name} {path}: {route['p50_us']:.1f} / {route['p95_us']:.1f} µs", flush=True)
                conn.close()
                time.sleep(0.25)
                sample["idle_pss_kib"] = process_tree_pss_kib(pid)
                if name in ("dd", "baseline-dd"):
                    # Sample the Rust-only handler after the comparable worker and memory measurements.
                    health = measure(conn, "/healthz", b'{"ok":true}', args.requests, warmup=args.warmup)
                    sample["health_p50_us"] = health["p50_us"]
                results[name].append(sample)
    for name, rounds in results.items():
        first = statistics.median(r["first_us"] for r in rounds)
        idle = statistics.median(r["idle_pss_kib"] for r in rounds) / 1024
        print(f"{name} first {first:.1f} µs, idle {idle:.1f} MiB PSS")
        for path in EXPECTED:
            p50, p95, rps = (statistics.median(r["routes"][path][k] for r in rounds)
                             for k in ("p50_us", "p95_us", "rps"))
            print(f"{name} {path}: p50 {p50:.1f} µs, p95 {p95:.1f} µs, {rps:.0f} req/s")
    if args.output:
        payload = {"requests_per_route_per_round": args.requests,
                   "warmup_requests_per_route": args.warmup, "rounds_by_runtime": results}
        args.output.write_text(json.dumps(payload, indent=2) + "\n")


if __name__ == "__main__":
    main()
