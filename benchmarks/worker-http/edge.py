"""Measure one deployed worker per fresh dd process on Linux."""
import argparse
from contextlib import closing, contextmanager
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import sys
import tempfile
import time

from run import EXPECTED, WORKER, port, process_tree_pss_kib

WARMUP = 10
PAUSE = 0.003


@contextmanager
def server(work, env):
    public, private = port(), port()
    while private == public:
        private = port()
    command = [Path("out/dd_server").resolve(), "--bind-public-addr", f"127.0.0.1:{public}",
               "--bind-private-addr", f"127.0.0.1:{private}", "--public-base-domain", "example.com"]
    start = time.perf_counter_ns()
    proc = subprocess.Popen(command, cwd=work, env=env, stdout=subprocess.DEVNULL)
    try:
        while True:
            if proc.poll() is not None or time.perf_counter_ns() - start > 60e9:
                raise RuntimeError("dd failed to become ready")
            try:
                with closing(http.client.HTTPConnection("127.0.0.1", private, timeout=5)) as probe:
                    probe.request("GET", "/readyz")
                    response = probe.getresponse()
                    response.read()
                    if response.status == 200:
                        break
            except ConnectionRefusedError:
                pass
            time.sleep(0.001)
        with closing(http.client.HTTPConnection("127.0.0.1", public, timeout=30)) as client:
            yield client, private, proc.pid, start
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def fetch(client, path, headers, expected):
    client.request("GET", path, headers=headers)
    response = client.getresponse()
    body = response.read()
    valid = expected in body if path == "/api/cart" else expected == body
    if response.status != 200 or not valid:
        raise ValueError(f"{path}: HTTP {response.status}, {body[:160]!r}")
    return response


def measure(args, work, runtime, route, source, bindings):
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    flags = list(bindings)
    if runtime == "scriptw":
        env["DD_SCRIPTW_NATIVE"] = "required"
        flags.append("--scriptw")
    headers = {"Host": "edge.example.com"}
    # Deploy and seed outside the timed process. Restart with the same database.
    with server(work, env) as (client, private, _, _):
        subprocess.run([Path("out/dd").resolve(), "--server", f"http://127.0.0.1:{private}",
                        "deploy", "edge", source.resolve(), "--public", *flags],
                       check=True, env=env, cwd=work, stdout=subprocess.DEVNULL, timeout=60)
        if route == "/read":
            fetch(client, "/a", headers, b"a" * 32)
        if route == "/increment":
            for i in range(12):
                fetch(client, f"/seed/{i}", headers, b"ok")

    expected = {"/products/42": b"/products/42", "/json": EXPECTED["/json"],
                "/read": b"a" * 32, "/api/cart": b"No prints selected"}
    samples = []
    with server(work, env) as (client, _, pid, start):
        for index in range(1 + WARMUP + args.requests):
            i = index + 1
            headers["X-Request-ID"] = str(i)
            check = expected.get(route, str(i).encode())
            if i > 1:
                time.sleep(PAUSE)
            before = time.perf_counter_ns()
            response = fetch(client, route, headers, check)
            end = time.perf_counter_ns()
            if route == "/api/cart":
                if response.getheader("x-memory-count") != str(i):
                    raise ValueError("unexpected cart counter")
                if i == 1:
                    cookie = response.getheader("set-cookie", "")
                    if not cookie.startswith("dd_storefront_session="):
                        raise ValueError("missing cart session")
                    headers["Cookie"] = cookie.split(";", 1)[0]
            if i == 1:
                first_ms = (end - before) / 1e6
                restart_ms = (end - start) / 1e6
            elif index > WARMUP:
                samples.append((end - before) / 1e3)
        client.close()
        time.sleep(0.25)
        pss = process_tree_pss_kib(pid) / 1024
    return dict(restart_ms=restart_ms, first_ms=first_ms, warm_p50_us=statistics.median(samples),
                warm_p95_us=sorted(samples)[math.ceil(0.95 * len(samples)) - 1], pss_mib=pss)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--hono-worker", type=Path)
    args = parser.parse_args()
    if min(args.rounds, args.requests) < 1:
        parser.error("counts must be positive")
    cases = [(runtime, *case) for runtime in ("default", "scriptw") for case in [
        ("/products/42", Path("examples/router.js"), []),
        ("/json", WORKER, []),
        ("/read", WORKER.with_name("kv.js"), ["--kv-binding", "STORE"]),
        ("/increment", WORKER.with_name("memory.js"), ["--memory-binding", "EXAMPLE_MEMORY"]),
    ]]
    if args.hono_worker:
        cases.append(("scriptw", "/api/cart", args.hono_worker,
                      ["--memory-binding", "EXAMPLE_MEMORY", "--kv-binding", "STORE_DB"]))
    results = {}
    for i in range(args.rounds):
        offset = i % len(cases)
        for case in cases[offset:] + cases[:offset]:
            name = " ".join(case[:2])
            with tempfile.TemporaryDirectory(dir="out") as work:
                row = measure(args, work, *case)
            print(i + 1, name, row, file=sys.stderr, flush=True)
            results.setdefault(name, []).append(row)
    medians = {name: {key: statistics.median(row[key] for row in rows) for key in rows[0]}
               for name, rows in results.items()}
    print(json.dumps({"requests": args.requests, "medians": medians, "rounds": results}, indent=2))


if __name__ == "__main__":
    main()
