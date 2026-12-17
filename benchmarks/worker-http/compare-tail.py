"""Interleave warm framework requests across two dd builds on the same host."""
import argparse
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import tempfile
import time

import edge


def compare(case, binaries, requests):
    runtime, route, source, bindings = case
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    samples = {name: [] for name in binaries}
    # Restart both servers with their own databases, then reverse launch order.
    for order in (list(binaries), list(reversed(binaries))):
        with ExitStack() as stack:
            clients = {}
            for name in order:
                work = stack.enter_context(tempfile.TemporaryDirectory(dir="out"))
                binary = binaries[name]
                with edge.server(work, env, binary=binary) as (_, private, _, _):
                    subprocess.run([Path("out/dd").resolve(), "--server", f"http://127.0.0.1:{private}",
                                    "deploy", "edge", source.resolve(), "--public", *bindings],
                                   check=True, env=env, cwd=work, stdout=subprocess.DEVNULL, timeout=60)
                client, _, _, _ = stack.enter_context(edge.server(work, env, binary=binary))
                clients[name] = client, {"Host": "edge.example.com"}

            for i in range(1, 2 + edge.WARMUP + requests):
                expected = edge.expected_body(runtime, route, i)
                for name in (order if i % 2 else reversed(order)):
                    client, headers = clients[name]
                    headers["X-Request-ID"] = str(i)
                    time.sleep(edge.PAUSE)
                    start = time.perf_counter_ns()
                    response, _ = edge.fetch(client, route, headers, expected)
                    elapsed = time.perf_counter_ns() - start
                    edge.check_session(response, headers, route, i)
                    if i > edge.WARMUP + 1:
                        samples[name].append(elapsed / 1e6)
    return {name: summarize(values) for name, values in samples.items()}


def summarize(values):
    values.sort()
    n = len(values)
    return dict(requests=n, p50_ms=statistics.median(values),
                p95_ms=values[math.ceil(0.95 * n) - 1], p99_ms=values[math.ceil(0.99 * n) - 1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--requests", type=int, default=400, help="timed requests per build per pass")
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("requests must be positive")
    binaries = {"before": args.before, "after": args.after}
    cases = edge.workloads(argparse.Namespace(frameworks=True))
    print(json.dumps({" ".join(case[:2]): compare(case, binaries, args.requests)
                      for case in cases}, indent=2))


if __name__ == "__main__":
    main()
