"""Interleave warm framework requests across two dd builds and optionally workerd on Linux."""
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
    chunks = list(edge.framework_chunks(source)) if runtime in ("react-router", "react-router-rsc") else []
    flags = list(bindings)
    for name, file in chunks:
        flags.extend(["--server-module", f"ESModule:{name}={file}"])
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    samples = {name: [] for name in binaries}
    cpu_ns = dict.fromkeys(binaries, 0)
    # Restart both servers with their own databases, then reverse launch order.
    for order in (list(binaries), list(reversed(binaries))):
        with ExitStack() as stack:
            clients = {}
            for name in order:
                work = stack.enter_context(tempfile.TemporaryDirectory(dir="out"))
                binary = binaries[name]
                if name == "workerd":
                    edge.configure_workerd(work, source, bool(bindings), runtime == "react-router-rsc", chunks)
                    server = edge.server(work, env, workerd=binary, paired=True)
                else:
                    with edge.server(work, env, binary=binary) as (_, private, _, _):
                        subprocess.run([Path("out/dd").resolve(), "--server", f"http://127.0.0.1:{private}",
                                        "deploy", "edge", source.resolve(), "--public", *flags],
                                       check=True, env=env, cwd=work, stdout=subprocess.DEVNULL, timeout=60)
                    server = edge.server(work, env, binary=binary)
                client, _, pid, _ = stack.enter_context(server)
                # Process CPU clock includes every thread, excluding the client.
                clients[name] = client, {"Host": "edge.example.com"}, (~pid << 3) | 2

            for i in range(1, 2 + edge.WARMUP + requests):
                expected = edge.expected_body(runtime, route, i)
                offset = (i - 1) % len(order)
                for name in order[offset:] + order[:offset]:
                    client, headers, clock = clients[name]
                    headers["X-Request-ID"] = str(i)
                    time.sleep(edge.PAUSE)
                    cpu_start = time.clock_gettime_ns(clock)
                    start = time.perf_counter_ns()
                    response, _ = edge.fetch(client, route, headers, expected)
                    elapsed = time.perf_counter_ns() - start
                    cpu = time.clock_gettime_ns(clock) - cpu_start
                    edge.check_session(response, headers, route, i)
                    if i > edge.WARMUP + 1:
                        samples[name].append(elapsed / 1e6)
                        cpu_ns[name] += cpu
    return {name: summarize(values, cpu_ns[name]) for name, values in samples.items()}


def summarize(values, cpu_ns):
    values.sort()
    n = len(values)
    return dict(requests=n, cpu_ms=cpu_ns / n / 1e6, p50_ms=statistics.median(values),
                p95_ms=values[math.ceil(0.95 * n) - 1], p99_ms=values[math.ceil(0.99 * n) - 1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--requests", type=int, default=400, help="timed requests per build per pass")
    parser.add_argument("--dispatch", action="store_true", help="run only the property and call microbenchmark")
    parser.add_argument("--workerd", type=Path, help="include this workerd binary as a third server")
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("requests must be positive")
    binaries = {"before": args.before, "after": args.after}
    if args.workerd:
        binaries["workerd"] = args.workerd
    if args.dispatch:
        cases = [("dispatch", "/dispatch", Path(__file__).with_name("dispatch.js"), [])]
    else:
        cases = edge.workloads(argparse.Namespace(frameworks=True))
    print(json.dumps({" ".join(case[:2]): compare(case, binaries, args.requests)
                      for case in cases}, indent=2))


if __name__ == "__main__":
    main()
