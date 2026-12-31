"""Requests per second of the README workloads from several connections.

edge.py waits between requests, so its latency includes waking an idle CPU.
Here wrk keeps every connection busy. The client shares the CPUs.
"""
import argparse
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

import edge


def measure(args, workerd, runtime, route, source, bindings):
    with tempfile.TemporaryDirectory(dir="out") as work:
        env, headers = edge.prepare(args.server, work, runtime, route, source, bindings, workerd, True)
        with edge.server(work, env, workerd, True, binary=args.server) as (client, _, pid, _):
            response, _ = edge.fetch(client, route, headers, edge.expected_body(runtime, route, 1))
            cookie = response.getheader("set-cookie")
            sent = ["-H", "Host: edge.example.com"] + (["-H", "Cookie: " + cookie.split(";")[0]] if cookie else [])
            command = ["wrk", "-t1", f"-c{args.connections}", "--latency", *sent, f"http://{client.host}:{client.port}{route}"]
            subprocess.run([*command, "-d2"], check=True, stdout=subprocess.DEVNULL)
            clock = (~pid << 3) | 2
            cpu = time.clock_gettime_ns(clock)
            out = subprocess.run([*command, f"-d{args.seconds}"], check=True, text=True, capture_output=True).stdout
            cpu = time.clock_gettime_ns(clock) - cpu
    if "Non-2xx" in out or "Socket errors" in out:
        raise RuntimeError(out)
    count = int(re.search(r"(\d+) requests in", out)[1])
    return {"requests_per_s": float(re.search(r"Requests/sec: +([\d.]+)", out)[1]), "cpu_us": cpu / 1e3 / count}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--workerd", type=Path, required=True)
    parser.add_argument("--hono-worker", type=Path, required=True)
    parser.add_argument("--connections", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    cases = [case for frameworks in (False, True)
             for case in edge.workloads(argparse.Namespace(frameworks=frameworks, hono_worker=args.hono_worker))]
    rounds = {}
    for i in range(args.rounds):
        for case in cases:
            engines = [("dd", None), ("workerd", args.workerd)]
            for name, workerd in engines if i % 2 == 0 else engines[::-1]:
                rounds.setdefault(f"{name} {case[0]} {case[1]}", []).append(measure(args, workerd, *case))
    medians = {name: {key: round(median(run[key] for run in runs), 1) for key in runs[0]} for name, runs in rounds.items()}
    print(json.dumps({"connections": args.connections, "seconds": args.seconds, "medians": medians, "rounds": rounds}, indent=2))


if __name__ == "__main__":
    main()
