"""Measure checked, sequential storage reads on native DD and standalone Goose on Linux."""
import argparse
from contextlib import closing, contextmanager, ExitStack
import hashlib
import http.client
import itertools
import json
import math
import os
from pathlib import Path
import platform
import secrets
import signal
import statistics
import subprocess
import sys
import tempfile
import time

from run import port, thread_runtime_ns

WORKER = Path(__file__).with_suffix(".js").read_bytes()
CASES = {"plain": ["plain"], "hot": ["a"], "large": ["large"],
         "alternating": ["a", "b"], "same-shard": ["a", "72"], "memory": ["memory"]}
EXPECTED = {key: key.encode().ljust(32, b".") for key in ("a", "b", "72")}
EXPECTED.update(seed=b"ok", large=b"x"*8192, plain=EXPECTED["a"], memory=EXPECTED["a"])
COUNTERS = ("kv_bridge_reads", "kv_selects", "kv_reply_bytes", "local_kv_reads",
            "local_memory_reads", "memory_point_hits", "reused_results")


def cpu(pid):
    # The standalone supervisor forks workers. A parent-only CPU clock
    # would omit guest execution and SQLite. Take snapshots outside timing.
    tasks = {}
    pending = [pid]
    while pending:
        process = pending.pop()
        tasks.update(thread_runtime_ns(process))
        for children in Path(f"/proc/{process}/task").glob("*/children"):
            pending.extend(map(int, children.read_text().split()))
    return tasks


@contextmanager
def serve(binary, standalone, memo):
    public, private = port(), port()
    while public == private:
        private = port()
    token = secrets.token_hex(24)
    args = [binary.resolve()]
    env = {"DD_SCRIPTW_MEMO": str(int(memo))}
    if standalone:
        args += ["--allow-files", ".", "--allow-env", "DD_SCRIPTW_MEMO", "--", "--data-dir="]
    args += ["--bind-public-addr", f"127.0.0.1:{public}", "--bind-private-addr", f"127.0.0.1:{private}",
             "--private-token", token, "--public-base-domain", "example.com"]

    def admin(path, body=None):
        with closing(http.client.HTTPConnection("127.0.0.1", private, timeout=30)) as conn:
            conn.request("GET" if body is None else "POST", path, body,
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            reply = conn.getresponse()
            data = reply.read()
            if reply.status != 200:
                raise RuntimeError((path, reply.status, data[:256]))
            return data

    def counters():
        metrics = dict(row.split() for row in admin("/metrics").decode().splitlines()
                       if row.startswith("dd_scriptw_"))
        missing = [key for key in COUNTERS if "dd_scriptw_" + key not in metrics]
        if missing:
            raise RuntimeError(f"Rebuild {binary} with the storage counters. Missing {missing}")
        return {key: int(metrics["dd_scriptw_" + key]) for key in COUNTERS}

    ids = itertools.count()

    def fetch(key):
        client.request("GET", "/" + key, headers={"Host": "store.example.com", "X-Request-ID": str(next(ids))})
        res = client.getresponse()
        body = res.read()
        if res.status != 200 or body != EXPECTED[key] or res.will_close:
            raise RuntimeError((key, res.status, body[:100], res.will_close))

    with tempfile.TemporaryDirectory() as root, tempfile.TemporaryFile() as log, \
            closing(http.client.HTTPConnection("127.0.0.1", public, timeout=15)) as client:
        proc = subprocess.Popen(args, cwd=root, env=env, stdout=log, stderr=log, start_new_session=True)
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    admin("/readyz")
                    break
                except ConnectionRefusedError:
                    if proc.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(.025)
            admin("/v1/deploy", json.dumps(dict(name="store", source=WORKER.decode(), assets=[],
                  server_modules=[], temporary=False, config=dict(runtime="scriptw", public=True,
                  bindings=[dict(type="kv", binding="STORE"), dict(type="memory", binding="M")]))).encode())
            fetch("seed")
            yield proc.pid, fetch, counters
        except Exception:
            log.seek(0)
            print(log.read()[-1024:].decode(errors="replace").replace(token, "***"), file=sys.stderr)
            raise
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def measure(server, case, args):
    pid, fetch, counters = server
    keys = itertools.cycle(CASES[case])
    for _ in range(args.warmup):
        fetch(next(keys))
    before = counters()
    start = cpu(pid)
    times = []
    for _ in range(args.requests):
        t = time.perf_counter_ns()
        fetch(next(keys))
        times.append(time.perf_counter_ns() - t)
    end = cpu(pid)
    delta = {key: n - before[key] for key, n in counters().items()}
    if delta["reused_results"] or min(delta.values()) < 0:
        raise RuntimeError(f"Unexpected result cache hit or counter reset: {delta}")
    if args.no_memo and (delta["local_kv_reads"] or delta["memory_point_hits"]):
        raise RuntimeError(f"Observed cache hits with memoization disabled: {delta}")
    if end.keys() != start.keys():
        raise RuntimeError("Server task set changed during measurement. Increase --warmup or shorten the batch.")
    used = sum(end.values()) - sum(start.values())
    if used <= 0:
        raise RuntimeError("Need Linux per-task schedstat accounting")
    times.sort()
    percentiles = {f"p{q}_us": round(times[math.ceil(q*len(times)/100)-1]/1000, 2) for q in (50, 95, 99)}
    return {**percentiles, "cpu_us": round(used/args.requests/1000, 2), **delta}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--goose", type=Path, default=Path("out/dd_server_goose"))
    parser.add_argument("--before", type=Path, help="Additional standalone binary for paired comparisons")
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--warmup", type=int, default=50)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--no-memo", action="store_true")
    args = parser.parse_args()
    if min(args.requests, args.warmup, args.rounds) < 1:
        parser.error("requests, rounds and warmup must be positive")
    binaries = {"native": args.native, "goose": args.goose}
    if args.before:
        binaries["before"] = args.before
    hashes = {k: hashlib.sha256(v.read_bytes()).hexdigest() for k, v in binaries.items()}
    processor = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                      if line.startswith("model name")), platform.machine())
    samples = {}
    with ExitStack() as stack:
        servers = {name: stack.enter_context(serve(path, name != "native", not args.no_memo))
                   for name, path in binaries.items()}
        for i in range(args.rounds):
            order = list(servers)
            offset = i % len(order)
            for case in args.cases:
                for name in order[offset:] + order[:offset]:
                    row = measure(servers[name], case, args)
                    key = f"{name} {case}"
                    samples.setdefault(key, []).append(row)
                    print(f"{i+1} {key}  p50 {row['p50_us']} µs  p99 {row['p99_us']} µs  "
                          f"CPU {row['cpu_us']} µs  local {row['local_kv_reads'] + row['local_memory_reads']}  "
                          f"selects {row['kv_selects']}  KV bytes {row['kv_reply_bytes']}", file=sys.stderr)
    medians = {k: {m: statistics.median(r[m] for r in rows) for m in rows[0]} for k, rows in samples.items()}
    print(json.dumps(dict(system=platform.platform(), processor=processor, requests=args.requests, warmup=args.warmup,
          rounds=args.rounds, memo=not args.no_memo, worker_sha256=hashlib.sha256(WORKER).hexdigest(),
          binaries=hashes,
          medians=medians, samples=samples), indent=2))


if __name__ == "__main__":
    main()
