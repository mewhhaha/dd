"""Checked durable Memory throughput for one object, one shard, and many shards."""
import argparse
from contextlib import closing, ExitStack
from hashlib import sha256
import http.client
import json
import math
from pathlib import Path
from statistics import median
import tempfile
import time

import edge


def shard(key):
    parts = (b"edge", b"EXAMPLE_MEMORY", key.encode())
    return sha256(b"".join(len(p).to_bytes(8, "big") + p for p in parts)).digest()[0] % 32


def keys(n, mode):
    if mode == "hot":
        return ["0"] * n
    result = []
    i = 0
    while len(result) < n:
        if shard(str(i)) == (0 if mode == "shared" else len(result) % 32):
            result.append(str(i))
        i += 1
    return result


def metrics(port, env):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as admin:
        admin.request("GET", "/metrics", headers={"Authorization": "Bearer " + env["DD_PRIVATE_TOKEN"]})
        return {k: int(v) for k, v in (line.split() for line in admin.getresponse().read().decode().splitlines()
                                       if line.startswith("dd_memory_"))}


def run(binary, clients, waves, slots):
    with tempfile.TemporaryDirectory(dir="out") as tmp, ExitStack() as stack:
        root = Path(tmp)
        env, headers = edge.prepare(binary, root, "memory", "/group", Path(__file__).with_name("memory-groups.js"),
                                    ["--memory-binding", "EXAMPLE_MEMORY"])
        if slots:
            env["DD_SCRIPTW_SLOTS"] = str(slots)
        first, admin, _, _ = stack.enter_context(edge.server(root, env, paired=True, binary=binary))
        conns = [first] + [stack.enter_context(closing(http.client.HTTPConnection(
            first.host, first.port, timeout=30))) for _ in range(clients - 1)]
        values = {}

        def wave(names, write):
            for conn, key in zip(conns, names):
                conn.request("POST" if write else "GET", "/group", headers={**headers, "X-Key": key})
            observed = {}
            for conn, key in zip(conns, names):
                response = conn.getresponse()
                body = response.read()
                if response.status != 200 or not body.startswith((key + ":").encode()):
                    raise ValueError((response.status, key, body[:160]))
                observed.setdefault(key, []).append(int(body.split(b":")[1]))
            for key, counts in observed.items():
                base = values.get(key, 0)
                want = list(range(base + 1, base + 1 + len(counts))) if write else [base] * len(counts)
                if sorted(counts) != want:
                    raise ValueError((key, counts, want))
                values[key] = want[-1]

        result = {}
        for mode in ("hot", "shared", "spread"):
            names = keys(clients, mode)
            for write in (True, False):
                for _ in range(4):
                    wave(names, write)
                before = metrics(admin, env)
                samples = []
                for _ in range(waves):
                    start = time.perf_counter_ns()
                    wave(names, write)
                    samples.append((time.perf_counter_ns() - start) / 1e6)
                after = metrics(admin, env)
                wave(names, False)
                result[mode + (" write" if write else " read")] = dict(
                    wave_ms=median(samples), p95_ms=sorted(samples)[math.ceil(waves * 0.95) - 1],
                    rps=clients * waves * 1000 / sum(samples),
                    **{k: v if k == "dd_memory_largest_commit" else v - before[k]
                       for k, v in after.items() if k != "dd_memory_pending"})
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--slots", type=int, choices=range(8, 129), metavar="8..128")
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--waves", type=int, default=32)
    args = parser.parse_args()
    if min(args.clients, args.rounds, args.waves) <= 0:
        parser.error("clients, rounds and waves must be positive")
    if args.baseline and args.rounds % 2:
        parser.error("use an even round count when comparing two builds")
    builds = {"candidate": args.server}
    if args.baseline:
        builds["baseline"] = args.baseline
    results = {k: [] for k in builds}
    for i in range(args.rounds):
        for name in (builds if i % 2 else reversed(builds)):
            results[name].append(run(builds[name], args.clients, args.waves, args.slots))
    hashes = {name: sha256(binary.read_bytes()).hexdigest() for name, binary in builds.items()}
    print(json.dumps(dict(clients=args.clients, slots=args.slots, waves=args.waves,
                          sha256=hashes, results=results), indent=2))


if __name__ == "__main__":
    main()
