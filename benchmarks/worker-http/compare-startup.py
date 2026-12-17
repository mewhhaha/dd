"""Alternate two dd builds on fresh copies of the same deployed workloads."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import statistics
import sys
import tempfile
import time

import edge


def shard_keys():
    # Match state_shard_index for the deployment made by edge.prepare.
    keys = {}
    for i in range(1024):
        parts = (b"edge", b"EXAMPLE_MEMORY", str(i).encode())
        data = b"".join(len(part).to_bytes(8, "big") + part for part in parts)
        keys.setdefault(hashlib.sha256(data).digest()[0] & 31, str(i))
        if len(keys) == 32:
            return list(keys.values())
    raise RuntimeError("Could not cover all state shards")


def memory_pair(work, env, binary, route, headers):
    warmup, *keys = shard_keys()
    result = {}
    for count, phase in enumerate(("first", "reopen"), 1):
        with edge.server(work, env, paired=True, binary=binary) as (client, private, _, _):
            def increment(key):
                edge.fetch(client, route, {**headers, "X-Key": key}, f"{key}:{count}".encode(), method="POST")

            # Warm the guest and the HTTP connection on a separate shard.
            increment(warmup)
            start = time.perf_counter_ns()
            for key in keys:
                increment(key)
            result[f"{phase}_ms_per_write"] = (time.perf_counter_ns() - start) / 1e6 / len(keys)
            edge.check_artifact(private, env, "memory", route)
            if len(list(work.rglob("shard-*.db"))) != 32:
                raise RuntimeError("Expected one database per shard")
    return result


def compare(case, builds, rounds, root):
    runtime, route = case[:2]
    samples = {name: [] for name, _ in builds}
    seeds = {}
    for name, binary in builds:
        # Each build verifies its own compiler identity on restore.
        seed = root / name
        seed.mkdir()
        env, headers = edge.prepare(binary, seed, *case, paired=True)
        seeds[name] = seed, env, headers

    for i in range(rounds):
        for name, binary in (builds if i % 2 == 0 else reversed(builds)):
            seed, env, headers = seeds[name]
            with tempfile.TemporaryDirectory(dir=root) as tmp:
                work = shutil.copytree(seed, Path(tmp) / "run")
                if runtime == "memory":
                    row = memory_pair(work, env, binary, route, headers)
                else:
                    row = edge.restart_pair(work, env, binary, None, runtime, route, headers.copy())
                samples[name].append(row)
    medians = {name: {key: statistics.median(row[key] for row in rows) for key in rows[0]}
               for name, rows in samples.items()}
    return {"medians": medians, "rounds": samples}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-server", required=True, type=Path)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--rounds", type=int, default=6)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--hono-worker", type=Path)
    group.add_argument("--frameworks", action="store_true")
    group.add_argument("--memory-shards", action="store_true",
                       help="Time the first durable increment per shard after guest warmup")
    args = parser.parse_args()
    if args.rounds < 2 or args.rounds % 2:
        parser.error("Use a positive even round count so each server goes first equally often")
    builds = [("baseline", args.baseline_server), ("candidate", args.server)]
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in builds}
    cases = {}
    if args.memory_shards:
        workloads = [("memory", "/group", Path(__file__).with_name("memory-groups.js"),
                      ["--memory-binding", "EXAMPLE_MEMORY"])]
        metric = "ms_per_write"
    else:
        workloads = edge.workloads(args)
        metric = "total_ms"
    for case in workloads:
        name = " ".join(case[:2])
        with tempfile.TemporaryDirectory(dir="out") as tmp:
            cases[name] = compare(case, builds, args.rounds, Path(tmp))
        for build, values in cases[name]["medians"].items():
            print(name, build, f'first {values["first_" + metric]:.2f} ms',
                  f'reopen {values["reopen_" + metric]:.2f} ms', file=sys.stderr, flush=True)
    print(json.dumps({"sha256": hashes, "cases": cases}, indent=2))


if __name__ == "__main__":
    main()
