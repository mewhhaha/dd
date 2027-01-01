"""Raise the load on each storage operation until the server stops keeping up.

One worker (load.js) has a route per operation. wrk repeats an operation from
1, 8, 64, 256 and 1,024 connections, each sending its next request when
the last one is answered. The highest rate is the most the server can do. The
client shares the CPUs. Before and after the load the answers are checked, and
every acknowledged Memory update must be in the stored counters.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import random
import re
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

from apps import Dd, exchange, message
from churn import Client, free_port, launch, stop
from run import process_tree_pss_kib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
KEYS, OBJECTS = 10000, 1000
LEVELS = [1, 8, 64, 256, 1024]
FILLER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ543210" * 32


def name(i):
    return f"k:{i // 100:03}:{i:05}"


def get(path):
    return message("site", "GET", path)


def body(method, path, text):
    return f"{method} {path} HTTP/1.1\r\nHost: site.example.com\r\nContent-Type: text/plain\r\nContent-Length: {len(text)}\r\n\r\n{text}".encode()


def put(i):
    return body("POST", f"/kv/put/{i}", f"{name(i)}|1|{FILLER}")


# name: one request for a random number generator, and a text its answer must contain
OPERATIONS = {
    "no storage": lambda r: (get("/plain"), b"hello"),
    "KV read, one key": lambda r: (get("/kv/get/7"), b"k:000:00007|"),
    "KV read, 10,000 keys": lambda r: (lambda i: (get(f"/kv/get/{i}"), name(i).encode() + b"|"))(r.randrange(KEYS)),
    "KV list, 100 keys": lambda r: (lambda i: (get(f"/kv/list/{i}"), b'"count":100'))(r.randrange(KEYS // 100)),
    "Memory read, one object": lambda r: (get("/memory/get/7"), b"k:000:00007|"),
    "Memory read, 1,000 objects": lambda r: (lambda i: (get(f"/memory/get/{i}"), name(i).encode() + b"|"))(r.randrange(OBJECTS)),
    "Cache read, 1,000 entries": lambda r: (lambda i: (get(f"/cache/get/{i}"), name(i).encode() + b"|"))(r.randrange(OBJECTS)),
    "KV write, one key": lambda r: (put(7), b"stored"),
    "KV write, 10,000 keys": lambda r: (put(r.randrange(KEYS)), b"stored"),
    "KV, 9 reads to 1 write": lambda r: OPERATIONS["KV write, 10,000 keys" if r.randrange(10) == 0 else "KV read, 10,000 keys"](r),
    "Memory update, one object": lambda r: (get("/memory/add/7"), b""),
    "Memory update, 1,000 objects": lambda r: (get(f"/memory/add/{r.randrange(OBJECTS)}"), b""),
    "Memory update, 10 items": lambda r: (get(f"/memory/ten/{r.randrange(OBJECTS)}"), b""),
    "Cache write, 1,000 entries": lambda r: (get(f"/cache/put/{r.randrange(OBJECTS)}"), b"ok"),
}
CONFIG = """using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (compatibilityDate = "2026-01-01",
      modules = [(name = "load-workerd.js", esModule = embed "load-workerd.js"), (name = "load.js", esModule = embed "load.js")],
      durableObjectNamespaces = [(className = "Site", uniqueKey = "site", enableSql = true),
        (className = "Store", uniqueKey = "store", enableSql = true)],
      durableObjectStorage = (localDisk = "state"), cacheApiOutbound = "cache",
      bindings = [(name = "SITE", durableObjectNamespace = (className = "Site")),
        (name = "STORE", durableObjectNamespace = (className = "Store")), %s
        (name = "ARRANGEMENT", text = "%s")])), %s
    (name = "cache", cache = (path = "cache")),
    (name = "state", disk = (path = "state", writable = true))], %s
  sockets = [(name = "http", http = (), service = "main")]);
"""
# workerd's KV binding sends HTTP requests to a service that stores the values.
# This is the one Miniflare, and with it `wrangler dev`, configures.
MINIFLARE = ('(name = "KV", kvNamespace = "kv"),', """
    (name = "kv", worker = (compatibilityDate = "2023-07-24",
      modules = [(name = "object-entry.worker.js", esModule = embed "object-entry.worker.js")],
      bindings = [(name = "MINIFLARE_NAMESPACE", text = "kv"),
        (name = "MINIFLARE_OBJECT", durableObjectNamespace = (className = "KVNamespaceObject", serviceName = "kv-store"))])),
    (name = "kv-store", worker = (compatibilityDate = "2023-07-24", compatibilityFlags = ["nodejs_compat", "experimental"],
      modules = [(name = "namespace.worker.js", esModule = embed "namespace.worker.js")],
      durableObjectNamespaces = [(className = "KVNamespaceObject", uniqueKey = "miniflare-KVNamespaceObject")],
      durableObjectStorage = (localDisk = "state"),
      bindings = [(name = "MINIFLARE_BLOBS", service = "state")])),""", """
  extensions = [(modules = [(name = "miniflare:shared", esModule = embed "index.worker.js")])],""")


class DdLoad(Dd):
    def prepare(self):
        self.start()
        shutil.copy(HERE / "load.js", self.work)
        subprocess.run([self.args.cli, "--server", f"http://127.0.0.1:{self.private}", "deploy", "site", "load.js",
                        "--public", "--kv-binding", "KV", "--memory-binding", "MEMORY"],
                       cwd=self.work, env=self.env, check=True, stdout=subprocess.DEVNULL)


class WorkerdLoad:
    arrangement = "one object"

    def __init__(self, args, work):
        self.args, self.work = args, work

    def prepare(self):
        for file in ["load.js", "load-workerd.js"]:
            shutil.copy(HERE / file, self.work)
        (self.work / "config.capnp").write_text(self.config())
        (self.work / "state").mkdir()
        (self.work / "cache").mkdir()
        self.start()

    def config(self):
        return CONFIG % ("", self.arrangement, "", "")

    def start(self):
        self.port = free_port()
        self.process, _ = launch([self.args.workerd, "serve", "--experimental", "config.capnp", f"--socket-addr=http=127.0.0.1:{self.port}"],
                                 self.port, self.work)


class WorkerdObjects(WorkerdLoad):
    arrangement = "an object each"


class WorkerdBinding(WorkerdLoad):
    arrangement = "KV binding"

    def config(self):
        for file in ["kv/namespace.worker.js", "shared/object-entry.worker.js", "shared/index.worker.js"]:
            shutil.copy(Path(self.args.miniflare) / "dist/src/workers" / file, self.work)
        binding, services, extensions = MINIFLARE
        return CONFIG % (binding, self.arrangement, services, extensions)


ENGINES = {"dd": DdLoad, "workerd, one object": WorkerdLoad, "workerd, an object each": WorkerdObjects,
           "workerd, KV binding": WorkerdBinding}


def milliseconds(text):
    value, unit = re.match(r"([\d.]+)(us|ms|s|m)", text).groups()
    return round(float(value) * {"us": 1e-3, "ms": 1, "s": 1e3, "m": 6e4}[unit], 3)


def wrk(engine, work, connections, seconds):
    command = ["wrk", f"-t{min(connections, 2)}", f"-c{connections}", "--latency", "--timeout", "10s", f"-d{seconds}",
               "-s", str(HERE / "apps/load.lua"), f"http://127.0.0.1:{engine.port}/", "--", str(work / "requests.bin")]
    before, cpu = resource.getrusage(resource.RUSAGE_CHILDREN), time.clock_gettime_ns((~engine.process.pid << 3) | 2)
    out = subprocess.run(command, check=True, text=True, capture_output=True).stdout
    after, cpu = resource.getrusage(resource.RUSAGE_CHILDREN), time.clock_gettime_ns((~engine.process.pid << 3) | 2) - cpu
    count = int(re.search(r"(\d+) requests in", out)[1])
    bad = re.search(r"Non-2xx or 3xx responses: (\d+)", out)
    socket = re.search(r"Socket errors: connect (\d+), read (\d+), write (\d+), timeout (\d+)", out)
    return {"requests_per_s": round(float(re.search(r"Requests/sec: +([\d.]+)", out)[1])), "requests": count,
            "failed": (int(bad[1]) if bad else 0) + (sum(map(int, socket.groups())) if socket else 0),
            "p50_ms": milliseconds(re.search(r"50% +(\S+)", out)[1]), "p99_ms": milliseconds(re.search(r"99% +(\S+)", out)[1]),
            "cpu_us": round(cpu / 1e3 / max(count, 1), 1),
            "client_cores": round((after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime) / seconds, 2)}


def counters(engine):
    client = Client(engine.port)
    return sum(int(exchange(client, get(f"/memory/count/{i}"), b"")[1]) for i in range(OBJECTS))


def run(kind, names, args):
    result = {}
    with tempfile.TemporaryDirectory(dir=args.dir) as temp:
        work = Path(temp)
        engine = kind(args, work)
        engine.prepare()
        try:
            client = Client(engine.port)
            for i in range(0, KEYS, 100):
                exchange(client, get(f"/kv/seed/{i}"), b"ok")
            for i in range(OBJECTS if kind is not WorkerdBinding else 0):
                exchange(client, get(f"/memory/seed/{i}"), b"ok")
                exchange(client, get(f"/cache/put/{i}"), b"ok")
            for operation in names:
                rng = random.Random(1)
                requests = [OPERATIONS[operation](rng) for _ in range(20000)]
                (work / "requests.bin").write_bytes(b"".join(b"%09d" % len(r) + r for r, _ in requests))
                counted = operation in ("Memory update, one object", "Memory update, 1,000 objects")
                stored = counters(engine) if counted else 0
                for request in requests[:100]:
                    exchange(client, *request)
                levels, acknowledged = {}, 200
                for connections in args.connections:
                    warm = wrk(engine, work, connections, 1)
                    acknowledged += warm["requests"] - warm["failed"]
                    levels[connections] = wrk(engine, work, connections, args.seconds)
                    acknowledged += levels[connections]["requests"] - levels[connections]["failed"]
                    levels[connections]["pss_mib"] = round(process_tree_pss_kib(engine.process.pid) / 1024, 1)
                client = Client(engine.port)
                for request in requests[-100:]:
                    exchange(client, *request)
                result[operation] = levels
                if counted:
                    after = counters(engine)
                    if after - stored < acknowledged:
                        raise RuntimeError(f"{operation}: {acknowledged} updates acknowledged, {after - stored} stored")
                best = max(levels.values(), key=lambda level: level["requests_per_s"])
                print(f"{kind.__name__:15} {operation:30} " + " ".join(f"{v['requests_per_s']:>7}" for v in levels.values())
                      + f"  p99 {best['p99_ms']} ms  failed {sum(v['failed'] for v in levels.values())}  client {best['client_cores']}",
                      file=sys.stderr, flush=True)
        finally:
            stop(engine.process)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default=str(ROOT / "out/dd_server"))
    parser.add_argument("--cli", default=str(ROOT / "out/dd"))
    parser.add_argument("--workerd", help="native workerd executable")
    parser.add_argument("--miniflare", help="installed miniflare package, whose KV store is measured behind workerd's KV binding")
    parser.add_argument("--dir", help="directory for the servers' data")
    parser.add_argument("--engines", nargs="+", choices=ENGINES, default=list(ENGINES), metavar="NAME")
    parser.add_argument("--operations", nargs="+", choices=OPERATIONS, default=list(OPERATIONS), metavar="NAME")
    parser.add_argument("--connections", nargs="+", type=int, default=LEVELS)
    parser.add_argument("--seconds", type=int, default=2)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    for key in ["server", "cli", "workerd", "miniflare"]:
        if getattr(args, key):
            setattr(args, key, str(Path(getattr(args, key)).resolve()))
    names = [key for key in args.engines if key == "dd" or args.workerd and (key != "workerd, KV binding" or args.miniflare)]
    rounds = []
    for i in range(args.rounds):
        rounds.append({key: run(ENGINES[key], [o for o in args.operations if key != "workerd, KV binding" or o.startswith("KV")], args)
                       for key in (names if i % 2 == 0 else names[::-1])})
    middle = lambda values: ({key: middle([v[key] for v in values]) for key in values[0]}
                             if isinstance(values[0], dict) else round(statistics.median(values), 3))
    report = {"machine": platform.machine(), "cpus": os.cpu_count(), "seconds": args.seconds,
              "medians": {key: middle([r[key] for r in rounds]) for key in names}, "rounds": rounds}
    if args.workerd:
        report["workerd_version"] = subprocess.check_output([args.workerd, "--version"], text=True).strip()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
