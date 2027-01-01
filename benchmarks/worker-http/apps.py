"""A host with many small shops and social sites, on dd and on workerd.

Requests favor some tenants (Zipf), so busy ones stay loaded while others
start again and again. Both servers keep the same number of tenants loaded.
Each tenant has its own source and its own stored data.
"""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import platform
import random
import re
import shutil
import statistics
import subprocess
import tempfile
import time

from churn import Client, free_port, launch, metric, stop
from run import process_tree_pss_kib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
TOKEN = "t" * 32
SHOP = {"home": 30, "product": 34, "search": 8, "view cart": 8, "add to cart": 15, "checkout": 5}
SOCIAL = {"feed": 44, "profile": 14, "read post": 18, "like": 14, "comment": 6, "publish": 4}
CONFIG = """using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (compatibilityDate = "2026-01-01", compatibilityFlags = ["experimental"],
      modules = [(name = "main.js", esModule = embed "workerd-host.js"), (name = "shop.txt", text = embed "shop.js"),
        (name = "social.txt", text = embed "social.js"), (name = "shim.txt", text = embed "workerd-shim.js")],
      durableObjectNamespaces = [(className = "Tenant", uniqueKey = "tenant", enableSql = true)],
      durableObjectStorage = (localDisk = "state"),
      bindings = [(name = "LOADER", workerLoader = (id = "apps")), (name = "LIVE", text = "%d"),
        (name = "TENANTS", durableObjectNamespace = (className = "Tenant"))])),
    (name = "state", disk = (path = "state", writable = true))],
  sockets = [(name = "http", http = (), service = "main")]);
"""


def message(host, method, path, body=None, session="guest"):
    head = f"{method} {path} HTTP/1.1\r\nHost: {host}.example.com\r\nCookie: theme=dark; sid={session}\r\n"
    data = json.dumps(body).encode() if body is not None else b""
    if method == "POST":
        head += f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n"
    return head.encode() + b"\r\n" + data


def operation(host, name, rng):
    """Return a request and the text its answer must contain."""
    session, item, person = f"s{rng.randrange(200)}", rng.randrange(120), rng.randrange(40)
    post = rng.randrange(1, 200)
    get = lambda path, check: (message(host, "GET", path, session=session), check)
    send = lambda path, body, check: (message(host, "POST", path, body, session), check)
    return {
        "home": lambda: get("/", b"New arrivals"),
        "product": lambda: get(f"/product/{item}", f"No. {item}<".encode()),
        "search": lambda: get("/search?q=harbor+mug", b'"count":'),
        "view cart": lambda: get("/cart", b"<h1>Cart</h1>"),
        "add to cart": lambda: send("/cart", {"product": item, "quantity": 1 + item % 3}, b'"subtotal":'),
        "checkout": lambda: send("/checkout", {}, b'"order":'),
        "feed": lambda: get(f"/feed/{person}", b"<article"),
        "profile": lambda: get(f"/u/user{person}", f"Person {person}<".encode()),
        "read post": lambda: get(f"/post/{post}", f'id="p{post}"'.encode()),
        "like": lambda: send(f"/like/{post}", {"user": person}, b'"likes":'),
        "comment": lambda: send(f"/comment/{post}", {"user": person, "text": "Lovely light, @user3! #boat <3"}, b'"comments":'),
        "publish": lambda: send("/post", {"user": person, "text": "New print today & more soon #harbor @user7"}, b'"post":'),
    }[name]()


def tenants(count):
    # Every fourth tenant is a social site.
    return [("social" if i % 4 == 3 else "shop") + str(i) for i in range(count)]


def mixed(names, count, seed):
    """Requests in a fixed random order, with popular tenants first."""
    rng = random.Random(seed)
    order = rng.sample(names, len(names))
    weights = [1 / (rank + 1) for rank in range(len(order))]
    for host in rng.choices(order, weights, k=count):
        mix = SHOP if host.startswith("shop") else SOCIAL
        yield operation(host, rng.choices(list(mix), list(mix.values()))[0], rng)


def exchange(client, request, check):
    start = time.perf_counter_ns()
    client.socket.sendall(request)
    data = b""
    while True:
        chunk = client.socket.recv(262144)
        if not chunk:
            raise RuntimeError("connection closed")
        data += chunk
        head, separator, body = data.partition(b"\r\n\r\n")
        if separator:
            size = re.search(rb"(?i)content-length: *(\d+)", head)
            if (len(body) >= int(size[1])) if size else body.endswith(b"0\r\n\r\n"):
                break
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if not re.match(rb"HTTP/1.1 20[01] ", data) or check not in body:
        raise RuntimeError(f"{request[:200]!r} got {data[:600]!r}")
    return elapsed, body


class Dd:
    def __init__(self, args, work):
        self.args, self.work = args, work
        self.env = {**{k: v for k, v in os.environ.items() if not k.startswith("DD_")}, "DD_PRIVATE_TOKEN": TOKEN}

    def start(self):
        self.port, self.private = free_port(), free_port()
        self.process, listen = launch([self.args.server, "--bind-public-addr", f"127.0.0.1:{self.port}",
            "--bind-private-addr", f"127.0.0.1:{self.private}", "--public-base-domain", "example.com"],
            self.port, self.work, self.env)
        return listen

    def deploy(self, names):
        for name in names:
            source = (HERE / "apps" / ("shop.js" if name.startswith("shop") else "social.js")).read_text()
            (self.work / "worker.js").write_text(source.replace("NAME", name))
            subprocess.run([self.args.cli, "--server", f"http://127.0.0.1:{self.private}", "deploy", name, "worker.js",
                            "--public", "--kv-binding", "KV", "--memory-binding", "MEMORY"],
                           cwd=self.work, env=self.env, check=True, stdout=subprocess.DEVNULL)

    def starts(self):
        return sum(metric(self.private, TOKEN, "dd_scriptw_" + name) for name in ["resumes", "wakes"])


class Workerd:
    def __init__(self, args, work):
        self.args, self.work = args, work

    def start(self):
        self.port = free_port()
        self.process, listen = launch([self.args.workerd, "serve", "config.capnp", "--experimental",
                                       f"--socket-addr=http=127.0.0.1:{self.port}"], self.port, self.work)
        return listen

    def deploy(self, names):
        pass

    def starts(self):
        with closing(Client(self.port).socket) as connection:
            connection.sendall(b"GET / HTTP/1.1\r\nHost: starts.example.com\r\nConnection: close\r\n\r\n")
            data = b""
            while chunk := connection.recv(4096):
                data += chunk
        return int(data.split(b"\r\n\r\n")[1].split(b"\r\n")[-1] or data.split(b"\r\n\r\n")[1].split(b"\r\n")[1])


def run_engine(kind, args):
    names = tenants(args.tenants)
    with tempfile.TemporaryDirectory(dir=args.dir) as temp:
        work = Path(temp)
        if kind is Workerd:
            for file in (HERE / "apps").glob("*.js"):
                shutil.copy(file, work)
            (work / "state").mkdir()
            (work / "config.capnp").write_text(CONFIG % args.live)
        engine = kind(args, work)
        engine.start()
        try:
            engine.deploy(names)
            for name in names:
                for part in range(8 if name.startswith("social") else 1):
                    exchange(Client(engine.port), message(name, "POST", f"/seed/{part}"), b"ok")
        finally:
            stop(engine.process)
        requests = list(mixed(names, args.requests, 1))
        (work / "requests.bin").write_bytes(b"".join(b"%09d" % len(r) + r for r, _ in requests))
        result = {}
        start = time.perf_counter()
        engine.start()
        try:
            client = Client(engine.port)
            exchange(client, *operation(names[0], "home", random.Random(0)))
            result["start_ms"] = round((time.perf_counter() - start) * 1e3, 2)
            # Latency without waiting for other requests.
            before, samples = engine.starts(), []
            clock = (~engine.process.pid << 3) | 2
            cpu = time.clock_gettime_ns(clock)
            for request, check in requests[:args.sequential]:
                samples.append(exchange(client, request, check)[0])
            result["cpu_us"] = round((time.clock_gettime_ns(clock) - cpu) / 1e3 / len(samples), 1)
            result["starts_per_100"] = round((engine.starts() - before) * 100 / len(samples), 1)
            samples.sort()
            for q in (50, 95, 99):
                result[f"p{q}_ms"] = round(samples[len(samples) * q // 100], 3)
            # Each operation alone, on two tenants that stay loaded.
            result["operations_ms"] = {}
            for host, mix in ((names[0], SHOP), (names[3], SOCIAL)):
                for name in mix:
                    rng = random.Random(2)
                    times = [exchange(client, *operation(host, name, rng))[0] for _ in range(60)][10:]
                    result["operations_ms"][name] = round(statistics.median(times), 3)
            # The same mixture from many connections at once.
            command = ["wrk", "-t1", f"-c{args.connections}", "--latency", "-s", str(HERE / "apps/load.lua")]
            target = [f"http://127.0.0.1:{engine.port}/", "--", str(work / "requests.bin")]
            subprocess.run([*command, "-d1", *target], check=True, stdout=subprocess.DEVNULL)
            before = engine.starts()
            out = subprocess.run([*command, f"-d{args.seconds}", *target], check=True, text=True, capture_output=True).stdout
            if "Non-2xx" in out or "Socket errors" in out:
                raise RuntimeError(f"{kind.__name__} (exit {engine.process.poll()}): {out}")
            count = int(re.search(r"(\d+) requests in", out)[1])
            result["requests_per_s"] = round(float(re.search(r"Requests/sec: +([\d.]+)", out)[1]))
            for q in (50, 99):
                value, unit = re.search(rf"{q}% +([\d.]+)(us|ms|s)", out).groups()
                result[f"loaded_p{q}_ms"] = round(float(value) * {"us": 1e-3, "ms": 1, "s": 1e3}[unit], 3)
            result["loaded_starts_per_100"] = round((engine.starts() - before) * 100 / count, 1)
            result["pss_mib"] = round(process_tree_pss_kib(engine.process.pid) / 1024, 1)
            check_orders(client, names[0], random.Random(4))
        finally:
            stop(engine.process)
    return result


def check_orders(client, host, rng):
    """One order must raise the count by one and the sold items by its lines."""
    session = "check"
    before = exchange(client, message(host, "GET", "/stats"), b"count")[1]
    exchange(client, message(host, "POST", "/checkout", {}, session), b'"order":')
    exchange(client, message(host, "POST", "/cart", {"product": 4, "quantity": 3}, session), b'"items":3')
    exchange(client, message(host, "POST", "/checkout", {}, session), b'"items":3')
    after = exchange(client, message(host, "GET", "/stats"), b"count")[1]
    read = lambda text: json.loads(re.search(rb"\{.*\}", text)[0])
    if (read(after)["count"], read(after)["sold"]) != (read(before)["count"] + 1, read(before)["sold"] + 3):
        raise RuntimeError(f"orders do not add up: {before!r} {after!r}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default=str(ROOT / "out/dd_server"))
    parser.add_argument("--cli", default=str(ROOT / "out/dd"))
    parser.add_argument("--workerd", help="native workerd executable")
    parser.add_argument("--dir", help="directory for the servers' data")
    parser.add_argument("--tenants", type=int, default=32)
    parser.add_argument("--live", type=int, default=16, help="tenants workerd keeps loaded (dd keeps up to 16 under load)")
    parser.add_argument("--requests", type=int, default=20000, help="length of the recorded mixture")
    parser.add_argument("--sequential", type=int, default=2000)
    parser.add_argument("--connections", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    for name in ["server", "cli", "workerd"]:
        if getattr(args, name):
            setattr(args, name, str(Path(getattr(args, name)).resolve()))
    engines = {"dd": Dd, **({"workerd": Workerd} if args.workerd else {})}
    rounds = []
    for i in range(args.rounds):
        order = list(engines.items())
        rounds.append({name: run_engine(kind, args) for name, kind in (order if i % 2 == 0 else order[::-1])})
    middle = lambda values: ({key: middle([v[key] for v in values]) for key in values[0]}
                             if isinstance(values[0], dict) else round(statistics.median(values), 3))
    result = {"machine": platform.machine(), "cpus": os.cpu_count(), "tenants": args.tenants, "live": args.live,
              "connections": args.connections, "medians": {name: middle([r[name] for r in rounds]) for name in engines}, "rounds": rounds}
    if args.workerd:
        result["workerd_version"] = subprocess.check_output([args.workerd, "--version"], text=True).strip()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
