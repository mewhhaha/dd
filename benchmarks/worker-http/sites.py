"""Five running web apps with realistic mixtures of requests, on dd and on workerd.

apps.py starts and stops workers. Here one app runs per server and stays
loaded: a shop, a social site, a chat API, a blog and page view analytics.
On workerd each app is an ordinary configured worker with its own
SQLite-backed Durable Object, the way the other README workloads run.
"""
import argparse
import json
from pathlib import Path
import platform
import os
import random
import re
import shutil
import statistics
import subprocess
import tempfile
import time

from apps import SHOP, SOCIAL, Dd, exchange, message, operation
from churn import Client, free_port, launch, stop
from run import process_tree_pss_kib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CHAT = {"channel": 48, "channels": 14, "send": 16, "react": 8, "mark seen": 9, "search messages": 5}
BLOG = {"article": 58, "index": 20, "rss": 8, "comment on article": 6, "preview": 6, "edit": 2}
ANALYTICS = {"events": 74, "dashboard": 20, "export": 6}
SITES = {"shop": (SHOP, 1), "social": (SOCIAL, 8), "chat": (CHAT, 1), "blog": (BLOG, 8), "analytics": (ANALYTICS, 8)}
CONFIG = """using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (compatibilityDate = "2026-01-01",
      modules = [(name = "workerd-site.js", esModule = embed "workerd-site.js"), (name = "workerd-shim.js", esModule = embed "workerd-shim.js"),
        (name = "worker.js", esModule = embed "worker.js")],
      durableObjectNamespaces = [(className = "App", uniqueKey = "app", enableSql = true)],
      durableObjectStorage = (localDisk = "state"),
      bindings = [(name = "APP", durableObjectNamespace = (className = "App"))])),
    (name = "state", disk = (path = "state", writable = true))],
  sockets = [(name = "http", http = (), service = "main")]);
"""
DRAFT = "\n\n".join(["# A new draft", "Some *early* words and a [link](/post/3) with `code`.", "- one\n- two **bold**\n- three",
                     "> a quote that spans\n> two lines", "```js\nif (a < b && c) run();\n```", "The wind came up & the paper flew away. " * 12])
AGENTS = ["Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36",
          "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/19.0 Safari/605.1.15",
          "Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0"]


def with_header(request, name, value):
    line, rest = request.split(b"\r\n", 1)
    return line + f"\r\n{name}: {value}\r\n".encode() + rest


def site_operation(name, rng, tokens):
    """Return a request and the text its answer must contain."""
    if name in SHOP or name in SOCIAL:
        return operation("site", name, rng)
    get = lambda path: message("site", "GET", path)
    send = lambda path, body: message("site", "POST", path, body)
    channel, post, place = rng.randrange(12), rng.randrange(40), rng.randrange(8)
    if name in CHAT:
        request, check = {
            "channel": lambda: (get(f"/channels/{channel}"), b'"mentions":'),
            "channels": lambda: (get("/channels"), b'"topic":'),
            "send": lambda: (send(f"/channels/{channel}/messages", {"text": f"Build {post} is green, @person-{place} please check"}), b'"message":'),
            "react": lambda: (send(f"/channels/{channel}/react", {"message": post, "emoji": ["+1", "tada", "eyes"][post % 3]}), b'"reactions":'),
            "mark seen": lambda: (send(f"/channels/{channel}/seen", {}), b'"seen":'),
            "search messages": lambda: (get(f"/channels/{channel}/search?q=the+release"), b'"found":'),
        }[name]()
        return with_header(request, "Authorization", "Bearer " + tokens[rng.randrange(len(tokens))]), check
    if name in BLOG:
        return {
            "article": lambda: (get(f"/post/{post}"), b"<blockquote>"),
            "index": lambda: (get(f"/?page={post % 4}" if post % 2 else "/?tag=paper"), b" posts</p>"),
            "rss": lambda: (get("/rss"), b"</rss>"),
            "comment on article": lambda: (send(f"/comment/{post}", {"name": f"Reader {post}", "text": "I **like** this, see [mine](/x) & more"}), b'"comments":'),
            "preview": lambda: (send("/preview", {"source": DRAFT}), b'"headings":'),
            "edit": lambda: (send(f"/edit/{post}", {"source": DRAFT * 3}), b'"revision":'),
        }[name]()
    if name == "events":
        start = 1767225600000 + rng.randrange(3600000)
        events = [{"path": f"/docs/{rng.randrange(12)}", "at": start + i * 700, "visitor": f"visitor-{rng.randrange(300)}",
                   "referrer": ["", "https://www.search.example/?q=boats", "https://news.example/item?id=4"][rng.randrange(3)],
                   "duration": rng.randrange(90)} for i in range(1 + rng.randrange(12))]
        return with_header(send(f"/events/{place}", {"events": events}), "User-Agent", rng.choice(AGENTS)), b'"accepted":'
    return get(f"/{name}/{place}"), b'"browsers":' if name == "dashboard" else b"at,views,visitors"


class DdSite(Dd):
    def deploy(self, name):
        (self.work / "worker.js").write_text((HERE / f"apps/{name}.js").read_text().replace("NAME", name))
        subprocess.run([self.args.cli, "--server", f"http://127.0.0.1:{self.private}", "deploy", "site", "worker.js",
                        "--public", "--kv-binding", "KV", "--memory-binding", "MEMORY"],
                       cwd=self.work, env=self.env, check=True, stdout=subprocess.DEVNULL)


class WorkerdSite:
    def __init__(self, args, work):
        self.args, self.work = args, work

    def prepare(self, name):
        for file in ["workerd-site.js", "workerd-shim.js"]:
            shutil.copy(HERE / "apps" / file, self.work)
        (self.work / "worker.js").write_text((HERE / f"apps/{name}.js").read_text().replace("NAME", name))
        (self.work / "config.capnp").write_text(CONFIG)
        (self.work / "state").mkdir()

    def start(self):
        self.port = free_port()
        self.process, _ = launch([self.args.workerd, "serve", "config.capnp", f"--socket-addr=http=127.0.0.1:{self.port}"],
                                 self.port, self.work)


def run_site(kind, name, args):
    mix, parts = SITES[name]
    with tempfile.TemporaryDirectory(dir=args.dir) as temp:
        work = Path(temp)
        engine = kind(args, work)
        if kind is WorkerdSite:
            engine.prepare(name)
        engine.start()
        try:
            if kind is DdSite:
                engine.deploy(name)
            client = Client(engine.port)
            for part in range(parts):
                exchange(client, message("site", "POST", f"/seed/{part}"), b"ok")
            tokens = []
            if name == "chat":
                for user in range(60):
                    body = exchange(client, message("site", "POST", "/login", {"user": user}), b'"token":')[1]
                    tokens.append(re.search(rb'"token":"([^"]+)"', body)[1].decode())
        finally:
            stop(engine.process)
        rng = random.Random(1)
        names = rng.choices(list(mix), list(mix.values()), k=args.requests)
        requests = [site_operation(op, rng, tokens) for op in names]
        (work / "requests.bin").write_bytes(b"".join(b"%09d" % len(r) + r for r, _ in requests))
        result = {}
        engine.start()
        try:
            client = Client(engine.port)
            clock = (~engine.process.pid << 3) | 2
            for request, check in requests[:200]:
                exchange(client, request, check)
            # Latency without waiting for other requests.
            samples = sorted(exchange(client, *request)[0] for request in requests[200:200 + args.sequential])
            for q in (50, 95, 99):
                result[f"p{q}_ms"] = round(samples[len(samples) * q // 100], 3)
            result["operations_ms"] = {}
            for op in mix:
                rng = random.Random(2)
                times = [exchange(client, *site_operation(op, rng, tokens))[0] for _ in range(110)][10:]
                result["operations_ms"][op] = round(statistics.median(times), 3)
            # The same mixture from many connections at once.
            command = ["wrk", "-t1", f"-c{args.connections}", "--latency", "-s", str(HERE / "apps/load.lua")]
            target = [f"http://127.0.0.1:{engine.port}/", "--", str(work / "requests.bin")]
            subprocess.run([*command, "-d2", *target], check=True, stdout=subprocess.DEVNULL)
            cpu = time.clock_gettime_ns(clock)
            out = subprocess.run([*command, f"-d{args.seconds}", *target], check=True, text=True, capture_output=True).stdout
            cpu = time.clock_gettime_ns(clock) - cpu
            if "Non-2xx" in out or "Socket errors" in out:
                raise RuntimeError(f"{kind.__name__} {name}: {out}")
            result["requests_per_s"] = round(float(re.search(r"Requests/sec: +([\d.]+)", out)[1]))
            result["cpu_us"] = round(cpu / 1e3 / int(re.search(r"(\d+) requests in", out)[1]), 1)
            value, unit = re.search(r"99% +([\d.]+)(us|ms|s)", out).groups()
            result["loaded_p99_ms"] = round(float(value) * {"us": 1e-3, "ms": 1, "s": 1e3}[unit], 3)
            result["pss_mib"] = round(process_tree_pss_kib(engine.process.pid) / 1024, 1)
        finally:
            stop(engine.process)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default=str(ROOT / "out/dd_server"))
    parser.add_argument("--cli", default=str(ROOT / "out/dd"))
    parser.add_argument("--workerd", help="native workerd executable")
    parser.add_argument("--dir", help="directory for the servers' data")
    parser.add_argument("--sites", nargs="+", choices=SITES, default=list(SITES))
    parser.add_argument("--requests", type=int, default=8000, help="length of the recorded mixture")
    parser.add_argument("--sequential", type=int, default=1000)
    parser.add_argument("--connections", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    for name in ["server", "cli", "workerd"]:
        if getattr(args, name):
            setattr(args, name, str(Path(getattr(args, name)).resolve()))
    engines = {"dd": DdSite, **({"workerd": WorkerdSite} if args.workerd else {})}
    rounds = []
    for i in range(args.rounds):
        rounds.append({})
        for site in args.sites:
            order = list(engines.items())
            for name, kind in order if i % 2 == 0 else order[::-1]:
                rounds[-1].setdefault(name, {})[site] = run_site(kind, site, args)
    middle = lambda values: ({key: middle([v[key] for v in values]) for key in values[0]}
                             if isinstance(values[0], dict) else round(statistics.median(values), 3))
    result = {"machine": platform.machine(), "cpus": os.cpu_count(), "connections": args.connections,
              "medians": {name: middle([r[name] for r in rounds]) for name in engines}, "rounds": rounds}
    if args.workerd:
        result["workerd_version"] = subprocess.check_output([args.workerd, "--version"], text=True).strip()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
