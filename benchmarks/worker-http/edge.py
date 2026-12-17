"""Measure one deployed worker per fresh Linux process, optionally paired with workerd."""
import argparse
from contextlib import closing, contextmanager
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time

from run import EXPECTED, WORKER, port, process_tree_pss_kib

WARMUP = 10
PAUSE = 0.003


def framework_chunks(source):
    # Both servers must receive the private modules from the same Vite build.
    config = json.loads(source.with_name("dd.deploy.json").read_text())
    for module in config.get("server_modules", []):
        path = Path(module["path"])
        if (module["type"] != "ESModule" or module["file"] != str(path)
                or path.parts[:1] != ("server-modules",) or ".." in path.parts):
            raise ValueError(f"Expected a generated Vite server chunk, got {module}")
        yield str(path), (source.parent / path).resolve()


def configure_workerd(work, source, stateful, rsc, chunks=()):
    work = Path(work)
    shutil.copyfile(source, work / "worker.js")
    modules = ["worker.js"]
    for name, file in chunks:
        (work / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file, work / name)
        modules.append(name)
    storage = ""
    if stateful:
        (work / "state").mkdir()
        modules.insert(0, "workerd-store.js")
        shutil.copy(WORKER.with_name("workerd-store.js"), work)
        storage = """
            durableObjectNamespaces = [(className = "Storefront", uniqueKey = "bench", enableSql = true)],
            durableObjectStorage = (localDisk = "data"),
            bindings = [(name = "SITES", durableObjectNamespace = (className = "Storefront"))],
        """
    if rsc:
        modules.append("workerd-context.js")
        shutil.copy(WORKER.with_name("workerd-context.js"), work)
        shim = work / "workerd-store.js"
        shim.write_text('import "./workerd-context.js";\n' + shim.read_text())
    entries = ", ".join(f'(name = {json.dumps(name)}, esModule = embed {json.dumps(name)})' for name in modules)
    disk = ', (name = "data", disk = (path = "state", writable = true))' if stateful else ''
    flags = 'compatibilityFlags = ["nodejs_als"],' if rsc else ''
    (work / "config.capnp").write_text(f"""
        using W = import "/workerd/workerd.capnp";
        const config :W.Config = (
          services = [(name = "edge", worker = (
            compatibilityDate = "2026-01-01", {flags}
            {storage}
            modules = [{entries}]
          )){disk}],
          sockets = [(name = "http", http = (), service = "edge")]
        );
    """)


@contextmanager
def server(work, env, workerd=None, paired=False, *, binary=Path("out/dd_server")):
    public, private = port(), port()
    while private == public:
        private = port()
    addr = f"127.0.0.1:{public}"
    if workerd:
        command = [workerd.resolve(), "serve", "config.capnp", "--socket-addr=http=" + addr]
    else:
        command = [binary.resolve(), "--bind-public-addr", addr,
                   "--bind-private-addr", f"127.0.0.1:{private}", "--public-base-domain", "example.com"]
    start = time.perf_counter_ns()
    proc = subprocess.Popen(command, cwd=work, env=env, stdout=subprocess.DEVNULL)
    try:
        while True:
            if proc.poll() is not None or time.perf_counter_ns() - start > 60e9:
                raise RuntimeError(f"{command[0]} failed to become ready")
            try:
                if paired:
                    with socket.create_connection(("127.0.0.1", public), timeout=5):
                        break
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


def expected_body(runtime, route, count):
    if route.startswith("/projects/"):
        markers = [b"Runtime valley print", b"Timer tick"]
        if route.endswith(".rsc"):
            markers.extend([b"Edge Goods RSC", f'"data-stm-count":{count},'.encode()])
        else:
            markers.extend([f'data-stm-count="{count}"'.encode(), b"</html>"])
            if runtime == "react-router-rsc":
                markers.append(b"__FLIGHT_DATA")
        return markers
    return {"/products/42": b"/products/42", "/json": EXPECTED["/json"],
            "/read": b"a" * 32, "/increment": str(count).encode(),
            "/api/cart": b"No prints selected"}[route]


def fetch(client, path, headers, expected):
    client.request("GET", path, headers=headers)
    response = client.getresponse()
    body = response.read()
    if path.startswith("/projects/"):
        valid = all(part in body for part in expected)
        media = "text/x-component" if path.endswith(".rsc") else "text/html"
        valid = valid and response.getheader("content-type", "").split(";")[0] == media
    else:
        valid = expected in body if path == "/api/cart" else expected == body
    if response.status != 200 or not valid:
        raise ValueError(f"{path}: HTTP {response.status}, {body[:160]!r}")
    return response, len(body)


def check_session(response, headers, route, i):
    if route == "/api/cart" or route.startswith("/projects/"):
        if response.getheader("x-memory-count") != str(i):
            raise ValueError("unexpected storefront counter")
        if i == 1:
            cookie = response.getheader("set-cookie", "")
            if not cookie.startswith("dd_storefront_session="):
                raise ValueError("missing storefront session")
            headers["Cookie"] = cookie.split(";", 1)[0]


def measure(args, work, runtime, route, source, bindings, workerd=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    flags = list(bindings)
    chunks = []
    compiled = runtime.startswith("scriptw ")
    if compiled:
        runtime = runtime.removeprefix("scriptw ")
        chunks = list(framework_chunks(source))
        for name, file in chunks:
            flags.extend(["--server-module", f"ESModule:{name}={file}"])
    if runtime == "scriptw" or compiled:
        env["DD_SCRIPTW_NATIVE"] = "required"
        flags.append("--scriptw")
    headers = {"Host": "edge.example.com"}
    # Deploy and seed outside the timed process. Restart with the same database.
    if workerd:
        configure_workerd(work, source, bool(bindings), runtime == "react-router-rsc", chunks)
    if not workerd or route in ("/read", "/increment"):
        with server(work, env, workerd, bool(args.workerd)) as (client, private, _, _):
            if not workerd:
                subprocess.run([Path("out/dd").resolve(), "--server", f"http://127.0.0.1:{private}",
                                "deploy", "edge", source.resolve(), "--public", *flags],
                               check=True, env=env, cwd=work, stdout=subprocess.DEVNULL, timeout=60)
            if route == "/read":
                fetch(client, "/a", headers, b"a" * 32)
            if route == "/increment":
                for i in range(12):
                    fetch(client, f"/seed/{i}", headers, b"ok")

    samples = []
    sizes = []
    with server(work, env, workerd, bool(args.workerd)) as (client, _, pid, start):
        # Linux process CPU clock includes all threads in this server, excluding the client.
        cpu_clock = (~pid << 3) | 2
        for index in range(1 + WARMUP + args.requests):
            i = index + 1
            headers["X-Request-ID"] = str(i)
            check = expected_body(runtime, route, i)
            if i > 1:
                time.sleep(PAUSE)
            if args.workerd and index == WARMUP + 1:
                cpu_start = time.clock_gettime_ns(cpu_clock)
            before = time.perf_counter_ns()
            response, size = fetch(client, route, headers, check)
            end = time.perf_counter_ns()
            check_session(response, headers, route, i)
            if i == 1:
                first_ms = (end - before) / 1e6
                restart_ms = (end - start) / 1e6
            elif index > WARMUP:
                sizes.append(size)
                samples.append((end - before) / 1e3)
        if args.workerd:
            cpu_us = (time.clock_gettime_ns(cpu_clock) - cpu_start) / (1000 * len(samples))
        client.close()
        time.sleep(0.25)
        pss = process_tree_pss_kib(pid) / 1024
    result = dict(restart_ms=restart_ms, first_ms=first_ms, warm_p50_us=statistics.median(samples),
                  warm_p95_us=sorted(samples)[math.ceil(0.95 * len(samples)) - 1], pss_mib=pss)
    if route.startswith("/projects/"):
        result["response_bytes"] = statistics.median(sizes)
    if args.workerd:
        result["cpu_us_per_request"] = cpu_us
    return result


def workloads(args):
    bindings = ["--memory-binding", "EXAMPLE_MEMORY", "--kv-binding", "STORE_DB"]
    if args.frameworks:
        product = "/projects/runtime"
        router = Path("examples/vite-react-router/dist/vite-react-router/worker.js")
        rsc = Path("examples/vite-react-router-rsc/dist/vite-react-router-rsc/worker.js")
        solid = WORKER.parent / "solid/dist/worker.js"
        def framework(name, source):
            path = source.with_name("dd.deploy.json")
            if path.exists() and json.loads(path.read_text())["config"].get("runtime") == "scriptw":
                return "scriptw " + name
            return name
        router_name = framework("react-router", router)
        rsc_name = framework("react-router-rsc", rsc)
        return [
            ("solid", product, solid, bindings),
            (router_name, product, router, bindings),
            (rsc_name, product, rsc, bindings),
            (rsc_name, product + ".rsc", rsc, bindings),
        ]
    cases = [(runtime, *case) for runtime in ("default", "scriptw") for case in [
        ("/products/42", Path("examples/router.js"), []),
        ("/json", WORKER, []),
        ("/read", WORKER.with_name("kv.js"), ["--kv-binding", "STORE"]),
        ("/increment", WORKER.with_name("memory.js"), ["--memory-binding", "EXAMPLE_MEMORY"]),
    ]]
    if args.hono_worker:
        cases.append(("scriptw", "/api/cart", args.hono_worker, bindings))
    return cases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--workerd", type=Path, help="pair each case with this local workerd binary")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--hono-worker", type=Path)
    group.add_argument("--frameworks", action="store_true", help="run only the product page workers")
    args = parser.parse_args()
    if min(args.rounds, args.requests) < 1:
        parser.error("counts must be positive")
    cases = workloads(args)
    results = {}
    for i in range(args.rounds):
        offset = i % len(cases)
        for case in cases[offset:] + cases[:offset]:
            engines = [None, args.workerd] if args.workerd else [None]
            if i % 2:
                engines.reverse()
            for engine in engines:
                prefix = ("workerd " if engine else "dd ") if args.workerd else ""
                runtime, route = case[:2]
                if engine:
                    runtime = runtime.removeprefix("scriptw ")
                name = prefix + runtime + " " + route
                with tempfile.TemporaryDirectory(dir="out") as work:
                    row = measure(args, work, *case, workerd=engine)
                print(i + 1, name, row, file=sys.stderr, flush=True)
                results.setdefault(name, []).append(row)
    medians = {name: {key: statistics.median(row[key] for row in rows) for key in rows[0]}
               for name, rows in results.items()}
    report = {"requests": args.requests, "medians": medians, "rounds": results}
    if args.workerd:
        report["workerd"] = subprocess.check_output([args.workerd.resolve(), "--version"],
                                                     text=True, stderr=subprocess.STDOUT).strip()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
