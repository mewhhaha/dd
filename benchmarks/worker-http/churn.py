"""Rotate through more workers than stay warm, on dd and on workerd's Worker Loader.

dd deploys every worker first and restarts, so each start resumes from disk.
workerd compiles a new isolate for each cold request, because it has no saved
form of a worker. The deploy time shows what dd pays once to avoid that.
"""
import argparse
import http.client
import json
import os
import platform
import socket
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKERS = {
    "json": ("export default{fetch(){return Response.json({ok:true,id:%d})}}", "/"),
    "router": ((ROOT / "examples/router.js").read_text().replace("%", "%%") + "\n// %d", "/products/42"),
}
LOADER = """import source from "source.txt";
let next = 0;
export default { async fetch(request, env) {
  const url = new URL(request.url);
  const id = request.headers.get("host") === "warm" ? "warm" : "cold-" + next++;
  const worker = env.LOADER.get(id, () => ({ compatibilityDate: "2026-01-01", mainModule: "worker.js",
    modules: { "worker.js": source + "\\n// " + id } }));
  return worker.getEntrypoint().fetch(new Request("http://worker" + url.pathname));
} }"""
CONFIG = """using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [(name = "main", worker = (compatibilityDate = "2026-01-01",
    modules = [(name = "main.js", esModule = embed "main.js"), (name = "source.txt", text = embed "source.txt")],
    bindings = [(name = "LOADER", workerLoader = (id = "churn"))]))],
  sockets = [(name = "http", http = (), service = "main")]);
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def launch(command, port, cwd, env=None):
    start = time.perf_counter_ns()
    process = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    while True:
        try:
            socket.create_connection(("127.0.0.1", port)).close()
            return process, (time.perf_counter_ns() - start) / 1e6
        except OSError:
            if process.poll() is not None:
                raise RuntimeError(f"{command[0]} exited with {process.returncode}")
            time.sleep(0.0005)


def stop(process):
    process.terminate()
    try:
        process.wait(10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class Client:
    """One keep-alive connection. http.client would add more time than a resume takes."""

    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port))
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def get(self, host, path, check):
        request = f"GET {path} HTTP/1.1\r\nHost: {host}\r\n\r\n".encode()
        start = time.perf_counter_ns()
        self.socket.sendall(request)
        data = b""
        while True:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("connection closed")
            data += chunk
            head, separator, body = data.partition(b"\r\n\r\n")
            if separator:
                fields = head.lower().split(b"content-length:")
                if len(fields) == 2 and len(body) >= int(fields[1].split(b"\r\n")[0]):
                    break
                if len(fields) == 1 and body.endswith(b"0\r\n\r\n"):
                    break
        elapsed = (time.perf_counter_ns() - start) / 1e3
        if not data.startswith(b"HTTP/1.1 200") or check not in body:
            raise RuntimeError(data[:500])
        return elapsed


def summary(samples):
    ordered = sorted(samples)
    return {"p50_us": round(statistics.median(ordered), 1),
            "p95_us": round(ordered[int(len(ordered) * 0.95)], 1), "samples": len(ordered)}


def metric(port, token, name):
    connection = http.client.HTTPConnection("127.0.0.1", port)
    connection.request("GET", "/metrics", headers={"Authorization": f"Bearer {token}"})
    for line in connection.getresponse().read().decode().splitlines():
        if line.startswith(name + " "):
            return int(line.split()[1])
    raise RuntimeError(f"missing metric {name}")


def run_dd(args, kind):
    source, path = WORKERS[kind]
    check = b'"id"' if kind == "json" else b"42"
    token = "t" * 32
    with tempfile.TemporaryDirectory() as temp:
        public, private = free_port(), free_port()
        env = {**os.environ, "DD_PRIVATE_TOKEN": token}
        command = [args.server, "--bind-public-addr", f"127.0.0.1:{public}",
                   "--bind-private-addr", f"127.0.0.1:{private}", "--public-base-domain", "example.com"]
        process, _ = launch(command, public, temp, env)
        try:
            start = time.perf_counter()
            for i in range(args.workers):
                (Path(temp) / "worker.js").write_text(source % i)
                subprocess.run([args.cli, "--server", f"http://127.0.0.1:{private}", "deploy", f"w{i}",
                                "worker.js", "--public"], cwd=temp, env=env, check=True, stdout=subprocess.DEVNULL)
            deploy = (time.perf_counter() - start) * 1000 / args.workers
        finally:
            stop(process)
        process, listen = launch(command, public, temp, env)
        try:
            client = Client(public)
            hosts = [f"w{i}.example.com" for i in range(args.workers)]
            first = [client.get(host, path, check) for host in hosts]
            before = metric(private, token, "dd_scriptw_resumes")
            cold = [client.get(host, path, check) for _ in range(args.rounds) for host in hosts]
            resumed = metric(private, token, "dd_scriptw_resumes") - before
            if resumed != len(cold):
                raise RuntimeError(f"only {resumed} of {len(cold)} requests started a worker")
            warm = [client.get(hosts[0], path, check) for _ in range(250)][50:]
        finally:
            stop(process)
    return {"deploy_ms": round(deploy, 1), "listen_ms": round(listen, 1),
            "first": summary(first), "cold": summary(cold), "warm": summary(warm)}


def run_workerd(args, kind):
    source, path = WORKERS[kind]
    check = b'"id"' if kind == "json" else b"42"
    with tempfile.TemporaryDirectory() as temp:
        for name, text in [("main.js", LOADER), ("source.txt", source % 0), ("config.capnp", CONFIG)]:
            (Path(temp) / name).write_text(text)
        port = free_port()
        process, listen = launch([args.workerd, "serve", "config.capnp", "--experimental",
                                  f"--socket-addr=http=127.0.0.1:{port}"], port, temp)
        try:
            client = Client(port)
            client.get("warm", path, check)
            cold = [client.get("cold", path, check) for _ in range(args.workers * args.rounds)]
            warm = [client.get("warm", path, check) for _ in range(250)][50:]
        finally:
            stop(process)
    return {"listen_ms": round(listen, 1), "cold": summary(cold), "warm": summary(warm)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", default=str(ROOT / "out/dd_server"))
    parser.add_argument("--cli", default=str(ROOT / "out/dd"))
    parser.add_argument("--workerd", help="native workerd executable")
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--rounds", type=int, default=4)
    args = parser.parse_args()
    if args.workers <= 8:
        parser.error("use more than 8 workers, or they all stay warm")
    for name in ["server", "cli", "workerd"]:
        if getattr(args, name):
            setattr(args, name, str(Path(getattr(args, name)).resolve()))
    result = {"machine": platform.machine(), "cpus": os.cpu_count(), "workers": args.workers}
    if args.workerd:
        result["workerd_version"] = subprocess.check_output([args.workerd, "--version"], text=True).strip()
    for kind in WORKERS:
        result[kind] = {"dd": run_dd(args, kind)}
        if args.workerd:
            result[kind]["workerd"] = run_workerd(args, kind)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
