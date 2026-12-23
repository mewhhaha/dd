"""Check pausing idle workers to disk and resuming them."""
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import re
import resource
import signal
import socket
import subprocess
from tempfile import TemporaryDirectory
import time

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "x" * 32
# The first request builds state that later ones use, so pausing pays off.
LAZY = """let table, count = 0, kept = '', started = 0;
function build() { const out = []; for (let i = 0; i < 20000; i++) out.push((i * 2654435761) % 1000003); return out.sort((a, b) => a - b) }
export default { async fetch(request) {
  table ??= build(); started ||= Date.now();
  const mine = kept; kept = request.headers.get('x-keep') ?? kept;
  return Response.json({ id: ID, count: ++count, sum: table[777] + table[19999], mine, started, now: Date.now() })
} }"""
# Eight workers stay in memory.
COUNT = 14
# Reading the clock at startup means that there is no parked file to start from.
CLOCK = """const started = Date.now(); let count = 0, kept = '';
export default { async fetch(request) {
  const mine = kept; kept = request.headers.get('x-keep') ?? kept;
  return Response.json({ id: ID, count: ++count, mine, started, now: Date.now() })
} }"""


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, folder, limit=None, **env):
        self.public, self.private, self.folder = port(), port(), folder
        self.env = {**os.environ, "DD_PRIVATE_TOKEN": TOKEN, "DD_SCRIPTW_THREADS": "2", **env}
        self.log = open(Path(folder) / "log", "ab")
        self.process = subprocess.Popen(
            [ROOT / "out/dd_server", "--bind-public-addr", f"127.0.0.1:{self.public}",
             "--bind-private-addr", f"127.0.0.1:{self.private}", "--public-base-domain", "example.com"],
            cwd=folder, env=self.env, stdout=self.log, stderr=self.log,
            preexec_fn=limit and (lambda: resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))))
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", self.public), 1).close()
                return
            except OSError:
                time.sleep(0.05)
        raise AssertionError("the server did not start")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    def stop(self, sig=signal.SIGTERM):
        self.process.send_signal(sig)
        code = self.process.wait(30)
        self.log.close()
        assert sig == signal.SIGKILL or code in (0, -signal.SIGTERM), code

    def deploy(self, name, source):
        path = Path(self.folder) / "worker.js"
        path.write_text(source)
        subprocess.run([ROOT / "out/dd", "--server", f"http://127.0.0.1:{self.private}", "deploy", name, path,
                        "--public"], check=True, cwd=self.folder, env=self.env, stdout=subprocess.DEVNULL)

    def get(self, name, keep=None):
        c = http.client.HTTPConnection("127.0.0.1", self.public, timeout=30)
        c.request("GET", "/", headers={"host": f"{name}.example.com", **({"x-keep": keep} if keep else {})})
        response = c.getresponse()
        body = response.read()
        c.close()
        assert response.status == 200, body
        return json.loads(body)

    def metric(self, name):
        c = http.client.HTTPConnection("127.0.0.1", self.private, timeout=30)
        c.request("GET", "/metrics", headers={"authorization": f"Bearer {TOKEN}"})
        text = c.getresponse().read().decode()
        c.close()
        return int(re.search(rf"^dd_scriptw_{name} (\d+)$", text, re.M)[1])

    def wait(self, name, check):
        for _ in range(200):
            value = self.metric(name)
            if check(value):
                return value
            time.sleep(0.05)
        raise AssertionError(f"{name} stayed at {value}")

    def pause_file(self):
        """The nameless file with the paused workers."""
        found = [p for p in Path(f"/proc/{self.process.pid}/fd").iterdir()
                 if "scriptw-artifacts" in (target := os.readlink(p)) and target.endswith(" (deleted)")
                 and os.stat(p).st_size % (64 << 20) and os.access(p, os.W_OK)
                 and os.readlink(p).count("#")]
        assert len(found) == 1, found
        return found[0]


def data(path):
    """The written parts of a sparse file."""
    fd, out, at = os.open(path, os.O_RDWR), [], 0
    try:
        while True:
            try:
                start = os.lseek(fd, at, os.SEEK_DATA)
            except OSError:
                return out
            at = os.lseek(fd, start, os.SEEK_HOLE)
            out.append((start, os.pread(fd, at - start, start)))
    finally:
        os.close(fd)


def rotate(server, names, rounds, base=0, lazy=True):
    for turn in range(rounds):
        for i, name in enumerate(names):
            secret = f"SECRET-{name}-{turn + base}-" + "z" * 40
            reply = server.get(name, secret)
            assert reply["id"] == i and reply["count"] == turn + base + 1, (name, turn, reply)
            assert reply["mine"] == (f"SECRET-{name}-{turn + base - 1}-" + "z" * 40 if turn + base else ""), reply
            assert abs(reply["now"] - time.time() * 1000) < 5000, reply


def state(kind):
    source = {"lazy": LAZY, "clock": CLOCK}[kind]
    with TemporaryDirectory() as temp, Server(temp) as server:
        names = [f"{kind}{i}" for i in range(COUNT)]
        for i, name in enumerate(names):
            server.deploy(name, source.replace("ID", str(i)))
        rotate(server, names, 5)
        paused = server.wait("paused_workers", lambda n: n >= COUNT - 8)
        assert server.metric("wakes") >= 3 * COUNT and server.metric("paused_bytes") > 0

        # Nothing readable reaches the disk.
        time.sleep(0.2)
        saved = data(server.pause_file())
        assert sum(len(text) for _, text in saved) >= (COUNT - 8) * 100_000
        for path in [p for p in Path(temp).rglob("*") if p.is_file()]:
            assert b"SECRET-" + kind.encode() not in path.read_bytes(), path
        assert not any(b"SECRET" in text or b"function build" in text for _, text in saved)

        # A changed state must not be used. The worker starts over instead.
        fd = os.open(server.pause_file(), os.O_RDWR)
        for start, text in saved:
            os.pwrite(fd, bytes([text[100] ^ 1]), start + 100)
        os.close(fd)
        counts = [server.get(name)["count"] for name in names]
        assert counts.count(1) == paused and set(counts) <= {1, 6}, counts
        rotate_after = [server.get(name) for name in names]
        assert [r["id"] for r in rotate_after] == list(range(COUNT)), rotate_after
        assert all(r["count"] in (2, 7) for r in rotate_after), rotate_after

        # A new deployment drops the old state.
        for i, name in enumerate(names):
            server.deploy(name, source.replace("ID", str(100 + i)))
        server.wait("paused_workers", lambda n: n == 0)
        for i, name in enumerate(names):
            reply = server.get(name)
            assert reply["id"] == 100 + i and reply["count"] == 1 and reply["mine"] == "", reply
        # Killing the server leaves nothing behind, and nothing survives it.
        server.wait("paused_workers", lambda n: n >= COUNT - 8)
        server.process.kill()
        server.process.wait()
        assert not list(Path(temp).rglob(".pause*"))
        with Server(temp) as again:
            for i, name in enumerate(names):
                reply = again.get(name)
                assert reply["id"] == 100 + i and reply["count"] == 1, reply
        server.stop = lambda *_: None


def idle():
    with TemporaryDirectory() as temp, Server(temp, DD_SCRIPTW_IDLE_MS="200", DD_SCRIPTW_PAUSE_MS="1500") as server:
        server.deploy("one", CLOCK.replace("ID", "1"))
        first = server.get("one", "a")
        server.wait("paused_workers", lambda n: n == 1)
        second = server.get("one")
        assert (second["count"], second["mine"], second["started"]) == (2, "a", first["started"]), second
        # The clock did not stop while the worker was paused.
        assert second["now"] - first["now"] >= 200, (first, second)
        server.wait("paused_workers", lambda n: n == 1)
        server.wait("paused_workers", lambda n: n == 0)
        server.wait("paused_bytes", lambda n: n == 0)
        assert server.get("one")["count"] == 1


def disabled():
    for limit, env in [(None, {"DD_SCRIPTW_PAUSE_MS": "0"}), (1 << 30, {})]:
        with TemporaryDirectory() as temp, Server(temp, limit, **env) as server:
            for i in range(10):
                server.deploy(f"w{i}", CLOCK.replace("ID", str(i)))
            for turn in range(3):
                assert [server.get(f"w{i}")["count"] for i in range(10)] == [1] * 10
            assert server.metric("pauses") == 0


def parallel():
    with TemporaryDirectory() as temp, Server(temp, DD_SCRIPTW_THREADS="4") as server:
        for i in range(20):
            server.deploy(f"w{i}", (LAZY if i % 2 else CLOCK).replace("ID", str(i)))

        def client(seed):
            for step in range(150):
                i = (seed * 7 + step * step + step // 3) % 20
                reply = server.get(f"w{i}", f"w{i}-")
                assert reply["id"] == i and reply["mine"] in ("", f"w{i}-"), reply
                assert "sum" not in reply or reply["sum"] == want, reply

        want = server.get("w1")["sum"]
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            list(pool.map(client, range(8)))
        assert server.metric("wakes") > 50, server.metric("wakes")


def main():
    state("lazy")
    state("clock")
    idle()
    disabled()
    parallel()
    print("PASS paused workers keep their state, stay private and start over when it is lost")


if __name__ == "__main__":
    main()
