"""Check Memory transactions that a request starts together."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "commits"
WORKER = r"""
const add = (ROOM, name, key = "n") => ROOM.get(ROOM.idFromName(name)).atomic(tx => {
  const next = (tx.get(key) ?? 0) + 1;
  tx.put(key, next);
  return next;
});
const show = results => results.map(r => r.value ?? `${r.reason.name}: ${r.reason.message}`);
export default {
  async fetch(request, { KV, ROOM }) {
    const url = new URL(request.url);
    const names = url.searchParams.getAll("e");
    const read = name => ROOM.get(ROOM.idFromName(name)).read(tx => tx.get("n"));
    if (url.pathname === "/all") return Response.json(await Promise.all(names.map(name => add(ROOM, name))));
    if (url.pathname === "/loose") {
      for (const name of names) add(ROOM, name);
      return new Response("ok");
    }
    if (url.pathname === "/order") {
      // Each effect finds the transactions before it on disk.
      const order = [];
      const first = names.map(name => add(ROOM, name).then(n => order.push(`${name}${n}`)));
      const put = KV.put("order", "put").then(() => order.push("put"));
      const more = names.map(name => add(ROOM, name).then(n => order.push(`${name}${n}`)));
      const seen = await Promise.all(names.map(read));
      const kept = await KV.get("order");
      await Promise.all([...first, put, ...more]);
      return Response.json({ order, seen, kept });
    }
    if (url.pathname === "/mixed") {
      const boom = ROOM.get(ROOM.idFromName(names[1])).atomic(tx => { tx.put("n", -1); throw new Error("boom"); });
      const results = await Promise.allSettled([add(ROOM, names[0]), boom, add(ROOM, names[2], "refused"),
        read(names[0]), add(ROOM, names[1]), add(ROOM, names[2]),
        ROOM.get(ROOM.idFromName(names[1])).atomic(tx => { tx.put("k", 1); return "once"; }, { idempotencyKey: names[1] })]);
      return Response.json(show(results));
    }
    if (url.pathname === "/caught") {
      try { await add(ROOM, names[0], "refused"); } catch (error) { return new Response(error.message); }
    }
    return Response.json(await Promise.all(names.map(read)));
  },
};
"""


def port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Server:
    def __init__(self, work, env):
        self.work, self.public, self.private = work, port(), port()
        env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")} | {"DD_PRIVATE_TOKEN": TOKEN} | env
        self.process = subprocess.Popen(
            [ROOT / "out/dd_server", "--bind-public-addr", f"127.0.0.1:{self.public}",
             "--bind-private-addr", f"127.0.0.1:{self.private}", "--public-base-domain", "example.com"], cwd=work, env=env)
        for _ in range(200):
            try:
                if self.fetch("/readyz", self.private, {"Authorization": f"Bearer {TOKEN}"})[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError("server did not start")

    def deploy(self):
        subprocess.run([ROOT / "out/dd", "--server", f"http://127.0.0.1:{self.private}", "deploy", "commits", "worker.js",
                        "--public", "--kv-binding", "KV", "--memory-binding", "ROOM"], cwd=self.work,
                       env={**os.environ, "DD_PRIVATE_TOKEN": TOKEN}, check=True, stdout=subprocess.DEVNULL)

    def fetch(self, path, number=None, headers={}):
        with closing(http.client.HTTPConnection("127.0.0.1", number or self.public, timeout=20)) as client:
            client.request("GET", path, headers={"Host": "commits.example.com", **headers})
            reply = client.getresponse()
            return reply.status, reply.read().decode()

    def get(self, path, names):
        status, body = self.fetch(f"{path}?" + "&".join(f"e={name}" for name in names))
        assert status == 200, (path, status, body)
        return body if path in ("/loose", "/caught") else json.loads(body)

    def stop(self):
        self.process.terminate()
        assert self.process.wait(timeout=20) == 0


def shard_of(work, name):
    for file in work.glob("**/state/shard-*.db"):
        with closing(sqlite3.connect(file)) as db:
            if db.execute("SELECT count(*) FROM memory_state WHERE entity_key = ?", (name,)).fetchone()[0]:
                return file
    raise AssertionError(name)


def check(server, work):
    many = [f"m{i}" for i in range(40)]
    for round in 1, 2, 3:
        assert server.get("/all", many) == [round] * 40
    assert server.get("/read", many) == [3] * 40
    # Transactions of one entity keep their order.
    assert server.get("/all", ["one"] * 10) == list(range(1, 11))
    assert server.get("/all", ["one", "two", "one", "two"]) == [11, 1, 12, 2]
    for round in 1, 2, 3:
        assert server.get("/loose", ["la", "lb", "lc"]) == "ok"
        assert server.get("/read", ["la", "lb", "lc"]) == [round] * 3
    result = server.get("/order", ["a", "b", "c"])
    assert result["seen"] == [2, 2, 2] and result["kept"] == "put", result
    assert sorted(result["order"]) == ["a1", "a2", "b1", "b2", "c1", "c2", "put"], result
    # A commit that SQLite refuses rejects its own promise and nothing else.
    assert server.get("/all", ["x", "y", "z"]) == [1, 1, 1]
    with closing(sqlite3.connect(shard_of(work, "z"))) as db:
        db.execute("CREATE TRIGGER refuse BEFORE INSERT ON memory_state WHEN NEW.item_key = 'refused'"
                   " BEGIN SELECT RAISE(ABORT, 'refused'); END")
        db.commit()
        for i in range(5):
            failed = server.get("/caught", ["z"])
            assert "failed" in failed.lower(), failed
            results = server.get("/mixed", ["x", "y", "z"])
            assert results[:2] == [2 + i, "Error: boom"] and "failed" in results[2].lower(), results
            assert results[3:] == [2 + i, 2 + i, 2 + i, "once"], results
        db.execute("DROP TRIGGER refuse")
        db.commit()
    # Requests that share entities, in different orders.
    with ThreadPoolExecutor(16) as pool:
        def visit(i):
            return server.get("/all", [f"s{(i * step + k) % 9}" for step, k in ((1, 0), (2, 1), (5, 3), (7, 4), (1, 0))])
        list(pool.map(visit, range(300)))
    assert sum(server.get("/read", [f"s{i}" for i in range(9)])) == 1500
    # The answer waits for every commit, and other requests go on meanwhile.
    file = shard_of(work, "x")
    other = next(name for name in many if shard_of(work, name) != file)
    before = server.get("/read", ["x"])[0]
    with closing(sqlite3.connect(file, isolation_level=None)) as db, ThreadPoolExecutor(1) as pool:
        db.execute("BEGIN IMMEDIATE")
        waiting = pool.submit(server.get, "/loose", [other, "x"])
        time.sleep(0.15)
        assert not waiting.done()
        assert server.get("/read", ["no-such-entity"]) == [None]
        db.execute("ROLLBACK")
        assert waiting.result() == "ok"
    assert server.get("/read", ["x"]) == [before + 1]


def late(work):
    """A request that times out leaves its transactions whole."""
    server = Server(work, {"DD_SCRIPTW_TIMEOUT_MS": "300"})
    names = [f"t{i}" for i in range(6)]
    assert server.get("/all", names) == [1] * 6
    with closing(sqlite3.connect(shard_of(work, "t2"), isolation_level=None)) as db:
        db.execute("BEGIN IMMEDIATE")
        with ThreadPoolExecutor(3) as pool:
            replies = list(pool.map(lambda _: server.fetch("/all?" + "&".join(f"e={n}" for n in names)), range(3)))
        assert all(status >= 500 or "failed" in body for status, body in replies), replies
        db.execute("ROLLBACK")
    time.sleep(0.2)
    kept = server.get("/read", names)
    assert all(1 <= n <= 4 for n in kept), kept
    for round in range(1, 30):
        assert server.get("/all", names) == [n + round for n in kept]
    server.stop()


def crash(server, work, env):
    """Every transaction that a client heard about survives a killed server."""
    names = [f"c{i}" for i in range(8)]
    server.get("/all", names)
    heard = [0] * 8
    lock = threading.Lock()

    def client():
        while True:
            try:
                counts = server.get("/all", names)
            except (OSError, http.client.HTTPException):
                return
            with lock:
                heard[:] = map(max, heard, counts)
    clients = [threading.Thread(target=client) for _ in range(6)]
    for thread in clients:
        thread.start()
    time.sleep(0.7)
    server.process.kill()
    server.process.wait()
    for thread in clients:
        thread.join()
    server = Server(work, env)
    kept = server.get("/read", names)
    assert min(heard) > 1 and all(a >= b for a, b in zip(kept, heard)), (kept, heard)
    assert server.get("/all", names) == [n + 1 for n in kept]
    return server


def main():
    for env in {}, {"DD_SCRIPTW_CORES": "4"}, {"DD_SCRIPTW_CORES": "1", "DD_SCRIPTW_SLOTS": "1"}, {"DD_SCRIPTW_IDLE_MS": "0"}:
        with TemporaryDirectory() as temp:
            work = Path(temp)
            (work / "worker.js").write_text(WORKER)
            server = Server(work, env)
            try:
                server.deploy()
                check(server, work)
                server = crash(server, work, env)
                server.stop()
                if not env:
                    late(work)
            finally:
                server.process.kill()
        print("PASS", env or "default settings", flush=True)


if __name__ == "__main__":
    main()
