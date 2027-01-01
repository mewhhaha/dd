"""Check gathered KV reads and their copies, absent keys and prepared shard files."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import random
import socket
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import time
import http.client

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "reads"
WORKER = r"""
const show = value => value instanceof ArrayBuffer ? ["buffer", ...new Uint8Array(value)]
  : ArrayBuffer.isView(value) ? ["bytes", ...value] : value;
const all = (KV, keys, type) => Promise.all(keys.map(key => KV.get(key, type)));
export default {
  async fetch(request, { KV, ROOM }) {
    const url = new URL(request.url);
    const id = url.searchParams.get("id");
    if (url.pathname === "/kinds") {
      await KV.put("text", "plain");
      await KV.put("empty", "");
      await KV.put("quote", 'a "b"\\ \n\t\u0001\u007f\u2028 é 😀');
      await KV.put("nul", "\0b not base64");
      await KV.put("lone", "x\ud800y");
      await KV.put("json", { a: [1, null, "é"] });
      await KV.put("bytes", new Uint8Array([0, 255, 10]));
      await KV.put("buffer", new Uint8Array([1, 2]).buffer);
      await KV.put("line\nfeed", "split");
      await KV.put("é 😀", "wide");
      const keys = ["text", "empty", "absent", "quote", "nul", "lone", "json", "bytes", "buffer", "é 😀", "text"];
      const single = [];
      for (const key of keys) single.push(show(await KV.get(key)));
      const together = (await all(KV, keys)).map(show);
      const split = await all(KV, ["line\nfeed", "line", "feed", "text", "empty"]);
      const typed = await all(KV, ["json", "json", "json", "json"], "text");
      const bad = await Promise.allSettled(["text", "json", "json", "json"].map(key => KV.get(key, "json")));
      return Response.json({ same: JSON.stringify(single) === JSON.stringify(together), together, split,
        typed: new Set(typed).size, bad: bad.map(r => r.status) });
    }
    if (url.pathname === "/order") {
      // Reads see what was stored when they started.
      const keys = [0, 1, 2, 3, 4].map(i => `order/${id}/${i}`);
      for (const key of keys) await KV.put(key, "old");
      const before = all(KV, keys);
      const put = KV.put(keys[2], "new");
      const after = all(KV, keys);
      const gone = KV.delete(keys[0]);
      const last = all(KV, keys);
      await Promise.all([put, gone]);
      return Response.json([await before, await after, await last]);
    }
    if (url.pathname === "/write") {
      await KV.put("shared", id);
      return new Response(id);
    }
    if (url.pathname === "/read") return new Response(await KV.get("shared"));
    if (url.pathname === "/many") return Response.json(await all(KV, Array.from({ length: 16 }, (_, i) => "many/" + i)));
    if (url.pathname === "/set") {
      const [key, value] = id.split("=");
      await (value ? KV.put(key, value) : KV.delete(key));
      return new Response("ok");
    }
    if (url.pathname === "/pairs") {
      // Every request writes its own keys while others read theirs.
      const keys = Array.from({ length: 12 }, (_, i) => `pair/${id}/${i}`);
      for (let round = 0; round < 3; round++) {
        await Promise.all(keys.map(key => KV.put(key, key + round)));
        const found = await all(KV, [...keys, "pair/none"]);
        if (found.some((value, i) => value !== (i < 12 ? keys[i] + round : null))) return new Response(JSON.stringify(found));
      }
      return new Response("ok");
    }
    const count = await ROOM.get(ROOM.idFromName(id)).atomic(tx => {
      const next = (tx.get("n") ?? 0) + 1;
      tx.put("n", next);
      return next;
    });
    return new Response(String(count));
  },
};
"""


def port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def request(number, path, headers={}):
    with closing(http.client.HTTPConnection("127.0.0.1", number, timeout=20)) as client:
        client.request("GET", path, headers={"Host": "reads.example.com", **headers})
        reply = client.getresponse()
        body = reply.read()
        assert reply.status == 200, (path, reply.status, body)
        return body.decode()


def start(work, public, private):
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")} | {"DD_PRIVATE_TOKEN": TOKEN}
    process = subprocess.Popen([ROOT / "out/dd_server", "--bind-public-addr", f"127.0.0.1:{public}",
                                "--bind-private-addr", f"127.0.0.1:{private}", "--public-base-domain", "example.com"],
                               cwd=work, env=env)
    for _ in range(200):
        try:
            request(private, "/readyz", {"Authorization": f"Bearer {TOKEN}"})
            return process
        except (OSError, AssertionError):
            time.sleep(0.05)
    raise RuntimeError("server did not start")


def stop(process):
    process.terminate()
    assert process.wait(timeout=20) == 0


def shards(work):
    """Check every shard file, prepared or in use, and return the used ones."""
    state, = work.glob("**/state")
    names = {file.name for file in state.iterdir()}
    assert "layout.tmp" not in names, names
    for i in range(32):
        files = [name for name in (f"shard-{i:02}.db", f"shard-{i:02}.db.new") if name in names]
        assert len(files) == 1, (i, names)
        with closing(sqlite3.connect(state / files[0])) as db:
            assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert db.execute("SELECT count(*) FROM sqlite_master WHERE name = 'worker_kv'").fetchone() == (1,)
            if files[0].endswith(".new"):
                assert db.execute("SELECT count(*) FROM worker_kv").fetchone() == (0,)
    return {name for name in names if name.endswith(".db")}


def foreign(work, public, private):
    """Repeated reads see every write, also one by another process."""
    rng = random.Random(3)
    want = [None] * 16
    state, = work.glob("**/state")
    hits = lambda: int(request(private, "/metrics", {"Authorization": f"Bearer {TOKEN}"}).split("\ndd_kv_cache_hits ")[1].split()[0])
    before = hits()
    files = {}
    for i in range(16):
        request(public, f"/set?id=many/{i}%3Dseed{i}")
        want[i] = f"seed{i}"
    for file in state.glob("shard-*.db"):
        with closing(sqlite3.connect(file)) as db:
            for key, in db.execute("SELECT key FROM worker_kv WHERE key LIKE 'many/%'"):
                files[key] = file
    for round in range(300):
        i, kind = rng.randrange(16), rng.randrange(6)
        if kind == 0:
            want[i] = f"own{round}"
            request(public, f"/set?id=many/{i}%3D{want[i]}")
        elif kind == 1:
            want[i] = None
            request(public, f"/set?id=many/{i}%3D")
        elif kind == 2:
            want[i] = f"other{round}"
            with closing(sqlite3.connect(files[f"many/{i}"], timeout=10)) as db, db:
                db.execute("UPDATE worker_kv SET value = ?, encoding = 'text', deleted = 0 WHERE key = ?", (want[i].encode(), f"many/{i}"))
        elif kind == 3:
            # Commits to Memory in the same files keep the copies.
            for name in range(8):
                request(public, f"/count?id=many{name}")
        elif kind == 4:
            with closing(sqlite3.connect(files[f"many/{i}"], timeout=10)) as db:
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        for _ in range(2):
            assert json.loads(request(public, "/many")) == want, (round, kind, i)
    assert hits() - before > 4000, hits() - before


def main():
    with TemporaryDirectory() as temp:
        work = Path(temp)
        (work / "worker.js").write_text(WORKER)
        public, private = port(), port()
        process = start(work, public, private)
        try:
            env = {**os.environ, "DD_PRIVATE_TOKEN": TOKEN}
            subprocess.run([ROOT / "out/dd", "--server", f"http://127.0.0.1:{private}", "deploy", "reads", "worker.js", "--public",
                            "--kv-binding", "KV", "--memory-binding", "ROOM"], cwd=work, env=env, check=True, stdout=subprocess.DEVNULL)
            for _ in range(2):
                kinds = json.loads(request(public, "/kinds"))
                assert kinds.pop("same"), kinds
                assert kinds["split"] == ["split", None, None, "plain", ""], kinds
                assert kinds["typed"] == 1 and kinds["bad"] == ["rejected"] + ["fulfilled"] * 3, kinds
                assert kinds["together"][6:9] == [{"a": [1, None, "é"]}, ["bytes", 0, 255, 10], ["buffer", 1, 2]], kinds
            old = ["old"] * 5
            new = ["old", "old", "new", "old", "old"]
            assert json.loads(request(public, "/order?id=1")) == [old, new, [None, *new[1:]]]
            # An absent key is remembered, but never past the next write.
            for i in range(200):
                if i == 0:
                    assert request(public, "/read") == ""
                    assert request(public, "/read") == ""
                request(public, f"/write?id={i}")
                assert request(public, "/read") == str(i)
            with ThreadPoolExecutor(12) as pool:
                assert set(pool.map(lambda i: request(public, f"/pairs?id={i}"), range(96))) == {"ok"}
                counts = list(pool.map(lambda i: request(public, f"/count?id={i % 8}"), range(80)))
            assert sorted(map(int, counts)) == sorted(list(range(1, 11)) * 8), counts
            foreign(work, public, private)
            metrics = request(private, "/metrics", {"Authorization": f"Bearer {TOKEN}"})
            assert int(metrics.split("\ndd_storage_inline_reads ")[1].split()[0]) > 0
        finally:
            stop(process)
        used = shards(work)
        assert used
        # Used shards keep their rows and unused files stay ready.
        process = start(work, public, private)
        assert request(public, "/count?id=3") == "11"
        assert request(public, "/read") == "199"
        stop(process)
        assert used <= shards(work)
    print("PASS gathered reads, writes by other processes, absent keys and prepared shards")


if __name__ == "__main__":
    main()
