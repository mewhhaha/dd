"""Verify page placement, checkpoints, cache coherence and recovery on standalone Goose."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import http.client
import json
import sqlite3
import struct
import sys
import tempfile
import time

from goose_host import OUT

WORKER_JS = r"""
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const path = url.pathname;
    const entity = url.searchParams.get("e") || "big";
    const mem = env.M.get(entity);
    if (path === "/seed") {
      const n = Number(url.searchParams.get("n") || "12");
      for (let b = 0; b < n; b++) {
        await mem.atomic(tx => {
          // Sized so that the leaf holding "s" keeps room for the resizes in 1b.
          for (let i = 0; i < 8; i++) tx.put(`p/${String(b).padStart(2, "0")}/${i}`, "x".repeat(258));
          if (b === 0) {
            tx.put("z", 0);
            tx.put("s", "init");
            tx.put("a", 0);
          }
        });
      }
      return new Response("ok");
    }
    if (path === "/seed-huge") {
      await mem.atomic(tx => {
        tx.put("huge", "a".repeat(5000));
        tx.put("z", 1);
      });
      return new Response("ok");
    }
    if (path === "/inc") {
      const r = await mem.atomic(tx => {
        const next = (tx.get("z") || 0) + 1;
        tx.put("z", next);
        return next;
      });
      return new Response(String(r));
    }
    if (path === "/set") {
      const k = url.searchParams.get("k") || "s";
      const len = Number(url.searchParams.get("len") || "10");
      const ch = url.searchParams.get("ch") || "v";
      const val = ch.repeat(len);
      await mem.atomic(tx => { tx.put(k, val); });
      return new Response(String(val.length));
    }
    if (path === "/multi") {
      const r = await mem.atomic(tx => {
        const z = (tx.get("z") || 0) + 1;
        const a = (tx.get("a") || 0) + 1;
        tx.put("z", z);
        tx.put("a", a);
        return [a, z];
      });
      return Response.json(r);
    }
    if (path === "/del") {
      const k = url.searchParams.get("k");
      await mem.atomic(tx => { tx.delete(k); });
      return new Response("deleted");
    }
    if (path === "/read") {
      const k = url.searchParams.get("k") || "z";
      const v = await mem.read(tx => tx.get(k));
      return Response.json(v === undefined ? null : v);
    }
    if (path === "/emit") {
      const kind = url.searchParams.get("kind") || "ok";
      await mem.atomic(tx => {
        tx.put("z", (tx.get("z") || 0) + 1);
        tx.emit(kind, 1);
      });
      return new Response("emitted");
    }
    if (path === "/kv-put") {
      const k = url.searchParams.get("k");
      const v = url.searchParams.get("v") || "val";
      await env.KV.put(k, v);
      return new Response("ok");
    }
    if (path === "/kv-get") {
      const k = url.searchParams.get("k");
      const v = await env.KV.get(k);
      return Response.json(v);
    }
    return new Response("unknown", { status: 404 });
  }
};
"""


def get(port, path, status=200):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=15)) as conn:
        conn.request("GET", path, headers={"Host": "w.example.com"})
        reply = conn.getresponse()
        data = reply.read()
        assert reply.status == status, (path, reply.status, data[:256])
        return data


def settled_wal(db_path):
    # The worker acknowledges the write before checkpointing at 48 frames.
    wal_path = Path(str(db_path) + "-wal")
    deadline = time.monotonic() + 5
    while wal_path.stat().st_size >= 32 + 48 * 4120:
        assert time.monotonic() < deadline, "shard checkpoint timed out"
        time.sleep(0.005)
    return wal_path


def read_wal_commits(db_path, prev_pages, prev_wal_len):
    wal_path = settled_wal(db_path)
    wal = wal_path.read_bytes()
    if len(wal) == 0:
        b = db_path.read_bytes()
        return 0, {}, {i // 4096 + 1: b[i:i + 4096] for i in range(0, len(b), 4096)}, 0
    begin = 32 if prev_wal_len == 0 else prev_wal_len
    added = len(wal) - begin
    assert added > 0 and added % 4120 == 0, (prev_wal_len, len(wal))
    nframes = added // 4120
    old = prev_pages.copy()
    moves = {}
    for off in range(begin, len(wal), 4120):
        n, end = struct.unpack_from(">II", wal, off)
        new = wal[off + 24:off + 4120]
        assert (end > 0) == (off + 4120 == len(wal)), "expected one complete transaction"
        for j, page in prev_pages.items():
            if new == page:
                moves[n] = j
        old[n] = new
    return nframes, moves, old, len(wal)


def check_storage(elf):
    from live_registered import launch

    item = dict(
        name="w",
        source=WORKER_JS,
        assets=[],
        server_modules=[],
        temporary=False,
        config=dict(
            runtime="scriptw",
            public=True,
            bindings=[dict(type="kv", binding="KV"), dict(type="memory", binding="M")],
        ),
    )
    # 1. Page placement, 4-page commits, resize, multi-key, leaf split, overflow preservation
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        root = Path(tmp)
        with launch(elf, root) as (port, post, _):
            post("/v1/deploy", item)
            assert get(port, "/seed?n=12") == b"ok"
            dbs = list((root / "state").glob("shard-*.db"))
            assert len(dbs) == 1, dbs
            db_path = dbs[0]
            # Align to an empty log before counting the next two checkpoints.
            for _ in range(13):
                if settled_wal(db_path).stat().st_size == 0:
                    break
                get(port, "/inc")
            assert settled_wal(db_path).stat().st_size == 0
            _, _, pages, wal_len = read_wal_commits(db_path, {}, 0)
            before = json.loads(get(port, "/read?k=z"))
            counts = Counter()
            checkpoints = 0
            for step in range(1, 25):
                assert int(get(port, "/inc")) == before + step
                nf, moves, pages, wal_len = read_wal_commits(db_path, pages, wal_len)
                if nf == 0:
                    checkpoints += 1
                else:
                    counts[nf] += 1
                    assert moves == {}, f"identical pages moved: {moves}"
            assert counts == {4: 22}, counts
            assert checkpoints == 2, checkpoints
            print("PASS 4-page commits, 0 moved identical pages, idle checkpoints at 48 frames", flush=True)
            # 1b. Growing and shrinking values within the same leaf
            for length in (10, 60, 120, 4, 80, 1):
                assert get(port, f"/set?k=s&len={length}&ch=q") == str(length).encode()
                nf, moves, pages, wal_len = read_wal_commits(db_path, pages, wal_len)
                if nf > 0:
                    assert nf == 4, (length, nf)
                    assert moves == {}, (length, moves)
            assert json.loads(get(port, "/read?k=s")) == "q"
            print("PASS growing/shrinking value-only updates stay 4 pages with 0 moves", flush=True)
            # 1c. Multi-key update in one atomic tx
            res = json.loads(get(port, "/multi"))
            nf, moves, pages, wal_len = read_wal_commits(db_path, pages, wal_len)
            if nf > 0:
                assert nf in (4, 5), nf
                assert moves == {}, moves
            assert res == [1, before + 25]
            print("PASS multi-key value-only update touches only modified leaves", flush=True)
            # 1d. Leaf overflow fallback + huge overflow value + sibling preservation + delete
            assert get(port, "/set?k=s&len=3500&ch=m") == b"3500"
            assert json.loads(get(port, "/read?k=s")) == "m" * 3500
            assert get(port, "/seed-huge") == b"ok"
            assert json.loads(get(port, "/read?k=huge")) == "a" * 5000
            # Resize sibling on same entity while huge overflow row exists
            assert get(port, "/set?k=s&len=20&ch=r") == b"20"
            assert json.loads(get(port, "/read?k=huge")) == "a" * 5000
            # Replace huge overflow row with another overflow row
            assert get(port, "/set?k=huge&len=5200&ch=b") == b"5200"
            assert json.loads(get(port, "/read?k=huge")) == "b" * 5200
            # Insert new key and delete an existing key
            assert get(port, "/set?k=brand_new&len=32&ch=n") == b"32"
            assert json.loads(get(port, "/read?k=brand_new")) == "n" * 32
            assert get(port, "/del?k=brand_new") == b"deleted"
            assert json.loads(get(port, "/read?k=brand_new")) is None
            print("PASS leaf overflow fallback, overflow chain preservation, insert & delete", flush=True)
            # 1e. External stock SQLite commit, live trigger, and external TRUNCATE checkpoint
            with closing(sqlite3.connect(db_path)) as conn:
                with conn:
                    conn.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
                    rev, = conn.execute("SELECT version FROM state_floor WHERE singleton=1").fetchone()
                    conn.execute("UPDATE memory_meta SET max_version=? WHERE entity_key='big'", (rev,))
                    conn.execute(
                        "UPDATE memory_state SET value=?, version=? WHERE entity_key='big' AND item_key='z'",
                        (b'{"$dd":1,"o":[],"r":900}', rev),
                    )
            assert json.loads(get(port, "/read?k=z")) == 900
            assert get(port, "/inc") == b"901"
            with closing(sqlite3.connect(db_path)) as conn:
                conn.execute(
                    "CREATE TRIGGER block_bad BEFORE INSERT ON memory_outbox "
                    "WHEN NEW.kind = 'bad' BEGIN SELECT RAISE(ABORT, 'nope'); END"
                )
            get(port, "/emit?kind=bad", status=500)
            assert json.loads(get(port, "/read?k=z")) == 901
            assert get(port, "/emit?kind=good") == b"emitted"
            assert json.loads(get(port, "/read?k=z")) == 902
            with closing(sqlite3.connect(db_path)) as conn:
                conn.execute("DROP TRIGGER block_bad")
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            assert get(port, "/emit?kind=bad") == b"emitted"
            assert json.loads(get(port, "/read?k=z")) == 903
            print("PASS external stock commits, live trigger schema changes, external checkpoint", flush=True)
            # Rotate through more shards than the eight cached connections.
            for i in range(16):
                assert get(port, f"/kv-put?k=key{i}&v=val{i}") == b"ok"
                assert get(port, f"/inc?e=ent{i}") == b"1"
            for i in range(16):
                assert json.loads(get(port, f"/kv-get?k=key{i}")) == f"val{i}"
                assert get(port, f"/inc?e=ent{i}") == b"2"
            assert len(list((root / "state").glob("shard-*.db"))) > 8
            print("PASS shard rotation across persistent dispatcher cache", flush=True)
            # 1g. 8-way concurrent commits on the populated entity
            with ThreadPoolExecutor(8) as pool:
                results = list(pool.map(lambda _: int(get(port, "/inc")), range(32)))
            assert sorted(results) == list(range(904, 936)), results
            print("PASS 8-way concurrent atomic commits", flush=True)
            # Run past the busy threshold without waiting for idle checkpoints.
            # The next commit must see the reset even if no idle gap occurred.
            busy_frames = 1000
            last_value = max(results) + busy_frames // 4 + 1
            for value in range(max(results) + 1, last_value + 1):
                assert int(get(port, "/inc")) == value
            wal = Path(str(db_path) + "-wal")
            assert wal.stat().st_size <= 32 + busy_frames * 4120
            settled_wal(db_path)
            print("PASS bounded WAL during a burst and after idle", flush=True)
        # Verify restart recovery and stock PRAGMA integrity_check across all shards
        with launch(elf, root) as (port, _, _):
            assert json.loads(get(port, "/read?k=z")) == last_value
            assert json.loads(get(port, "/read?k=huge")) == "b" * 5200
            for i in range(16):
                assert json.loads(get(port, f"/kv-get?k=key{i}")) == f"val{i}"
                assert json.loads(get(port, f"/read?e=ent{i}&k=z")) == 2
        for db in (root / "state").glob("shard-*.db"):
            with closing(sqlite3.connect(db)) as conn:
                assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], db
        print("PASS restart recovery and PRAGMA integrity_check on all shards", flush=True)
if __name__ == "__main__":
    from goose_host import extract

    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        linux = Path(tmp) / "linux"
        extract("linux", linux)
        sys.path.insert(0, str(linux / "integration"))
        elf = Path(sys.argv[1]) if len(sys.argv) > 1 else OUT / "dd_server_goose"
        check_storage(elf.resolve())
