"""Crash and WAL recovery through the standalone DD server and stock SQLite."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import http.client
import json
import os
import secrets
import select
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time

from live_registered import ev, launch


@contextmanager
def crash_server(elf, root):
    # Exercise both IPv6 listeners. Hold both ports until the child is ready to start.
    with socket.socket(socket.AF_INET6) as a, socket.socket(socket.AF_INET6) as b:
        a.bind(("::1", 0))
        b.bind(("::1", 0))
        public, private = a.getsockname()[1], b.getsockname()[1]
    token = secrets.token_hex(24)
    args = [elf, "--allow-files", ".", "--", "--bind-public-addr", f"[::1]:{public}",
            "--bind-private-addr", f"[::1]:{private}", "--private-token", token,
            "--data-dir=", "--public-base-domain", "example.com"]
    with ev.adopt_orphans(), subprocess.Popen(args, cwd=root, env={}, start_new_session=True,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as proc:
        try:
            assert select.select([proc.stderr], [], [], 15)[0], "no startup banner"
            banner = proc.stderr.readline()
            assert banner.startswith(b"dd_server (Goose): public=http://[::1]:"), banner
            with closing(http.client.HTTPConnection("::1", private, timeout=5)) as conn:
                conn.request("GET", "/metrics")
                assert conn.getresponse().status == 401
            yield public, private, token
            os.killpg(proc.pid, signal.SIGKILL)
            assert proc.wait(timeout=5) == -signal.SIGKILL
        finally:
            ev.drain_group(proc)


def deploy(port, token):
    item = dict(name="w", source=Path(__file__).with_name("goose_durability_worker.js").read_text(),
                assets=[], server_modules=[], temporary=False, config=dict(runtime="scriptw", public=True,
                bindings=[dict(type="kv", binding="KV"), dict(type="memory", binding="M")]))
    with closing(http.client.HTTPConnection("::1", port, timeout=15)) as conn:
        conn.request("POST", "/v1/deploy", json.dumps(item).encode(),
                     {"Authorization": "Bearer "+token, "Content-Type": "application/json"})
        reply = conn.getresponse()
        assert reply.status == 200, reply.read()[:256]
        return json.load(reply)["deployment_id"]


def snapshot(root, dest):
    # Rebuild the WAL index from durable bytes. Stock SQLite can checkpoint
    # its own copy on close and must never repair the server's test inputs.
    return shutil.copytree(root, dest, ignore=shutil.ignore_patterns("*-shm", "scriptw-*"))


def check_stock(root, deployment, deleted, previous, count):
    version = wal = memory_wal = None
    checked = set()
    for db in root.rglob("*.db"):
        with closing(sqlite3.connect(db)) as conn:
            query = conn.execute
            assert query("PRAGMA integrity_check").fetchall() == [("ok",)], db
            if db.name == "control.db":
                assert query("SELECT worker_name, deployment_id FROM active_deployments").fetchall() == [("w", deployment)]
                checked.add("control")
            if not db.name.startswith("shard-"):
                continue
            floor, = query("SELECT version FROM state_floor").fetchone()
            kv = query("SELECT key, value, deleted, version FROM worker_kv").fetchall()
            if kv:
                assert kv == [("key", b"" if deleted else b"data", deleted, floor)], kv
                assert floor > previous
                version = floor
                wal = db.relative_to(root).with_suffix(".db-wal")
                checked.add("kv")
            state = query("SELECT item_key, value, version FROM memory_state WHERE deleted=0").fetchall()
            if state:
                assert {k: (json.loads(v)["r"], rev) for k, v, rev in state} == {
                    "count": (count, floor), "other": (count+10, floor), "huge": ("a"*5000, 1),
                    **{"k"*140+str(i): (i, 1) for i in range(30)}}
                assert query("SELECT max_version FROM memory_meta").fetchall() == [(floor,)]
                assert floor >= count
                (key, result, revision), = query("SELECT idempotency_key, result_blob, revision FROM memory_commands")
                assert (key, json.loads(result)["r"], revision) == ("once", 1, 1)
                memory_wal = db.relative_to(root).with_suffix(".db-wal")
                checked.add("memory")
    assert checked == {"control", "kv", "memory"}
    return version, wal, memory_wal


def check_outbox_rollback(elf, root, shard, get):
    def rows(db):
        tables = ("state_floor", "memory_state", "memory_meta", "memory_commands", "memory_outbox")
        return {table: db.execute(f"SELECT rowid,* FROM {table} ORDER BY rowid").fetchall()
                for table in tables}

    with launch(elf, root) as (port, _, _), closing(sqlite3.connect(root/shard)) as db:
        assert get(port, "pair") == b"[5,15]"
        before = rows(db)
        db.execute("""CREATE TRIGGER reject_effect BEFORE INSERT ON memory_outbox
                      WHEN NEW.kind = 'reject' BEGIN SELECT RAISE(ABORT, 'blocked'); END""")
        get(port, "effects", 500)
        assert get(port, "pair") == b"[5,15]"
        assert get(port, "large") == b"a"*5000
        assert rows(db) == before
        # A nonmatching effect must still commit while the trigger is installed.
        assert get(port, "allowed") == b"ok"
        db.execute("DROP TRIGGER reject_effect")
        assert get(port, "effects") == b"6"
    with launch(elf, root) as (port, _, _):
        assert get(port, "effects") == b"6"
        assert get(port, "pair") == b"[6,16]"
        assert get(port, "large") == b"b"*5000
    with closing(sqlite3.connect(root/shard)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("SELECT kind,ordinal FROM memory_outbox ORDER BY revision,ordinal").fetchall() == [
            ("allowed", 0), ("changed", 0), ("reject", 1)]
        assert db.execute("SELECT count(*) FROM memory_commands WHERE idempotency_key='retry'").fetchone() == (1,)
    print("PASS outbox trigger rollback, live schema changes and command replay after restart", flush=True)


def check_kv_reads(elf, root, shard, get, scriptw_metrics):
    def counts():
        metrics = scriptw_metrics(proc)
        return tuple(int(metrics["dd_scriptw_" + key]) for key in
                     ("local_kv_reads", "kv_bridge_reads", "kv_selects", "kv_reply_bytes"))

    with launch(elf, root) as (port, _, proc), closing(sqlite3.connect(root/shard)) as db:
        # w.KV keys "56" and "key" share a shard. Only one can be the
        # scheduler's most recent row. An empty value must survive a round trip.
        assert get(port, "seed-alt") == b""
        assert get(port, "read") == b"data"
        assert counts() == (0, 2, 2, 4)
        assert get(port, "alt") == b""
        assert get(port, "read") == b"data"
        assert counts() == (2, 4, 2, 4)
        with db:
            db.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
            db.execute("UPDATE worker_kv SET value=?,version=(SELECT version FROM state_floor) WHERE key='key'",
                       (b"external",))
        assert get(port, "read") == b"external"
        assert get(port, "read") == b"external"
        assert counts() == (3, 6, 3, 12)
        assert get(port, "delete") == b"null"
        assert get(port, "read") == b"null"
        assert counts() == (3, 8, 4, 12)
        assert get(port, "put") == b"data"
        assert get(port, "read") == b"data"
        assert counts() == (4, 10, 5, 16)
        get(port, "fail", 500)
        assert get(port, "read") == b"data"
        assert counts() == (4, 11, 5, 20)
        # A miss for one key must not hide a different key's empty value.
        with db:
            db.execute("DELETE FROM worker_kv WHERE key='key'")
        assert get(port, "alt") == b""
        assert get(port, "read") == b"null"
        selects = counts()[2]
        assert get(port, "alt") == b""
        assert get(port, "read") == b"null"
        assert counts()[2] == selects
        # A stock SQLite insert invalidates the cached miss.
        with db:
            db.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
            db.execute("INSERT INTO worker_kv SELECT worker,binding,'key',?,encoding,0,"
                       "(SELECT version FROM state_floor) FROM worker_kv WHERE key='56'", (b"new",))
        assert get(port, "read") == b"new"
        assert counts()[2] == selects + 1
    print("PASS same-shard KV reuse, empty values, external writes, delete and retirement", flush=True)


def check_memory_points(elf, root, shard, get, scriptw_metrics):
    def hits():
        metrics = scriptw_metrics(proc)
        return int(metrics["dd_scriptw_memory_point_hits"]), int(metrics["dd_scriptw_local_memory_reads"])

    with launch(elf, root) as (port, _, proc), closing(sqlite3.connect(root/shard)) as db:
        assert get(port, "point") == b"5"
        assert hits() == (0, 0)
        assert get(port, "point") == b"5"
        assert hits() == (1, 1)
        assert get(port, "pair") == b"[5,15]"
        assert get(port, "follow") == b"[5,30]"
        assert hits() == (4, 4)
        # A different item replaces the lane's copy. The scheduler still
        # has both snapshots, so returning to count is a shared hit.
        assert get(port, "large") == b"a"*5000
        assert get(port, "large") == b"a"*5000
        assert get(port, "point") == b"5"
        assert hits() == (6, 5)

        # A commit outside DD must invalidate the offer before it is counted.
        with db:
            db.execute("UPDATE state_floor SET version=version+1 WHERE singleton=1")
            revision, = db.execute("SELECT version FROM state_floor WHERE singleton=1").fetchone()
            db.execute("UPDATE memory_meta SET max_version=? WHERE entity_key='box'", (revision,))
            db.execute("UPDATE memory_state SET value=?,version=? WHERE entity_key='box' AND item_key='count'",
                       (b'{"$dd":1,"o":[],"r":71}', revision))
        assert get(port, "point") == b"71"
        assert hits() == (6, 5)
        assert get(port, "point") == b"71"
        assert hits() == (7, 6)
        assert get(port, "increment") == b"72"
        assert get(port, "point") == b"72"
        assert hits() == (7, 6)
        # After retirement only the scheduler still holds the row.
        get(port, "fail", 500)
        assert get(port, "point") == b"72"
        assert hits() == (8, 6)
        assert get(port, "point") == b"72"
        assert hits() == (9, 7)
    print("PASS local Memory point hits, follow-up reads, cancellation and write invalidation", flush=True)


def check_checkpoints(elf, root, memory_wal, kv_wal, get):
    # SQLite's WAL has a 32-byte header and a 24-byte header per page.
    threshold = 32 + 48 * (24 + 4096)

    def wait_for_checkpoint(path):
        deadline = time.monotonic() + 3
        while path.stat().st_size >= threshold:
            assert time.monotonic() < deadline, path
            time.sleep(0.01)

    with launch(elf, root) as (port, _, _), closing(sqlite3.connect(root/memory_wal.with_suffix(".db"))) as db:
        # Keep a stock SQLite snapshot open beyond the checkpoint threshold.
        db.execute("BEGIN")
        floor = "SELECT version FROM state_floor"
        initial = db.execute(floor).fetchone()
        for count in range(6, 25):
            assert get(port, "increment") == str(count).encode()
        assert db.execute(floor).fetchone() == initial
        assert (root/memory_wal).stat().st_size >= threshold
        db.rollback()
        assert get(port, "increment") == b"25"
        wait_for_checkpoint(root/memory_wal)
        assert db.execute(floor).fetchone()[0] > initial[0]
        for _ in range(24):
            assert get(port, "put") == b"data"
        wait_for_checkpoint(root/kv_wal)
    with launch(elf, root) as (port, _, _):
        assert get(port, "pair") == b"[25,35]"
        assert get(port, "read") == b"data"
        assert get(port, "command") == b"1"
    print("PASS deferred Memory checkpoint, bounded KV log and restart", flush=True)


def check_durability(elf, get, scriptw_metrics):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        root = base/"server"
        root.mkdir(mode=0o700)
        version = 0
        count = 1
        for i, action in enumerate(("put", "delete", "put")):
            with crash_server(elf, root) as (port, private, token):
                def read(path):
                    return get(port, path, host="::1")
                if i == 0:
                    deployment = deploy(private, token)
                else:
                    assert read("read") == expected
                    assert read("large") == b"a"*5000
                    assert json.loads(read("pair")) == [count, count+10]
                assert read("command") == b"1"
                if i == 1:
                    with ThreadPoolExecutor(4) as pool:
                        results = list(pool.map(read, ["increment"]*4))
                    assert sorted(results) == [b"2", b"3", b"4", b"5"], results
                    count = 5
                expected = b"null" if action == "delete" else b"data"
                assert read(action) == expected
            version, wal, memory_wal = check_stock(
                snapshot(root, base/f"stock{i}"), deployment, action == "delete", version, count)
            if i == 0:
                # A torn Memory commit must lose both fields and the command receipt together.
                torn = snapshot(root, base/"memory")
                log = torn/memory_wal
                log.write_bytes(log.read_bytes()[:-47])
                with launch(elf, torn) as (restarted, _, _):
                    assert get(restarted, "pair") == b"[null,null]"
                    assert get(restarted, "large") == b"null"
                    assert get(restarted, "command") == b"1"
                    assert get(restarted, "large") == b"a"*5000
                    assert get(restarted, "pair") == b"[1,11]"
                check_stock(snapshot(torn, base/"checked-memory"), deployment, False, 0, 1)
            if i == 1:
                deleted_version = version
        print("PASS IPv6 listeners, SIGKILL recovery, versions, multi-page Memory, concurrent updates and command replay", flush=True)

        check_kv_reads(elf, snapshot(root, base/"kv"), wal.with_suffix(".db"), get, scriptw_metrics)
        check_checkpoints(elf, snapshot(root, base/"checkpoints"), memory_wal, wal, get)
        shard = memory_wal.with_suffix(".db")
        hot = snapshot(root, base/"hot")
        with launch(elf, hot) as (port, _, proc), ThreadPoolExecutor(8) as pool:
            result = list(pool.map(lambda _: int(get(port, "hot")), range(32)))
            assert sorted(result) == list(range(1, 33)), result
            # w.M.box and these independent entities route to shard 4.
            peers = ["26", "53", "60", "74", "83", "128", "141", "152"]
            assert list(pool.map(lambda key: get(port, "peer/" + key), peers * 2)) == [b"null"] * 16
            counts = scriptw_metrics(proc)
            assert int(counts["dd_memory_pipelined"]) > 0, counts
            assert int(counts["dd_memory_parallel_reads"]) > 0, counts
        with launch(elf, hot) as (port, _, _):
            assert get(port, "hot") == b"33"
        check_memory_points(elf, snapshot(root, base/"points"), shard, get, scriptw_metrics)
        check_outbox_rollback(elf, snapshot(root, base/"trigger"), shard, get)
        data = (root/wal).read_bytes()
        assert len(data) > 32+47
        for mode in ("intact", "torn", "corrupt"):
            cold = snapshot(root, base/mode)
            if mode == "torn":
                (cold/wal).write_bytes(data[:-47])
            if mode == "corrupt":
                (cold/wal).write_bytes(data[:-1]+bytes([data[-1] ^ 1]))
            with launch(elf, cold) as (port, _, _):
                if mode == "corrupt":
                    assert json.loads(get(port, "read", 500))["error"] == "KV storage unavailable"
                else:
                    assert get(port, "read") == (b"null" if mode == "torn" else b"data")
                    assert get(port, "put") == b"data"
                assert get(port, "pair") == b"[5,15]"
                assert get(port, "large") == b"a"*5000
                assert get(port, "command") == b"1"
            if mode == "corrupt":
                assert (cold/wal).read_bytes() == data[:-1]+bytes([data[-1] ^ 1])
            else:
                check_stock(snapshot(cold, base/f"checked-{mode}"), deployment, False,
                            deleted_version if mode == "torn" else version, count)
        print("PASS cold WAL replay, torn commit recovery, checksum rejection and shard isolation", flush=True)
