#!/usr/bin/env python3
"""Exercise acknowledged KV and memory transactions across SIGKILL in a disposable store."""

import argparse
from contextlib import closing, ExitStack
import http.client
import sqlite3
import select
import sys
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, path, *, worker=None, payload=None, method=None):
    headers = {"Authorization": "Bearer crash-recovery-probe"}
    if worker:
        headers["Host"] = f"{worker}.example.com"
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    command = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", body, headers, method=method
    )
    with urllib.request.urlopen(command, timeout=10) as response:
        return json.loads(response.read())


# These distinct keys share a shard for parallel.STATE. They let us verify
# every result independently after a grouped commit and a hard restart.
KEYS = ["0", "29", "66", "85", "129", "146", "157", "212"]
# parallel.ROOMS on the same shard as parallel.STATE key 0.
ROOM_KEYS = ["57", "86", "118", "122", "126", "165", "172"]
PARALLEL = """
let busy = false;
export default {
  async fetch(req, env) {
    if (busy) throw new Error("concurrent fetches on one instance");
    busy = true;
    try {
      const key = req.headers.get("x-key");
      if (req.url.endsWith("/group")) {
        const room = env.ROOMS.get(key);
        if (req.method === "GET") return Response.json(await room.read(tx => tx.get("owner")));
        return Response.json(await room.atomic(tx => {
          if (tx.get("owner")) throw new Error("duplicate mutation");
          tx.put("owner", key);
          return key;
        }));
      }
      if (req.url.endsWith("/increment")) {
        const value = await env.ROOMS.get(key).atomic(tx => {
          const n = (tx.get("count") ?? 0) + 1;
          tx.put("count", n);
          return n;
        });
        return Response.json({ value });
      }
      if (req.url.endsWith("/point-key")) {
        return Response.json({ value: await env.ROOMS.get(key).read(tx => tx.get("count")) });
      }
      if (req.url.endsWith("/point")) {
        return Response.json({ value: await env.ROOMS.get("shared").read(tx => tx.get("count")) });
      }
      if (req.url.endsWith("/set")) {
        const value = req.headers.get("x-value");
        await env.STATE.put(key, value);
        return Response.json({ value });
      }
      if (req.method === "PUT") {
        await env.STATE.put(key, await req.text());
        // Every lane leaves the KV batch with its own position. Switch
        // directly to a Memory lookup and warm the same key on all lanes.
        await env.ROOMS.get("shared").read(tx => tx.get("count"));
      }
      if (req.method === "DELETE") await env.STATE.delete(key);
      return Response.json({ key, value: await env.STATE.get(key) });
    } finally { busy = false; }
  }
};
"""


def metrics(private):
    command = urllib.request.Request(f"http://127.0.0.1:{private}/metrics",
                                     headers={"Authorization": "Bearer crash-recovery-probe"})
    with urllib.request.urlopen(command, timeout=10) as response:
        return {key: int(value) for key, value in
                (line.split() for line in response.read().decode().splitlines() if line.startswith("dd_"))}


def parallel_round(directory, public, private, method, present):
    with ExitStack() as stack:
        clients = [stack.enter_context(closing(http.client.HTTPConnection(
            "127.0.0.1", public, timeout=15))) for _ in KEYS]
        # The server may finish a full-sync commit faster than the next
        # handler can suspend. Hold SQLite's writer lock until the requests
        # actually reach the shard, independent of CPU and disk speeds.
        with ExitStack() as locks:
            if method != "GET":
                before = metrics(private)["dd_kv_group_commits"]
                shards = list((Path(directory) / "data/state").glob("shard-*.db"))
                assert shards, "expected the preceding read to open the shard"
                for shard in shards:
                    db = locks.enter_context(closing(sqlite3.connect(shard)))
                    db.execute("BEGIN IMMEDIATE")
            for key, client in zip(KEYS, clients):
                client.request(method, "/", ("value-" + key).encode() if method == "PUT" else None,
                               {"Host": "parallel.example.com", "X-Key": key})
            if method != "GET":
                deadline = time.monotonic() + 3
                while (pending := metrics(private)["dd_kv_pending_writes"]) != len(KEYS):
                    assert time.monotonic() < deadline, f"only {pending} writes reached the shard"
                    time.sleep(0.005)
        for key, client in zip(KEYS, clients):
            reply = client.getresponse()
            body = reply.read()
            assert reply.status == 200 and json.loads(body) == {
                "key": key, "value": "value-" + key if present else None
            }, (method, key, body)
    if method != "GET":
        counters = metrics(private)
        assert counters["dd_kv_group_commits"] > before, counters
        assert counters["dd_scriptw_parallel_requests"] > 1, counters


def grouped_memory(public, private, directory, write):
    with ExitStack() as stack:
        def send(key, method, path):
            client = stack.enter_context(closing(http.client.HTTPConnection(
                "127.0.0.1", public, timeout=5)))
            client.request(method, path, headers={"Host": "parallel.example.com",
                                                  "X-Key": key, "X-Value": "value-0"})
            return client

        if write:
            # Queue the snapshots behind one stalled write. This makes the
            # independent commits arrive together even on a fast filesystem.
            before = metrics(private)["dd_memory_group_commits"]
            waiting = directory / "sync-waiting"
            (directory / "hold-sync").touch()
            writer = send("0", "GET", "/set")
            deadline = time.monotonic() + 5
            while not waiting.exists():
                assert time.monotonic() < deadline, "writer did not reach sync"
                time.sleep(0.001)
            try:
                clients = [send(key, "PUT", "/group") for key in ROOM_KEYS]
                while metrics(private)["dd_memory_pending"] != len(clients):
                    assert time.monotonic() < deadline, "snapshots did not reach the shard"
                    time.sleep(0.001)
            finally:
                waiting.unlink()
            assert json.loads(writer.getresponse().read()) == {"value": "value-0"}
        else:
            clients = [send(key, "GET", "/group") for key in ROOM_KEYS]
        for key, client in zip(ROOM_KEYS, clients):
            reply = client.getresponse()
            body = reply.read()
            assert reply.status == 200 and json.loads(body) == key, (key, body)
        if write:
            assert metrics(private)["dd_memory_group_commits"] > before


def blocked_commit(public, private, directory):
    # For parallel.STATE, key 1 is on another shard than key 0. Warm both.
    with ExitStack() as stack:
        def send(key, value=None, path="/"):
            client = stack.enter_context(closing(http.client.HTTPConnection(
                "127.0.0.1", public, timeout=5)))
            headers = {"Host": "parallel.example.com", "X-Key": key}
            if value is not None:
                headers["X-Value"] = value
            client.request("GET", "/set" if value is not None else path, headers=headers)
            return client

        def check(client, expected):
            response = client.getresponse()
            body = response.read()
            assert response.status == 200 and json.loads(body)["value"] == expected, body

        # A writer stalled in fsync must keep another warm lane from
        # returning its previously cached miss.
        waiting = directory / "sync-waiting"
        (directory / "hold-sync").touch()
        writer = send("shared", path="/increment")
        deadline = time.monotonic() + 5
        while not waiting.exists():
            assert time.monotonic() < deadline, "Memory commit did not reach sync"
            time.sleep(0.001)
        try:
            reader = send("0", path="/point")
            # Two objects in parallel.ROOMS on shards 0 and 19. The stalled
            # commit blocks its own reader but must not block another writer.
            check(send("independent", path="/increment"), 1)
            assert not select.select([reader.sock], [], [], 0.05)[0]
        finally:
            waiting.unlink()
        check(writer, 1)
        check(reader, 1)

        def wait_pipeline(start, count):
            deadline = time.monotonic() + 1
            while metrics(private)["dd_memory_pipelined"] < start + count:
                assert time.monotonic() < deadline, "dependent callbacks did not run during the stall"
                time.sleep(0.002)

        # The next four increments should execute while sync is held.
        # Neither the writers nor a same-object reader can publish yet.
        start = metrics(private)["dd_memory_pipelined"]
        (directory / "hold-sync").touch()
        leader = send("shared", path="/increment")
        deadline = time.monotonic() + 1
        while not waiting.exists():
            assert time.monotonic() < deadline, "leader did not reach sync"
            time.sleep(0.001)
        try:
            followers = [send("shared", path="/increment") for _ in range(4)]
            wait_pipeline(start, len(followers))
            reader = send("0", path="/point")
            # Object 11 is independent but on the same shard as shared.
            check(send("11", path="/point-key"), None)
            assert not select.select([c.sock for c in [leader, *followers, reader]], [], [], 0.02)[0]
        finally:
            waiting.unlink()
        check(leader, 2)
        assert sorted(json.loads(c.getresponse().read())["value"] for c in followers) == [3, 4, 5, 6]
        check(reader, 6)

        # Hold SQLite's writer lock long enough to queue the chain. A
        # rejected first write must discard all predicted values and free
        # the warm lanes, including continuations still running on a core.
        with closing(sqlite3.connect(directory / "data/state/shard-00.db")) as db:
            db.execute("""CREATE TRIGGER reject_leader BEFORE INSERT ON memory_meta
                       WHEN NEW.entity_key='shared' BEGIN SELECT RAISE(ABORT,'test'); END""")
            db.execute("BEGIN IMMEDIATE")
            start = metrics(private)["dd_memory_pipelined"]
            try:
                chain = [send("shared", path="/increment") for _ in range(5)]
                wait_pipeline(start, len(chain) - 1)
            finally:
                db.rollback()
            for client in chain:
                response = client.getresponse()
                assert response.status == 500, (response.status, response.read())
                response.read()
            db.execute("DROP TRIGGER reject_leader")
        check(send("0", path="/point"), 6)
        check(send("shared", path="/increment"), 7)

        # Repeat a write and then overwrite it. The repeated request
        # must commit again before it can return its earlier result.
        for _ in range(2):
            check(send("0", "committing"), "committing")
        check(send("0", "value-0"), "value-0")
        check(send("1", "other"), "other")
        for _ in range(2):
            check(send("0"), "value-0")
        (directory / "hold-sync").touch()
        writer = send("0", "committing")
        deadline = time.monotonic() + 5
        while not waiting.exists():
            assert time.monotonic() < deadline, "shard did not reach fsync"
            time.sleep(0.001)
        try:
            reads = [send("0")]
            check(send("1"), "other")
            # Fill the remaining slots, then exceed capacity. A probe must
            # still get a response and no same-shard read may overtake PUT.
            reads.extend(send("0") for _ in range(9))
            assert request(public, "/healthz")["ok"]
            assert not select.select([c.sock for c in [writer, *reads]], [], [], 0)[0]
        finally:
            waiting.unlink()
        check(writer, "committing")
        for client in reads:
            check(client, "committing")
        check(send("0", "value-0"), "value-0")

        # An admitted transaction must finish, even if its caller times
        # out. A mutation still waiting for the shard must never start.
        (directory / "hold-sync").touch()
        admitted = send("0", "admitted")
        deadline = time.monotonic() + 5
        while not waiting.exists():
            assert time.monotonic() < deadline, "second commit did not reach sync"
            time.sleep(0.001)
        try:
            queued = send("0", "expired").getresponse()
            assert queued.status == 504, queued.read()
            queued.read()
            assert request(public, "/healthz")["ok"]
        finally:
            waiting.unlink()
        completed = admitted.getresponse()
        assert completed.status == 504, completed.read()
        completed.read()
        check(send("0"), "admitted")
        check(send("0", "value-0"), "value-0")
    print("PASS: another shard and health probes progressed during a blocked commit")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    arguments = parser.parse_args()
    binary = arguments.server.resolve(strict=True)
    public_port, private_port = free_port(), free_port()
    source = """
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === '/memory') {
      const memory = env.MEMORY.get('entity');
      if (request.method === 'PUT') {
        return Response.json(await memory.atomic((tx) => {
          const count = (tx.get('count') ?? 0) + 42;
          tx.put('count', count);
          return { count, committed: true };
        }, { idempotencyKey: 'increment' }));
      }
      if (request.method === 'DELETE') {
        await memory.atomic((tx) => tx.delete('count'));
      }
      return Response.json(await memory.read((snapshot) => snapshot.get('count')));
    }
    if (request.method === 'PUT') {
      await env.STATE.put('record', { committed: true, count: 42 });
    }
    if (request.method === 'DELETE') await env.STATE.delete('record');
    return Response.json(await env.STATE.get('record'));
  },
};
"""
    with tempfile.TemporaryDirectory(prefix="dd-crash-recovery-") as directory:
        with open(Path(directory) / "server.log", "w+") as log:
            server = None
            sync_env = {}
            if sys.platform == "linux":
                fixture = Path(__file__).resolve().parents[1] / "tests" / "hold-shard-sync.c"
                library = Path(directory) / "hold-shard-sync.so"
                subprocess.run(["cc", "-shared", "-fPIC", str(fixture), "-o", str(library)], check=True)
                sync_env = {"LD_PRELOAD": str(library), "DD_SCRIPTW_TIMEOUT_MS": "1500"}
            try:
                for generation in range(5):
                    server = subprocess.Popen(
                        [str(binary), "--bind-public-addr", f"127.0.0.1:{public_port}",
                         "--bind-private-addr", f"127.0.0.1:{private_port}",
                         "--private-token", "crash-recovery-probe"],
                        cwd=directory, stdout=log, stderr=log,
                        env={**os.environ, **(sync_env if generation == 0 else {}), "DD_OTEL_ENABLED": "false",
                             "DD_DATA_DIR": str(Path(directory) / "data"),
                             "DD_SCRIPTW_THREADS": "3" if generation != 1 else "1"},
                    )
                    deadline = time.monotonic() + 20
                    while True:
                        if server.poll() is not None or time.monotonic() >= deadline:
                            log.seek(0)
                            raise RuntimeError(f"server failed to become ready:\n{log.read()}")
                        try:
                            request(private_port, "/readyz")
                            break
                        except (urllib.error.URLError, TimeoutError):
                            time.sleep(0.05)
                    if generation == 0:
                        for worker in ["writer", "neighbor"]:
                            request(private_port, "/v1/deploy", payload={
                                "name": worker, "source": source,
                                "config": {"public": True, "bindings": [
                                    {"type": "kv", "binding": "STATE"},
                                    {"type": "memory", "binding": "MEMORY"},
                                ]},
                            })
                        assert request(public_port, "/", worker="writer", method="PUT") == {
                            "committed": True, "count": 42
                        }
                    elif generation == 1:
                        assert request(public_port, "/", worker="writer") == {
                            "committed": True, "count": 42
                        }, "acknowledged value was lost after SIGKILL"
                        assert request(public_port, "/", worker="writer", method="DELETE") is None
                    elif generation == 2:
                        assert request(public_port, "/", worker="writer") is None, "acknowledged deletion was lost"
                        assert request(public_port, "/memory", worker="writer", method="PUT") == {
                            "count": 42, "committed": True
                        }
                    elif generation == 3:
                        assert request(public_port, "/memory", worker="writer") == 42, "acknowledged memory transaction was lost"
                        assert request(public_port, "/memory", worker="writer", method="PUT") == {
                            "count": 42, "committed": True
                        }, "idempotent command executed again after restart"
                        assert request(public_port, "/memory", worker="writer", method="DELETE") is None
                    else:
                        assert request(public_port, "/memory", worker="writer") is None, "acknowledged memory deletion was lost"
                        assert request(public_port, "/", worker="neighbor") is None, "worker KV namespaces overlap"
                        assert request(public_port, "/memory", worker="neighbor") is None, "worker memory namespaces overlap"
                    if generation == 0:
                        request(private_port, "/v1/deploy", payload={
                            "name": "parallel", "source": PARALLEL,
                            "config": {"public": True, "runtime": "scriptw",
                                       "bindings": [{"type": "kv", "binding": "STATE"},
                                                    {"type": "memory", "binding": "ROOMS"}]},
                        })
                        parallel_round(directory, public_port, private_port, "GET", False)
                        parallel_round(directory, public_port, private_port, "PUT", True)
                        if sync_env:
                            blocked_commit(public_port, private_port, Path(directory))
                            grouped_memory(public_port, private_port, Path(directory), True)
                    elif generation == 1:
                        if sync_env:
                            grouped_memory(public_port, private_port, Path(directory), False)
                        parallel_round(directory, public_port, private_port, "GET", True)
                        parallel_round(directory, public_port, private_port, "DELETE", False)
                    elif generation == 2:
                        parallel_round(directory, public_port, private_port, "GET", False)
                    # Persist through Scriptw, kill the process, then open
                    # the same entity and replay its command in both VMs.
                    if generation in (2, 3):
                        if generation == 3:
                            assert request(public_port, "/memory", worker="handoff") == 42
                        config = {"public": True, "bindings": [
                            {"type": "kv", "binding": "STATE"},
                            {"type": "memory", "binding": "MEMORY"},
                        ]}
                        if generation == 2:
                            config["runtime"] = "scriptw"
                        request(private_port, "/v1/deploy", payload={
                            "name": "handoff", "source": source, "config": config,
                        })
                        assert request(public_port, "/memory", worker="handoff", method="PUT") == {
                            "count": 42, "committed": True,
                        }
                        assert request(public_port, "/memory", worker="handoff") == 42
                    server.kill()
                    server.wait(timeout=10)
                    server = None
            finally:
                if server is not None:
                    server.kill()
                    server.wait(timeout=10)
    print("PASS: grouped Scriptw and individual KV/memory writes and deletes survive SIGKILL; commands replay once and worker namespaces remain isolated")


if __name__ == "__main__":
    main()
