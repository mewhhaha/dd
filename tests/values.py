"""Store random structured values in Memory and check every detail of the copies."""
import base64
from contextlib import closing
import json
import os
import random
import sqlite3
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from reads import TOKEN, port, request, start, stop

ROOT = Path(__file__).resolve().parents[1]
WORKER = r"""
let seed = 1;
const rnd = n => { seed = (Math.imul(seed, 1103515245) + 12345) >>> 0; return (seed >>> 8) % n; };
const pick = list => list[rnd(list.length)];
const names = ["a", "b", "id", "0", "7", "é", "__proto__", "toJSON", "$t", "$dd", "x y", "", "\u001e", "constructor"];
const plain = [0, 1, -5, 1.5, 1e21, 1e-7, 4294967296, "", "text", "é 😀", '"\\\n\u0001', "\u001e", "\ud800", "a\0b", true, false, null];
const odd = [undefined, NaN, -0, Infinity, -Infinity, 12345678901234567890n];
class Point { constructor(x) { this.x = x; } get double() { return 2 * this.x; } }
function set(target, key, value, how = {}) { Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true, ...how }); }

// Mostly plain data, with a rare exception somewhere inside.
function make(depth, seen, rare) {
  if (rare && rnd(6) === 0) {
    const kind = rnd(10);
    if (kind === 0 && seen.length) return pick(seen);
    if (kind === 1) return new Date(rnd(1e9));
    if (kind === 2) return new Map([[make(0, seen, rare), 1], ["k", make(depth && depth - 1, seen, rare)]]);
    if (kind === 3) return new Set([1, "1"]);
    if (kind === 4) return new Uint8Array([rnd(256), 0, 255]);
    if (kind === 5) return new Point(rnd(9));
    if (kind === 6) return /a+/gi;
    if (kind === 7) { const list = [1, , 3]; list.length = 3 + rnd(3); return list; }
    if (kind === 8) { const list = [1, 2]; list.label = "own"; return list; }
    return pick(odd);
  }
  if (!depth || rnd(3) === 0) return pick(plain);
  if (rnd(2)) {
    const list = [];
    seen.push(list);
    for (let i = rnd(6); i > 0; i--) list.push(make(depth - 1, seen, rare));
    return list;
  }
  const object = rare && rnd(20) === 0 ? Object.create(null) : {};
  seen.push(object);
  const many = rnd(10) === 0;
  for (let i = many ? 9 + rnd(30) : rnd(5); i > 0; i--) set(object, many ? "key" + rnd(50) : pick(names), make(many ? 0 : depth - 1, seen, rare));
  if (rnd(8) === 0) { const key = Object.keys(object)[0]; if (key !== undefined) { delete object[key]; set(object, key, "again"); } }
  if (rare && rnd(15) === 0) set(object, "hidden", 1, { enumerable: false });
  if (rare && rnd(15) === 0) Object.defineProperty(object, "getter", { get: () => [1], enumerable: true });
  if (rare && rnd(15) === 0) object[Symbol("s")] = 1;
  if (rnd(10) === 0) Object.freeze(object);
  return object;
}

// Text that has every detail a structured clone keeps, and no more.
function show(value, ids = new Map()) {
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "bigint") return value + "n";
  if (value === null || typeof value !== "object") return Object.is(value, -0) ? "-0" : String(value);
  if (ids.has(value)) return "#" + ids.get(value);
  ids.set(value, ids.size);
  if (value instanceof Date) return "Date" + value.getTime();
  if (value instanceof RegExp) return String(value);
  if (value instanceof Uint8Array) return "Bytes" + [...value];
  if (value instanceof Map) return "Map{" + [...value].map(([k, v]) => show(k, ids) + "=>" + show(v, ids)) + "}";
  if (value instanceof Set) return "Set{" + [...value].map(v => show(v, ids)) + "}";
  const body = Object.keys(value).map(key => JSON.stringify(key) + ":" + show(value[key], ids));
  return Array.isArray(value) ? "[" + value.length + "|" + body + "]" : "{" + body + "}";
}

// What JSON cannot say about a copy: ordinary, extensible, plain properties.
function ordinary(value, seen = new Set()) {
  if (value === null || typeof value !== "object" || seen.has(value)) return true;
  seen.add(value);
  if (value instanceof Map || value instanceof Set || value instanceof Date || value instanceof RegExp || ArrayBuffer.isView(value)) return true;
  if (Object.getPrototypeOf(value) !== (Array.isArray(value) ? Array.prototype : Object.prototype) || !Object.isExtensible(value)) return false;
  return Object.keys(value).every(key => {
    const own = Object.getOwnPropertyDescriptor(value, key);
    return own.writable && own.configurable && ordinary(own.value, seen);
  });
}

export default {
  async fetch(request, { ROOM }) {
    const url = new URL(request.url), id = url.searchParams.get("id");
    if (url.pathname === "/atob") {
      return Response.json((await request.json()).map(text => {
        try { return [...atob(text)].map(c => c.charCodeAt(0)); } catch (error) { return error.name; }
      }));
    }
    const room = ROOM.get(ROOM.idFromName("values" + id % 32));
    if (url.pathname === "/fixed") {
      const shared = { n: 1 }, loop = [1];
      loop.push(loop);
      const list = [{ a: shared, b: shared }, loop, { $dd: 1, o: [], r: 5 }, { $t: "u" }, [{ $dd: 1 }],
        { toJSON: 5, nested: { toJSON: "text" } }, JSON.parse('{"__proto__":{"x":1}}'), "", {}, 5e-324, [], [[]], "\u001e", { "\u001e": "\u001e" }];
      const wrong = [];
      for (const [i, value] of list.entries()) {
        await room.atomic(tx => { tx.put("one", value); });
        const copy = await room.read(tx => tx.get("one"));
        if (show(copy) !== show(value) || !ordinary(copy)) wrong.push([i, show(value), show(copy)]);
      }
      // A stored value is a snapshot, inside the transaction and after it.
      const live = { n: 1, list: [1] };
      const inside = await room.atomic(tx => {
        tx.put("live", live);
        live.n = 2;
        live.list.push(2);
        const seen = tx.get("live");
        seen.n = 9;
        return [seen.list.length, tx.get("live").n];
      });
      const outside = await room.read(tx => tx.get("live"));
      const thrown = [];
      for (const value of [() => 1, Symbol("s"), { f() {} }, [Symbol("s")]]) {
        try { await room.atomic(tx => { tx.put("bad", value); }); thrown.push("stored"); } catch (error) { thrown.push(error.name); }
      }
      return Response.json({ wrong, inside, outside, thrown });
    }
    seed = Number(id);
    const wrong = [];
    // One to four keys, with deletes, commit together and are read one by
    // one or as a list. Requests share an entity, so they find old keys.
    const wanted = new Map();
    const count = 1 + rnd(3);
    await room.atomic(tx => {
      for (const { key } of tx.list()) if (rnd(4)) tx.delete(key);
      for (let i = 0; i < count; i++) {
        const key = "k" + rnd(8) + pick(["", "é", " "]);
        const value = make(3, [], rnd(2) === 0);
        tx.put(key, value);
        wanted.set(key, show(value));
      }
    });
    const found = await room.read(tx => rnd(2) ? [...wanted.keys()].map(key => [key, tx.get(key)])
      : tx.list({ prefix: "k" }).filter(row => wanted.has(row.key)).map(row => [row.key, row.value]));
    if (found.length !== wanted.size) wrong.push([found.length, wanted.size]);
    for (const [key, value] of found) {
      if (show(value) !== wanted.get(key) || !ordinary(value)) wrong.push([key, wanted.get(key).slice(0, 300), show(value).slice(0, 300)]);
    }
    return Response.json(wrong);
  },
};
"""


def expected(text):
    """The forgiving decoder of the Infra Standard."""
    text = "".join(c for c in text if c not in "\t\n\f\r ")
    if len(text) % 4 == 0:
        text = text[:-2] if text.endswith("==") else text[:-1] if text.endswith("=") else text
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    if len(text) % 4 == 1 or any(c not in alphabet for c in text):
        return "InvalidCharacterError"
    return list(base64.b64decode(text + "=" * (-len(text) % 4)))


def post(number, path, body):
    import http.client
    with closing(http.client.HTTPConnection("127.0.0.1", number, timeout=20)) as client:
        client.request("POST", path, json.dumps(body), {"Host": "reads.example.com"})
        return json.loads(client.getresponse().read())


def main():
    with TemporaryDirectory() as temp:
        work = Path(temp)
        (work / "worker.js").write_text(WORKER)
        public, private = port(), port()
        process = start(work, public, private)
        try:
            env = {**os.environ, "DD_PRIVATE_TOKEN": TOKEN}
            subprocess.run([ROOT / "out/dd", "--server", f"http://127.0.0.1:{private}", "deploy", "reads", "worker.js", "--public",
                            "--memory-binding", "ROOM"], cwd=work, env=env, check=True, stdout=subprocess.DEVNULL)
            fixed = json.loads(request(public, "/fixed?id=0"))
            assert fixed == {"wrong": [], "inside": [1, 1], "outside": {"n": 1, "list": [1]}, "thrown": ["DataCloneError"] * 4}, fixed
            for i in range(1, 801):
                wrong = json.loads(request(public, f"/random?id={i}"))
                assert wrong == [], (i, wrong[:3])
            rng = random.Random(1)
            texts = ["", "=", "==", "a", "ab", "abc", "abcd", "ab=", "ab==", "abc=", "abc==", "a=b=", "ab cd", " a b = = ", "ab\u00e9d", "ab\u0141d", "a-_d"]
            for _ in range(2000):
                text = base64.b64encode(rng.randbytes(rng.randrange(12))).decode()
                text = text.rstrip("=") if rng.random() < .5 else text
                for _ in range(rng.choice([0, 0, 1, 2])):
                    at = rng.randrange(len(text) + 1)
                    text = text[:at] + rng.choice(["=", " ", "\n", "-", "A", "z", "\u00e9", "/"]) + text[at:]
                texts.append(text)
            for text, found in zip(texts, post(public, "/atob", texts), strict=True):
                assert found == expected(text), (text, found, expected(text))
        finally:
            stop(process)
        # Plain data is stored as plain JSON, everything else as a graph.
        kinds = {True: 0, False: 0}
        for file in work.glob("**/shard-*.db"):
            with closing(sqlite3.connect(file)) as db:
                for value, in db.execute("SELECT value FROM memory_state WHERE deleted = 0"):
                    stored = json.loads(value)
                    kinds[isinstance(stored, dict) and stored.get("$dd") == 1 and "r" in stored] += 1
        assert min(kinds.values()) > 10, kinds
    print("PASS structured values and base64")


if __name__ == "__main__":
    main()
