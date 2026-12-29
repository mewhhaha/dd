import assert from "node:assert/strict";
import { test } from "node:test";
import "../src/dd_structured.js";

const { encodeStructured: encode, decodeStructured: decode } = globalThis.__dd_codec(
  bytes => Buffer.from(bytes).toString("base64"),
  text => Uint8Array.from(Buffer.from(text, "base64")),
  DOMException,
);

test("v1 dense array records still round-trip unchanged", () => {
  const record = '{"$dd":1,"o":[{"$t":"arr","e":[1,{"$t":"u"},{"$t":"ref","id":0}]}],"r":{"$t":"ref","id":0}}';
  const value = decode(record);
  assert.equal(value.length, 3);
  assert.equal(value[0], 1);
  assert.ok(Object.hasOwn(value, 1));
  assert.equal(value[1], undefined);
  assert.equal(value[2], value);
  assert.equal(encode(value), record);
});

test("array holes, explicit undefined, cycles and own string properties survive", () => {
  const a = new Array(8);
  a[1] = undefined;
  a[3] = { n: 1 };
  a[4] = a;
  a.label = a[3];
  a["01"] = "named";
  Object.defineProperty(a, "__proto__", { value: a, enumerable: true });
  Object.defineProperty(a, "6", { value: 42 });
  const copy = decode(encode(a));
  assert.deepEqual(copy, structuredClone(a));
  assert.equal(Object.getPrototypeOf(copy), Array.prototype);
  assert.equal(copy.label, copy[3]);
  assert.equal(copy.__proto__, copy);
  assert.equal(copy[4], copy);
  assert.equal(copy.length, 8);
  assert.deepEqual(Object.keys(copy), ["1", "3", "4", "label", "01", "__proto__"]);
});

test("array cloning snapshots keys and length without reading inherited values", () => {
  const a = [0, 1, 2];
  const proto = Object.create(Array.prototype);
  Object.defineProperty(proto, "1", { get() { throw new Error("inherited read"); } });
  Object.setPrototypeOf(a, proto);
  Object.defineProperty(a, "0", {
    get() { delete a[1]; a.length = 1; a.added = true; return "first"; },
  });
  const copy = decode(encode(a));
  assert.equal(copy.length, 3);
  assert.deepEqual(Object.keys(copy), ["0"]);
  assert.equal(copy[0], "first");
});

test("sparse records retain the dense prefix and final index without encoding holes", () => {
  const a = [1];
  a[99999] = a;
  const record = encode(a);
  // Older decoders iterate e and would silently truncate an iterable prefix.
  assert.equal(Array.isArray(JSON.parse(record).o[0].e), false);
  assert.ok(record.length < 512);
  const copy = decode(record);
  assert.equal(copy.length, 100000);
  assert.deepEqual(Object.keys(copy), ["0", "99999"]);
  assert.equal(copy[0], 1);
  assert.equal(copy[99999], copy);
});
