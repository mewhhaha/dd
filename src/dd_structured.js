// Both runtimes persist the same v1 graph format. Byte conversions are
// supplied by the embedding runtime.
globalThis.__dd_codec = function (bytesToBase64, base64ToBytes, DOMException) {
  function encodeStructured(root) {
    const objs = [];
    const seen = new Map();
    function walk(v) {
      if (v === undefined) return { $t: "u" };
      if (v === null) return null;
      const t = typeof v;
      if (t === "boolean" || t === "string") return v;
      if (t === "number") {
        if (Number.isNaN(v)) return { $t: "nan" };
        if (v === Infinity) return { $t: "inf" };
        if (v === -Infinity) return { $t: "ninf" };
        if (Object.is(v, -0)) return { $t: "nz" };
        return v;
      }
      if (t === "bigint") return { $t: "bi", v: String(v) };
      if (t !== "object") throw new DOMException("Value cannot be cloned", "DataCloneError");
      if (seen.has(v)) return { $t: "ref", id: seen.get(v) };
      const id = objs.length;
      seen.set(v, id);
      objs.push(null);
      if (v instanceof Date) {
        objs[id] = { $t: "date", v: v.getTime() };
      } else if (v instanceof RegExp) {
        objs[id] = { $t: "re", s: v.source, f: v.flags };
      } else if (v instanceof Uint8Array) {
        objs[id] = { $t: "u8", v: bytesToBase64(v) };
      } else if (v instanceof ArrayBuffer) {
        objs[id] = { $t: "ab", v: bytesToBase64(new Uint8Array(v)) };
      } else if (v instanceof Map) {
        const entries = [];
        for (const [mk, mv] of v.entries()) entries.push([walk(mk), walk(mv)]);
        objs[id] = { $t: "map", e: entries };
      } else if (v instanceof Set) {
        const items = [];
        for (const sv of v.values()) items.push(walk(sv));
        objs[id] = { $t: "set", e: items };
      } else if (Array.isArray(v)) {
        const arr = [];
        for (let i = 0; i < v.length; i++) arr.push(walk(v[i]));
        objs[id] = { $t: "arr", e: arr };
      } else {
        const entries = [];
        for (const k of Object.keys(v)) entries.push([k, walk(v[k])]);
        objs[id] = { $t: "obj", e: entries };
      }
      return { $t: "ref", id };
    }
    const val = walk(root);
    return JSON.stringify({ $dd: 1, o: objs, r: val });
  }

  function decodeStructured(text) {
    if (text === null || text === undefined) return null;
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== "object" || parsed.$dd !== 1) return parsed;
    const rawObjs = parsed.o || [];
    const made = new Array(rawObjs.length);
    for (let i = 0; i < rawObjs.length; i++) {
      const o = rawObjs[i];
      if (o.$t === "date") made[i] = new Date(o.v);
      else if (o.$t === "re") made[i] = new RegExp(o.s, o.f);
      else if (o.$t === "u8") made[i] = base64ToBytes(o.v);
      else if (o.$t === "ab") made[i] = base64ToBytes(o.v).buffer;
      else if (o.$t === "map") made[i] = new Map();
      else if (o.$t === "set") made[i] = new Set();
      else if (o.$t === "arr") made[i] = [];
      else made[i] = {};
    }
    function rev(v) {
      if (v === null || typeof v !== "object") return v;
      switch (v.$t) {
        case "u": return undefined;
        case "nan": return NaN;
        case "inf": return Infinity;
        case "ninf": return -Infinity;
        case "nz": return -0;
        case "bi": return BigInt(v.v);
        case "ref": return made[v.id];
        default: return v;
      }
    }
    for (let i = 0; i < rawObjs.length; i++) {
      const o = rawObjs[i];
      if (o.$t === "map") {
        for (const [mk, mv] of o.e) made[i].set(rev(mk), rev(mv));
      } else if (o.$t === "set") {
        for (const sv of o.e) made[i].add(rev(sv));
      } else if (o.$t === "arr") {
        for (const av of o.e) made[i].push(rev(av));
      } else if (o.$t === "obj") {
        for (const [key, value] of o.e) {
          Object.defineProperty(made[i], key, {
            value: rev(value), enumerable: true, writable: true, configurable: true
          });
        }
      }
    }
    return rev(parsed.r);
  }

  return { encodeStructured, decodeStructured };
};
