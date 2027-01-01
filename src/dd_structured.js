// Keep the persisted v1 graph format. Byte conversions are
// supplied by the embedding runtime.
// isTree tells whether JSON represents a value exactly. Such values are stored
// as plain JSON, which decoders of every version accept.
globalThis.__dd_codec = function (bytesToBase64, base64ToBytes, DOMException, isTree = () => false) {
  const { parse, stringify } = JSON;
  const arrayPrototype = Array.prototype;
  // Only restore built-in views available in this runtime. Persist names so
  // workers with different sets of supported constructors can share records.
  const viewNames = ["Int8Array", "Uint8Array", "Uint8ClampedArray", "Int16Array", "Uint16Array",
    "Int32Array", "Uint32Array", "Float32Array", "Float64Array", "Float16Array",
    "BigInt64Array", "BigUint64Array", "DataView"];
  const views = new Map();
  for (const name of viewNames) {
    const ctor = globalThis[name];
    if (typeof ctor === "function") views.set(name, ctor);
  }

  function encodeStructured(root) {
    // JSON calls toJSON, a structured clone does not. $dd marks a graph.
    if (isTree(root) && arrayPrototype.toJSON === undefined && root?.$dd === undefined) return stringify(root);
    return encodeGraph(root);
  }

  function encodeGraph(root) {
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
        objs[id] = { $t: "date", v: walk(v.getTime()) };
      } else if (v instanceof RegExp) {
        objs[id] = { $t: "re", s: v.source, f: v.flags };
      } else if (ArrayBuffer.isView(v)) {
        let kind;
        for (const name of viewNames) {
          const ctor = views.get(name);
          if (ctor && v instanceof ctor) { kind = name; break; }
        }
        if (!kind) throw new DOMException("Unsupported buffer view", "DataCloneError");
        const buffer = walk(v.buffer);
        objs[id] = { $t: "view", kind, buffer, offset: v.byteOffset,
          length: kind === "DataView" ? v.byteLength : v.length };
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
        // Snapshot length and enumerable keys before reading any getters.
        const length = v.length;
        const prefix = [];
        const props = [];
        for (const key of Object.keys(v)) {
          // A previous getter may have deleted a later property.
          if (!Object.hasOwn(v, key)) continue;
          const value = walk(v[key]);
          if (key === String(prefix.length)) prefix.push(value);
          else props.push([key, value]);
        }
        // Preserve the v1 dense encoding. Older decoders iterate e directly,
        // so an extended record must reject instead of yielding a partial array.
        const entries = prefix.length === length && !props.length ? prefix : { length, prefix, props };
        objs[id] = { $t: "arr", e: entries };
      } else {
        const entries = [];
        for (const k of Object.keys(v)) entries.push([k, walk(v[k])]);
        objs[id] = { $t: "obj", e: entries };
      }
      return { $t: "ref", id };
    }
    const val = walk(root);
    return stringify({ $dd: 1, o: objs, r: val });
  }

  function decodeStructured(text) {
    if (text === null || text === undefined) return null;
    const parsed = parse(text);
    if (!parsed || typeof parsed !== "object" || parsed.$dd !== 1) return parsed;
    const rawObjs = parsed.o || [];
    const made = new Array(rawObjs.length);
    for (let i = 0; i < rawObjs.length; i++) {
      const o = rawObjs[i];
      // Older v1 records stored invalid timestamps as JSON null.
      if (o.$t === "date") made[i] = new Date(o.v === null ? NaN : rev(o.v));
      else if (o.$t === "re") made[i] = new RegExp(o.s, o.f);
      else if (o.$t === "view") continue;
      else if (o.$t === "u8") made[i] = base64ToBytes(o.v);
      else if (o.$t === "ab") made[i] = base64ToBytes(o.v).buffer;
      else if (o.$t === "map") made[i] = new Map();
      else if (o.$t === "set") made[i] = new Set();
      else if (o.$t === "arr") made[i] = [];
      else made[i] = {};
    }
    // A view can precede its buffer in the graph. Build views after all
    // buffers exist and before wiring container entries to their children.
    for (let i = 0; i < rawObjs.length; i++) {
      const o = rawObjs[i];
      if (o.$t !== "view") continue;
      const ctor = views.get(o.kind);
      const buffer = made[o.buffer.id];
      if (!ctor || !(buffer instanceof ArrayBuffer)) {
        throw new DOMException("Unsupported buffer view", "DataCloneError");
      }
      made[i] = new ctor(buffer, o.offset, o.length);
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
      } else if (o.$t === "obj" || o.$t === "arr") {
        let entries = o.e;
        if (o.$t === "arr") {
          const dense = Array.isArray(o.e);
          for (const av of dense ? o.e : o.e.prefix) made[i].push(rev(av));
          if (dense) continue;
          made[i].length = o.e.length;
          entries = o.e.props;
        }
        for (const [key, value] of entries) {
          Object.defineProperty(made[i], key, {
            value: rev(value), enumerable: true, writable: true, configurable: true
          });
        }
      }
    }
    return rev(parsed.r);
  }

  return { encodeStructured, encodeGraph, decodeStructured };
};
