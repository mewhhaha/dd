// dd Web Platform APIs & Worker Execution Runtime (runs on the Goose ES202x + Wasm VM).
// Communicates with the Goose host exclusively via globalThis.__dd_bridge(op, a, b, c, d),
// globalThis.__dd_compile_module(source, url), and WebAssembly intrinsics globalThis.__dd_wasm_*.

(function () {
  "use strict";

  const G = globalThis;
  const bridge = G.__dd_bridge;
  const compileModule = G.__dd_compile_module;
  const $ = G.__dd_typed;
  delete G.__dd_bridge;
  delete G.__dd_compile_module;
  delete G.__dd_typed;

  // The Vite async_hooks shim uses one opaque key per AsyncLocalStorage.
  // Never mutate maps retained by pending promise handlers or timers.
  const context = G.__dd_context;
  delete G.__dd_context;
  G.__dd_async_context = {
    runWithAsyncLocalStore(key, value, callback, ...args) {
      const previous = context();
      context(new Map(previous).set(key, value));
      try {
        return callback(...args);
      } finally {
        context(previous);
      }
    },
    getAsyncLocalStore(key) {
      return context()?.get(key);
    },
    enterWithAsyncLocalStore(key, value) {
      context(new Map(context()).set(key, value));
    },
    disableAsyncLocalStore(key) {
      const next = new Map(context());
      next.delete(key);
      context(next);
    },
  };

  // --- ArrayBuffer, SharedArrayBuffer, TypedArray & DataView (backed by es_typed.goose) ---
  if ($ && typeof G.ArrayBuffer !== "function") {
    const hide = (o, k, v) => Object.defineProperty(o, k, { value: v, writable: true, configurable: true });
    const expose = (name, v) => Object.defineProperty(G, name, { value: v, writable: true, configurable: true });
    const toIndex = (v, what) => {
      const n = v === undefined ? 0 : Math.trunc(Number(v)) || 0;
      if (n < 0 || n > 2147483647) throw new RangeError("Invalid " + what);
      return n;
    };
    const relative = (v, len, dflt) => {
      if (v === undefined) return dflt;
      v = Math.trunc(Number(v)) || 0;
      return v < 0 ? Math.max(len + v, 0) : Math.min(v, len);
    };
    const isBuffer = (v, shared) => $.bufferLength(v) >= 0 && (shared === undefined || $.bufferInfo(v, 1) === shared);
    const bufferOf = (v, shared, what) => {
      if (v === null || typeof v !== "object" || !isBuffer(v, shared)) {
        throw new TypeError("Method " + (shared ? "SharedArrayBuffer" : "ArrayBuffer") + ".prototype." + what + " called on incompatible receiver");
      }
      return v;
    };
    const living = (v, what) => {
      if ($.bufferInfo(v, 0)) throw new TypeError("Cannot perform " + what + " on a detached ArrayBuffer");
      return v;
    };
    const makeBuffer = (n, o, shared, proto) => {
      n = toIndex(n, "array buffer length");
      let max = o !== null && typeof o === "object" ? o.maxByteLength : undefined;
      if (max !== undefined) {
        max = toIndex(max, "array buffer max length");
        if (n > max) throw new RangeError("Invalid array buffer max length");
      }
      const b = $.buffer(max === undefined ? n : max, proto);
      if (max !== undefined || shared) $.bufferMark(b, max === undefined ? -1 : max, shared ? 2 : 0);
      if (max !== undefined && max !== n) $.bufferResize(b, n);
      return b;
    };
    const moveBuffer = (b, n, fixed, what) => {
      living(b, what);
      if ($.bufferInfo(b, 3)) throw new TypeError("Cannot perform " + what + ": the buffer cannot be detached");
      const len = $.bufferLength(b), max = $.bufferInfo(b, 2);
      if (n === undefined || n === len) {
        const out = $.move(b, ArrayBuffer.prototype);
        if (fixed && max >= 0) $.bufferMark(out, -1, 0);
        return out;
      }
      const out = fixed || max < 0
        ? $.buffer(n, ArrayBuffer.prototype)
        : makeBuffer(n, { maxByteLength: max }, false, ArrayBuffer.prototype);
      $.bytesCopy(b, 0, out, 0, Math.min(n, len));
      $.detach(b);
      return out;
    };
    const speciesOf = (o, C) => {
      const c = o.constructor;
      if (c === undefined) return C;
      if (c === null || (typeof c !== "object" && typeof c !== "function")) throw new TypeError("object.constructor is not an object");
      const s = c[Symbol.species];
      return s === undefined || s === null ? C : s;
    };
    const builtin = (C, name) => {
      for (const o of [C, C.prototype]) {
        for (const k of Object.getOwnPropertyNames(o)) {
          const d = Object.getOwnPropertyDescriptor(o, k);
          if (d && d.enumerable && d.configurable) { d.enumerable = false; Object.defineProperty(o, k, d); }
        }
      }
      Object.defineProperty(C.prototype, Symbol.toStringTag, { value: name, configurable: true });
      expose(name, C);
    };
    const VIEW = Symbol("view");
    const isDataView = (v) => v !== null && typeof v === "object" && v[VIEW] !== undefined;
    const viewOf = (v) => { if (!isDataView(v)) throw new TypeError("Receiver is not a DataView"); return v[VIEW]; };
    const viewLength = ([buffer, off, len]) => {
      if ($.bufferInfo(buffer, 0)) return -1;
      const total = $.bufferLength(buffer);
      return len < 0 ? (off > total ? -1 : total - off) : off + len > total ? -1 : len;
    };

    class ArrayBuffer {
      constructor(length, options) { return makeBuffer(length, options, false, new.target.prototype); }
      get byteLength() { return $.bufferLength(bufferOf(this, false, "byteLength")); }
      get maxByteLength() {
        const m = $.bufferInfo(bufferOf(this, false, "maxByteLength"), 2);
        return $.bufferInfo(this, 0) ? 0 : m < 0 ? $.bufferLength(this) : m;
      }
      get resizable() { return $.bufferInfo(bufferOf(this, false, "resizable"), 2) >= 0; }
      get detached() { return $.bufferInfo(bufferOf(this, false, "detached"), 0); }
      resize(n) {
        const max = $.bufferInfo(bufferOf(this, false, "resize"), 2);
        if (max < 0) throw new TypeError("Method ArrayBuffer.prototype.resize called on incompatible receiver");
        n = toIndex(n, "length");
        living(this, "resize");
        if (n > max) throw new RangeError("ArrayBuffer.prototype.resize: Invalid length parameter");
        $.bufferResize(this, n);
      }
      transfer(n) {
        bufferOf(this, false, "transfer");
        return moveBuffer(this, n === undefined ? undefined : toIndex(n, "length"), false, "ArrayBuffer.prototype.transfer");
      }
      transferToFixedLength(n) {
        bufferOf(this, false, "transferToFixedLength");
        return moveBuffer(this, n === undefined ? undefined : toIndex(n, "length"), true, "ArrayBuffer.prototype.transferToFixedLength");
      }
      slice(a, b) {
        living(bufferOf(this, false, "slice"), "ArrayBuffer.prototype.slice");
        const len = $.bufferLength(this), from = relative(a, len, 0), n = Math.max(relative(b, len, len) - from, 0);
        const C = speciesOf(this, ArrayBuffer);
        const out = new C(n);
        bufferOf(out, false, "slice");
        if (out === this) throw new TypeError("ArrayBuffer subclass returned this from species constructor");
        if ($.bufferLength(out) < n) throw new TypeError("Species constructor returned a too small ArrayBuffer");
        living(this, "ArrayBuffer.prototype.slice");
        const now = $.bufferLength(this);
        if (from < now) $.bytesCopy(this, from, out, 0, Math.min(n, now - from));
        return out;
      }
      static isView(v) { return $.typedInfo(v, 0) >= 0 || isDataView(v); }
      static get [Symbol.species]() { return this; }
    }
    builtin(ArrayBuffer, "ArrayBuffer");
    Object.defineProperty(ArrayBuffer, "length", { value: 1, configurable: true });

    class SharedArrayBuffer {
      constructor(length, options) { return makeBuffer(length, options, true, new.target.prototype); }
      get byteLength() { return $.bufferLength(bufferOf(this, true, "byteLength")); }
      get maxByteLength() {
        const m = $.bufferInfo(bufferOf(this, true, "maxByteLength"), 2);
        return m < 0 ? $.bufferLength(this) : m;
      }
      get growable() { return $.bufferInfo(bufferOf(this, true, "growable"), 2) >= 0; }
      grow(n) {
        const max = $.bufferInfo(bufferOf(this, true, "grow"), 2);
        if (max < 0) throw new TypeError("Method SharedArrayBuffer.prototype.grow called on incompatible receiver");
        n = toIndex(n, "length");
        if (n > max || n < $.bufferLength(this)) throw new RangeError("SharedArrayBuffer.prototype.grow: Invalid length parameter");
        $.bufferResize(this, n);
      }
      slice(a, b) {
        bufferOf(this, true, "slice");
        const len = $.bufferLength(this), from = relative(a, len, 0), n = Math.max(relative(b, len, len) - from, 0);
        const C = speciesOf(this, SharedArrayBuffer), out = new C(n);
        bufferOf(out, true, "slice");
        $.bytesCopy(this, from, out, 0, n);
        return out;
      }
      static get [Symbol.species]() { return this; }
    }
    builtin(SharedArrayBuffer, "SharedArrayBuffer");
    Object.defineProperty(SharedArrayBuffer, "length", { value: 1, configurable: true });

    const info = (t) => { if ($.typedInfo(t, 0) < 0) throw new TypeError("this is not a typed array."); return t; };
    const usable = (t) => { if ($.typedInfo(info(t), 5)) throw new TypeError("Cannot perform the operation on a detached ArrayBuffer"); return t; };
    const KINDS = [
      ["Uint8Array", 1], ["Int8Array", 1], ["Uint16Array", 2], ["Int16Array", 2],
      ["Uint32Array", 4], ["Int32Array", 4], ["Float32Array", 4], ["Float64Array", 8],
      ["Uint8ClampedArray", 1], ["BigInt64Array", 8], ["BigUint64Array", 8], ["Float16Array", 2],
    ];
    const MAKERS = [];

    class TypedArray {
      constructor() { throw new TypeError("Abstract class TypedArray not directly constructable"); }
      get buffer() { return $.typedInfo(info(this), 1); }
      get byteOffset() { return $.typedInfo(info(this), 2); }
      get byteLength() { return $.typedInfo(info(this), 3) * this.BYTES_PER_ELEMENT; }
      get length() { return $.typedInfo(info(this), 3); }
      get [Symbol.toStringTag]() { const k = $.typedInfo(this, 0); return k < 0 ? undefined : KINDS[k][0]; }
      set(src, at = 0) {
        info(this);
        at = Math.trunc(Number(at)) || 0;
        if (at < 0) throw new RangeError("offset is out of bounds");
        usable(this);
        const s = Object(src), n = s.length >>> 0;
        if (at + n > this.length) throw new RangeError("offset is out of bounds");
        if ($.typedInfo(s, 0) === $.typedInfo(this, 0)) {
          const z = this.BYTES_PER_ELEMENT;
          $.bytesCopy(s.buffer, s.byteOffset, this.buffer, this.byteOffset + at * z, n * z);
          return;
        }
        const from = $.typedInfo(s, 0) >= 0 && s.buffer === this.buffer ? Array.from(s) : s;
        for (let i = 0; i < n; i++) this[at + i] = from[i];
      }
      subarray(a, b) {
        const len = this.length, from = relative(a, len, 0), n = Math.max(relative(b, len, len) - from, 0);
        return new (speciesOf(this, G[KINDS[$.typedInfo(this, 0)][0]]))(
          this.buffer,
          this.byteOffset + from * this.BYTES_PER_ELEMENT,
          b === undefined && $.typedInfo(this, 4) ? undefined : n
        );
      }
      slice(a, b) {
        usable(this);
        const kind = $.typedInfo(this, 0), own = MAKERS[kind], c = this.constructor;
        const len = $.typedInfo(this, 3), from = relative(a, len, 0), n = Math.max(relative(b, len, len) - from, 0);
        if (c === own && c[Symbol.species] === c) {
          if ($.typedInfo(this, 3) !== len) usable(this);
          const z = KINDS[kind][1], m = $.typedInfo(this, 3), buffer = $.buffer(n * z, ArrayBuffer.prototype);
          $.bytesCopy($.typedInfo(this, 1), $.typedInfo(this, 2) + from * z, buffer, 0, Math.max(0, Math.min(n, m - from)) * z);
          return $.typed(kind, buffer, 0, n, own.prototype);
        }
        const out = new (speciesOf(this, own))(n);
        if (n) out.set(this.subarray(from, from + n));
        return out;
      }
      fill(v, a, b) {
        const len = $.typedInfo(usable(this), 3), kind = $.typedInfo(this, 0);
        if (kind === 9 || kind === 10) {
          if (typeof v === "number") throw new TypeError("Expected a BigInt");
          v = G.BigInt(v);
        } else v = +v;
        const from = relative(a, len, 0), end = relative(b, len, len);
        const count = Math.min(end, $.typedInfo(usable(this), 3)) - from;
        if (count < 1) return this;
        this[from] = v;
        const size = KINDS[kind][1], buf = $.typedInfo(this, 1), at = $.typedInfo(this, 2) + from * size;
        for (let n = size; n < count * size; n *= 2) $.bytesCopy(buf, at, buf, at + n, Math.min(n, count * size - n));
        return this;
      }
      map(f, t) { const n = this.length, out = new this.constructor(n); for (let i = 0; i < n; i++) out[i] = f.call(t, this[i], i, this); return out; }
      filter(f, t) { const out = []; for (let i = 0; i < this.length; i++) { const v = this[i]; if (f.call(t, v, i, this)) out.push(v); } return new this.constructor(out); }
      sort(f) {
        if (f !== undefined && typeof f !== "function") throw new TypeError("The comparison function must be either a function or undefined");
        const l = Array.from(this).sort(f || ((a, b) => (a < b ? -1 : a > b ? 1 : a === 0 && b === 0 ? (Object.is(a, b) ? 0 : Object.is(a, -0) ? -1 : 1) : a !== a ? (b !== b ? 0 : 1) : b !== b ? -1 : 0)));
        for (let i = 0; i < l.length; i++) this[i] = l[i];
        return this;
      }
      toSorted(f) { return new this.constructor(this).sort(f); }
      toReversed() { return new this.constructor(this).reverse(); }
      with(i, v) {
        const n = this.length;
        i = Math.trunc(i) || 0;
        if (i < 0) i += n;
        if (i < 0 || i >= n) throw new RangeError("Invalid typed array index");
        const out = new this.constructor(this);
        out[i] = v;
        return out;
      }
      static from(src, f, t) { const l = Array.from(src, f, t); return new this(l); }
      static of(...l) { return new this(l); }
      static get [Symbol.species]() { return this; }
    }
    for (const n of ["at", "copyWithin", "entries", "every", "find", "findIndex", "findLast", "findLastIndex", "forEach", "includes", "indexOf", "join", "keys", "lastIndexOf", "reduce", "reduceRight", "reverse", "some", "toLocaleString", "toString", "values"]) {
      hide(TypedArray.prototype, n, Array.prototype[n]);
    }
    hide(TypedArray.prototype, Symbol.iterator, Array.prototype.values);
    for (const k of Object.getOwnPropertyNames(TypedArray.prototype)) {
      const d = Object.getOwnPropertyDescriptor(TypedArray.prototype, k);
      if (d && d.enumerable) Object.defineProperty(TypedArray.prototype, k, { ...d, enumerable: false });
    }

    KINDS.forEach(([name, size], kind) => {
      const C = class extends TypedArray {
        constructor(a, off, len) {
          const proto = new.target.prototype;
          if (typeof a !== "object" || a === null) {
            const n = toIndex(a, "typed array length");
            return $.typed(kind, $.buffer(n * size, ArrayBuffer.prototype), 0, n, proto);
          }
          if ($.bufferLength(a) >= 0) {
            off = toIndex(off, "offset");
            if (off % size) throw new RangeError("start offset of " + name + " should be a multiple of " + size);
            if (len !== undefined) len = toIndex(len, "typed array length");
            living(a, "Construct");
            const total = $.bufferLength(a);
            if (len === undefined) {
              if (off > total) throw new RangeError("Start offset " + off + " is outside the bounds of the buffer");
              if ($.bufferInfo(a, 2) >= 0) return $.typed(kind, a, off, -1, proto);
              if (total % size) throw new RangeError("byte length of " + name + " should be a multiple of " + size);
              len = (total - off) / size;
            } else if (off + len * size > total) {
              throw new RangeError("Invalid typed array length: " + len);
            }
            return $.typed(kind, a, off, len, proto);
          }
          if ($.typedInfo(a, 0) >= 0) usable(a);
          const l = $.typedInfo(a, 0) < 0 && typeof a[Symbol.iterator] === "function" && !Array.isArray(a) ? [...a] : a;
          const n = l.length >>> 0, out = $.typed(kind, $.buffer(n * size, ArrayBuffer.prototype), 0, n, proto);
          if (n) TypedArray.prototype.set.call(out, l);
          return out;
        }
      };
      Object.defineProperty(C, "name", { value: name, configurable: true });
      for (const o of [C, C.prototype]) Object.defineProperty(o, "BYTES_PER_ELEMENT", { value: size });
      expose(name, C);
      MAKERS[kind] = C;
    });

    class DataView {
      constructor(buffer, byteOffset, byteLength) {
        let off = byteOffset, len = byteLength;
        if (buffer === null || typeof buffer !== "object" || $.bufferLength(buffer) < 0) {
          throw new TypeError("First argument to DataView constructor must be an ArrayBuffer");
        }
        off = toIndex(off, "DataView offset");
        living(buffer, "DataView");
        const total = $.bufferLength(buffer);
        if (off > total) throw new RangeError("Start offset " + off + " is outside the bounds of the buffer");
        const follows = len === undefined && $.bufferInfo(buffer, 2) >= 0;
        len = follows ? -1 : len === undefined ? total - off : toIndex(len, "DataView length");
        if (off + len > total) throw new RangeError("Invalid DataView length " + len);
        const proto = new.target.prototype;
        living(buffer, "DataView");
        if (proto !== DataView.prototype) Object.setPrototypeOf(this, proto);
        hide(this, VIEW, [buffer, off, len]);
      }
      get buffer() { return viewOf(this)[0]; }
      get byteOffset() {
        const v = viewOf(this);
        if (viewLength(v) < 0) throw new TypeError("Cannot perform DataView.prototype.byteOffset on a detached ArrayBuffer");
        return v[1];
      }
      get byteLength() {
        const n = viewLength(viewOf(this));
        if (n < 0) throw new TypeError("Cannot perform DataView.prototype.byteLength on a detached ArrayBuffer");
        return n;
      }
    }
    [["Uint8", 0, 1], ["Int8", 1, 1], ["Uint16", 2, 2], ["Int16", 3, 2], ["Uint32", 4, 4], ["Int32", 5, 4], ["Float32", 6, 4], ["Float64", 7, 8], ["BigInt64", 9, 8], ["BigUint64", 10, 8], ["Float16", 11, 2]].forEach(([n, kind, size]) => {
      const at = (v, i) => {
        const len = viewLength(v);
        if (len < 0) throw new TypeError("Cannot perform the operation on a detached ArrayBuffer");
        if (i + size > len) throw new RangeError("Offset is outside the bounds of the DataView");
        return v[1] + i;
      };
      const big = kind === 9 || kind === 10;
      hide(DataView.prototype, "get" + n, { ["get" + n](byteOffset) { const v = viewOf(this), i = toIndex(byteOffset, "DataView offset"), little = !!arguments[1]; return $.bytesGet(v[0], at(v, i), kind, little); } }["get" + n]);
      hide(DataView.prototype, "set" + n, { ["set" + n](byteOffset, value) { const v = viewOf(this), i = toIndex(byteOffset, "DataView offset"), x = big ? value : Number(value), little = !!arguments[2]; $.bytesSet(v[0], at(v, i), kind, x, little); } }["set" + n]);
    });
    builtin(DataView, "DataView");
    Object.defineProperty(DataView, "length", { value: 1, configurable: true });
  }

  // --- Base64 & UTF-8 ---
  const B64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const B64_CODES = new Uint8Array(64);
  const B64_REV = new Int16Array(128).fill(-1);
  for (let i = 0; i < B64_CHARS.length; i++) {
    const code = B64_CHARS.charCodeAt(i);
    B64_CODES[i] = code;
    B64_REV[code] = i;
  }

  function asciiBytesToString(u8) {
    if (u8.length === 0) return "";
    if ($ && $.latin1) return $.latin1(u8.buffer, u8.byteOffset, u8.byteLength);
    const parts = [];
    for (let i = 0; i < u8.length; i += 4096) {
      const end = Math.min(i + 4096, u8.length);
      const chunk = [];
      for (let j = i; j < end; j++) chunk.push(u8[j]);
      parts.push(String.fromCharCode.apply(null, chunk));
    }
    return parts.join("");
  }

  function bytesToBase64(bytes) {
    const u8 = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    if (u8.length === 0) return "";
    if ($ && $.bytesToBase64) return $.bytesToBase64(u8.buffer, u8.byteOffset, u8.byteLength);
    const len = u8.length;
    const out = new Uint8Array(Math.ceil(len / 3) * 4);
    let i = 0, o = 0;
    for (; i + 2 < len; i += 3) {
      const n = (u8[i] << 16) | (u8[i + 1] << 8) | u8[i + 2];
      out[o++] = B64_CODES[(n >> 18) & 63];
      out[o++] = B64_CODES[(n >> 12) & 63];
      out[o++] = B64_CODES[(n >> 6) & 63];
      out[o++] = B64_CODES[n & 63];
    }
    if (i < len) {
      const a = u8[i];
      const b = i + 1 < len ? u8[i + 1] : 0;
      const n = (a << 16) | (b << 8);
      out[o++] = B64_CODES[(n >> 18) & 63];
      out[o++] = B64_CODES[(n >> 12) & 63];
      out[o++] = i + 1 < len ? B64_CODES[(n >> 6) & 63] : 61;
      out[o++] = 61;
    }
    return asciiBytesToString(out);
  }

  function base64ToBytes(str) {
    const s = String(str);
    if (s.length === 0) return new Uint8Array(0);
    if ($ && $.base64ToBytes) {
      const ab = $.base64ToBytes(s, ArrayBuffer.prototype);
      if (ab === null) throw new DOMException("Invalid base64 string", "InvalidCharacterError");
      return new Uint8Array(ab);
    }
    let clean = s;
    if (clean.indexOf(" ") >= 0 || clean.indexOf("\n") >= 0 || clean.indexOf("\r") >= 0 || clean.indexOf("\t") >= 0 || clean.indexOf("\f") >= 0) {
      clean = clean.replace(/[\t\n\f\r ]+/g, "");
    }
    if (clean.length === 0) return new Uint8Array(0);
    let pad = 0;
    if (clean.endsWith("==")) pad = 2;
    else if (clean.endsWith("=")) pad = 1;
    const len = clean.length;
    const outLen = ((len >> 2) * 3) - pad;
    const out = new Uint8Array(outLen < 0 ? 0 : outLen);
    let o = 0;
    for (let i = 0; i < len; i += 4) {
      const c0 = B64_REV[clean.charCodeAt(i)] ?? -1;
      const c1 = B64_REV[clean.charCodeAt(i + 1)] ?? -1;
      const c2 = clean.charCodeAt(i + 2) === 61 ? 0 : (B64_REV[clean.charCodeAt(i + 2)] ?? -1);
      const c3 = clean.charCodeAt(i + 3) === 61 ? 0 : (B64_REV[clean.charCodeAt(i + 3)] ?? -1);
      if (c0 < 0 || c1 < 0 || c2 < 0 || c3 < 0) throw new DOMException("Invalid base64 string", "InvalidCharacterError");
      const n = (c0 << 18) | (c1 << 12) | (c2 << 6) | c3;
      if (o < out.length) out[o++] = (n >> 16) & 0xff;
      if (o < out.length) out[o++] = (n >> 8) & 0xff;
      if (o < out.length) out[o++] = n & 0xff;
    }
    return out;
  }

  function utf8Encode(str) {
    const s = String(str);
    if (s.length === 0) return new Uint8Array(0);
    if ($ && $.utf8Encode) return new Uint8Array($.utf8Encode(s, ArrayBuffer.prototype));
    const out = [];
    for (let i = 0; i < s.length; i++) {
      let cp = s.charCodeAt(i);
      if (cp >= 0xd800 && cp <= 0xdbff && i + 1 < s.length) {
        const lo = s.charCodeAt(i + 1);
        if (lo >= 0xdc00 && lo <= 0xdfff) {
          cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00);
          i++;
        }
      }
      if (cp < 0x80) out.push(cp);
      else if (cp < 0x800) out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f));
      else if (cp < 0x10000) out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
      else out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    }
    return new Uint8Array(out);
  }

  function utf8Width(lead) {
    return lead < 0xc2 || lead > 0xf4 ? 0 : lead < 0xe0 ? 2 : lead < 0xf0 ? 3 : 4;
  }

  function utf8Continuation(lead, byte) {
    // The first continuation rules out overlong forms, surrogates and scalars above U+10FFFF.
    const min = lead === 0xe0 ? 0xa0 : lead === 0xf0 ? 0x90 : 0x80;
    const max = lead === 0xed ? 0x9f : lead === 0xf4 ? 0x8f : 0xbf;
    return byte >= min && byte <= max;
  }

  // Inspect only the last possible partial scalar. Invalid input must be
  // reported immediately, even when the caller will supply another chunk.
  function utf8CompleteLength(bytes) {
    const n = bytes.length;
    if (!n || bytes[n - 1] < 0x80) return n;
    let i = n - 1;
    while (i > 0 && n - i < 4 && (bytes[i] & 0xc0) === 0x80) i--;
    if (utf8Width(bytes[i]) <= n - i) return n;
    return i + 1 === n || utf8Continuation(bytes[i], bytes[i + 1]) ? i : n;
  }

  function utf8Decode(bytes, decoder = null) {
    const u8 = toUint8Array(bytes);
    if (!u8.length) return "";
    const fatal = decoder && decoder.fatal;
    if ($ && $.utf8Decode) {
      // Let Goose validate and decode whole chunks. Only malformed input
      // needs the replacement rules below when the native bridge is present.
      const text = $.utf8Decode(u8.buffer, u8.byteOffset, u8.byteLength, !!decoder);
      if (text !== null) return text;
      if (fatal) throw new TypeError("Invalid UTF-8 sequence");
    }
    const parts = [];
    const chunk = [];
    const flush = () => {
      if (chunk.length > 0) {
        parts.push(String.fromCharCode.apply(null, chunk));
        chunk.length = 0;
      }
    };
    let i = 0;
    while (i < u8.length) {
      const start = i;
      const lead = u8[i++];
      if (lead < 0x80) {
        chunk.push(lead);
      } else {
        const width = utf8Width(lead);
        let cp = lead & (0x7f >> width);
        while (i < start + width && i < u8.length && utf8Continuation(i === start + 1 ? lead : 0, u8[i])) {
          cp = (cp << 6) | (u8[i++] & 63);
        }
        if (i !== start + width) {
          if (fatal) throw new TypeError("Invalid UTF-8 sequence");
          chunk.push(0xfffd);
        } else if (cp < 0x10000) {
          chunk.push(cp);
        } else {
          const adj = cp - 0x10000;
          chunk.push(0xd800 | (adj >> 10), 0xdc00 | (adj & 0x3ff));
        }
      }
      if (chunk.length >= 4096) flush();
    }
    flush();
    return parts.join("");
  }

  function toUint8Array(src) {
    if (src == null) return new Uint8Array(0);
    if (src instanceof Uint8Array) return src;
    if (ArrayBuffer.isView(src)) return new Uint8Array(src.buffer, src.byteOffset, src.byteLength);
    if (src instanceof ArrayBuffer) return new Uint8Array(src);
    if (typeof src === "string") return utf8Encode(src);
    return new Uint8Array(src);
  }

  // A single socket pull can drain adjacent byte views that the producer
  // already queued. Never wait for more data or ask the source to pull.
  function responseBytes(reader, value) {
    const first = value ? toUint8Array(value) : new Uint8Array(0);
    const stream = reader._stream;
    if (!first.byteLength || !stream || !stream._queue.length) return first;
    const chunks = [first];
    let size = first.byteLength;
    while (stream._queue.length && chunks.length < 16) {
      const next = stream._queue[0];
      if (!(next instanceof Uint8Array) || size + next.byteLength > 32768) break;
      chunks.push(stream._queue.shift());
      size += next.byteLength;
    }
    if (chunks.length === 1) return first;
    if (stream._closeRequested && !stream._queue.length) stream._close();
    return concatBytes(chunks);
  }

  function concatBytes(chunks) {
    let total = 0;
    for (let i = 0; i < chunks.length; i++) total += chunks[i].byteLength;
    const out = new Uint8Array(total);
    let off = 0;
    for (let i = 0; i < chunks.length; i++) {
      out.set(chunks[i], off);
      off += chunks[i].byteLength;
    }
    return out;
  }

  // --- DOMException ---
  function setErrorName(error, name) {
    Object.defineProperty(error, "name", { value: String(name), writable: true, configurable: true });
  }
  class DOMException extends Error {
    constructor(message = "", name = "Error") {
      super(String(message));
      setErrorName(this, name);
    }
  }
  G.DOMException = DOMException;

  G.atob = function atob(data) {
    return asciiBytesToString(base64ToBytes(data));
  };

  G.btoa = function btoa(data) {
    const s = String(data);
    const bytes = new Uint8Array(s.length);
    for (let i = 0; i < s.length; i++) {
      const c = s.charCodeAt(i);
      if (c > 0xff) throw new DOMException("The string contains characters outside the Latin1 range.", "InvalidCharacterError");
      bytes[i] = c;
    }
    return bytesToBase64(bytes);
  };

  class TextEncoder {
    get encoding() { return "utf-8"; }
    encode(input = "") { return utf8Encode(input); }
    encodeInto(src, dest) {
      const text = String(src);
      const capacity = dest.byteLength;
      // At most capacity code units fit. Include one more for a trailing surrogate pair.
      const bytes = utf8Encode(text.length > capacity ? text.slice(0, capacity + 1) : text);
      if (bytes.length <= capacity) {
        dest.set(bytes);
        return { read: text.length, written: bytes.length };
      }
      let written = capacity;
      while (written && (bytes[written] & 0xc0) === 0x80) written--;
      let read = 0;
      for (let i = 0; i < written; i++) {
        const b = bytes[i];
        if ((b & 0xc0) !== 0x80) read += b >= 0xf0 ? 2 : 1;
      }
      dest.set(bytes.subarray(0, written));
      return { read, written };
    }
  }

  function decoderEncoding(label) {
    const name = String(label).trim().toLowerCase();
    if (name === "utf-8" || name === "utf8" || name === "unicode-1-1-utf-8" ||
        name === "unicode11utf8" || name === "unicode20utf8" || name === "x-unicode20utf8") return "utf-8";
    if (["utf-16le", "utf-16", "unicode", "unicodefeff", "ucs-2", "csunicode", "iso-10646-ucs-2"].includes(name)) return "utf-16le";
    if (name === "utf-16be" || name === "unicodefffe") return "utf-16be";
    if (["windows-1252", "cp1252", "x-cp1252", "latin1", "l1", "ascii", "us-ascii", "cp819", "ibm819",
         "ansi_x3.4-1968", "csisolatin1", "iso-8859-1", "iso-ir-100", "iso8859-1",
         "iso88591", "iso_8859-1", "iso_8859-1:1987"].includes(name)) return "windows-1252";
    throw new RangeError("Unsupported encoding: " + name);
  }

  // Only 0x80..0x9f differ from the byte's Unicode value in Windows-1252.
  const windows1252 = [
    0x20ac, 0x81, 0x201a, 0x192, 0x201e, 0x2026, 0x2020, 0x2021,
    0x2c6, 0x2030, 0x160, 0x2039, 0x152, 0x8d, 0x17d, 0x8f,
    0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014,
    0x2dc, 0x2122, 0x161, 0x203a, 0x153, 0x9d, 0x17e, 0x178,
  ];

  function decodeCodeUnits(bytes, decoder, stream) {
    const single = decoder.encoding === "windows-1252";
    const le = decoder.encoding === "utf-16le";
    const unit = i => le ? bytes[i] | (bytes[i + 1] << 8) : (bytes[i] << 8) | bytes[i + 1];
    const parts = [], chunk = [];
    let i = 0;
    while (i < bytes.length) {
      if (chunk.length >= 4096) {
        parts.push(String.fromCharCode.apply(null, chunk));
        chunk.length = 0;
      }
      if (single) {
        const b = bytes[i++];
        chunk.push(b >= 0x80 && b < 0xa0 ? windows1252[b - 0x80] : b);
        continue;
      }
      const code = i + 1 < bytes.length ? unit(i) : -1;
      const high = code >= 0xd800 && code <= 0xdbff;
      if (code < 0 || (high && i + 3 >= bytes.length)) {
        // A split code unit or surrogate pair needs up to three saved bytes.
        if (stream) { decoder._pending = bytes.slice(i); break; }
        if (decoder.fatal) throw new TypeError("Incomplete UTF-16 sequence");
        chunk.push(0xfffd);
        break;
      }
      i += 2;
      const low = high ? unit(i) : 0;
      if (low >= 0xdc00 && low <= 0xdfff) {
        chunk.push(code, low);
        i += 2;
      } else if (code >= 0xd800 && code <= 0xdfff) {
        if (decoder.fatal) throw new TypeError("Invalid UTF-16 sequence");
        chunk.push(0xfffd);
      } else {
        chunk.push(code);
      }
    }
    if (chunk.length) parts.push(String.fromCharCode.apply(null, chunk));
    return parts.join("");
  }

  class TextDecoder {
    constructor(label = "utf-8", options = {}) {
      this._encoding = decoderEncoding(label);
      this.fatal = !!options.fatal;
      this.ignoreBOM = !!options.ignoreBOM;
      this._pending = null;
      this._started = false;
    }
    get encoding() { return this._encoding; }
    decode(input = new Uint8Array(0), options = {}) {
      const stream = !!options.stream;
      let bytes = toUint8Array(input);
      const pending = this._pending;
      if (pending) bytes = concatBytes([pending, bytes]);
      const started = this._started;
      this._pending = null;
      this._started = false;
      let text;
      if (this.encoding === "utf-8") {
        const end = stream ? utf8CompleteLength(bytes) : bytes.length;
        text = utf8Decode(end === bytes.length ? bytes : bytes.subarray(0, end), this);
        if (end < bytes.length) this._pending = bytes.slice(end);
      } else {
        text = decodeCodeUnits(bytes, this, stream);
      }
      if (stream) this._started = started || text.length > 0;
      return !started && !this.ignoreBOM && text.charCodeAt(0) === 0xfeff ? text.slice(1) : text;
    }
  }
  G.TextEncoder = TextEncoder;
  G.TextDecoder = TextDecoder;

  // --- Event / EventTarget / AbortController / AbortSignal ---
  class Event {
    constructor(type, init = {}) {
      this.type = String(type);
      this.bubbles = !!init.bubbles;
      this.cancelable = !!init.cancelable;
      this.defaultPrevented = false;
      this.target = null;
      this.currentTarget = null;
      this.timeStamp = performance.now();
    }
    preventDefault() { if (this.cancelable) this.defaultPrevented = true; }
    stopPropagation() {}
    stopImmediatePropagation() {}
  }

  function invokeListener(target, fn, event) {
    try { fn.call(target, event); }
    catch (error) {
      // Reporting a listener failure must also leave later listeners runnable.
      try { console.error("Uncaught event listener exception", error); } catch {}
    }
  }

  class EventTarget {
    constructor() { this._listeners = new Map(); }
    addEventListener(type, fn, opts) {
      if (typeof fn !== "function") return;
      const key = String(type);
      let list = this._listeners.get(key);
      if (!list) this._listeners.set(key, list = []);
      const once = !!(opts && typeof opts === "object" ? opts.once : false);
      if (!list.some((x) => x.fn === fn)) list.push({ fn, once });
    }
    removeEventListener(type, fn) {
      const list = this._listeners.get(String(type));
      if (!list) return;
      const idx = list.findIndex((x) => x.fn === fn);
      if (idx >= 0) list.splice(idx, 1);
    }
    dispatchEvent(event) {
      event.target = this;
      event.currentTarget = this;
      const list = (this._listeners.get(event.type) || []).slice();
      for (const item of list) {
        if (item.once) this.removeEventListener(event.type, item.fn);
        invokeListener(this, item.fn, event);
      }
      return !event.defaultPrevented;
    }
  }

  class AbortSignal extends EventTarget {
    constructor() {
      super();
      this.aborted = false;
      this.reason = undefined;
      this.onabort = null;
    }
    throwIfAborted() {
      if (this.aborted) throw this.reason;
    }
    static abort(reason) {
      const s = new AbortSignal();
      s._trigger(reason);
      return s;
    }
    static timeout(ms) {
      const s = new AbortSignal();
      setTimeout(() => s._trigger(new DOMException("The operation was aborted due to timeout", "TimeoutError")), ms);
      return s;
    }
    _trigger(reason) {
      if (this.aborted) return;
      this.aborted = true;
      this.reason = reason !== undefined ? reason : new DOMException("The operation was aborted.", "AbortError");
      const ev = new Event("abort");
      if (typeof this.onabort === "function") invokeListener(this, this.onabort, ev);
      this.dispatchEvent(ev);
    }
  }

  class AbortController {
    constructor() { this.signal = new AbortSignal(); }
    abort(reason) { this.signal._trigger(reason); }
  }
  G.Event = Event;
  G.EventTarget = EventTarget;
  G.AbortSignal = AbortSignal;
  G.AbortController = AbortController;

  // --- performance ---
  const perfStart = Date.now();
  G.performance = {
    timeOrigin: perfStart,
    now() { return Date.now() - perfStart; },
  };

  if (typeof G.queueMicrotask !== "function") {
    G.queueMicrotask = function queueMicrotask(fn) {
      Promise.resolve().then(fn);
    };
  }

  // --- Headers ---
  function headerName(name) {
    const s = String(name);
    if (!s || /[^a-zA-Z0-9!#$%&'*+.^_\x60|~-]/.test(s)) throw new TypeError("Invalid HTTP header name");
    return s.toLowerCase();
  }
  function headerValue(value) {
    const s = String(value);
    if (/[\x00-\x08\x0a-\x1f\x7f]/.test(s)) throw new TypeError("Invalid HTTP header value");
    return s.replace(/^[ \t]+|[ \t]+$/g, "");
  }

  class Headers {
    constructor(init) {
      this._map = new Map();
      this._setCookies = [];
      if (init instanceof Headers) {
        for (const [k, v] of init.entries()) this.append(k, v);
      } else if (Array.isArray(init)) {
        for (const pair of init) {
          if (!Array.isArray(pair) || pair.length !== 2) throw new TypeError("Header entry must have 2 elements");
          this.append(pair[0], pair[1]);
        }
      } else if (init && typeof init === "object") {
        for (const k of Object.keys(init)) this.append(k, init[k]);
      }
    }
    append(name, value) {
      const k = headerName(name);
      const v = headerValue(value);
      if (k === "set-cookie") {
        this._setCookies.push(v);
        const prev = this._map.get(k);
        this._map.set(k, prev !== undefined ? prev + ", " + v : v);
        return;
      }
      const prev = this._map.get(k);
      this._map.set(k, prev !== undefined ? prev + ", " + v : v);
    }
    delete(name) {
      const k = headerName(name);
      this._map.delete(k);
      if (k === "set-cookie") this._setCookies = [];
    }
    get(name) {
      const v = this._map.get(headerName(name));
      return v === undefined ? null : v;
    }
    getSetCookie() { return this._setCookies.slice(); }
    has(name) { return this._map.has(headerName(name)); }
    set(name, value) {
      const k = headerName(name);
      const v = headerValue(value);
      this._map.set(k, v);
      if (k === "set-cookie") this._setCookies = [v];
    }
    forEach(cb, thisArg) {
      for (const [k, v] of this.entries()) cb.call(thisArg, v, k, this);
    }
    *entries() {
      const keys = [...this._map.keys()].sort();
      for (const k of keys) {
        if (k === "set-cookie" && this._setCookies.length > 0) {
          for (const c of this._setCookies) yield ["set-cookie", c];
        } else {
          yield [k, this._map.get(k)];
        }
      }
    }
    *keys() { for (const [k] of this.entries()) yield k; }
    *values() { for (const [, v] of this.entries()) yield v; }
    [Symbol.iterator]() { return this.entries(); }
    _toPairs() { return [...this.entries()]; }
  }
  G.Headers = Headers;

  // --- Streams (ReadableStream, WritableStream, TransformStream) ---
  const ReadableStream = G.ReadableStream;
  ReadableStream.prototype[Symbol.asyncIterator] = async function* () {
    const reader = this.getReader();
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) return;
        yield value;
      }
    } finally {
      try {
        if (!this._closed && !this._errored) await reader.cancel();
      } finally {
        reader.releaseLock();
      }
    }
  };

  class WritableStream {
    constructor(sink = {}) {
      this._sink = sink || {};
      this._locked = false;
      this._closing = false;
      this._closed = new Promise((resolve, reject) => {
        this._finish = resolve;
        this._fail = reject;
      });
      // A caller can observe an operation failure without reading writer.closed.
      this._closed.catch(() => {});
      this._ready = Promise.resolve();
      this._abortController = new AbortController();
      this._controller = {
        signal: this._abortController.signal,
        error: reason => {
          if (this._errored) return;
          this._errored = true;
          this._error = reason;
          this._ready = Promise.reject(reason);
          this._ready.catch(() => {});
          // A transform may terminate in the middle of a successful write.
          // Let that write settle before reporting the stream's final state.
          if (this._writing) {
            const finish = () => this._fail(reason);
            this._writing.then(finish, finish);
          } else this._fail(reason);
        },
      };
      // Call start synchronously. Its result precedes every queued operation.
      const start = this._sink.start;
      this._tail = Promise.resolve(typeof start === "function" ? start.call(this._sink, this._controller) : undefined);
      this._tail.catch(this._controller.error);
    }
    get locked() { return this._locked; }
    _queue(method, value) {
      if (this._errored && method === "write") return Promise.reject(this._error);
      if (this._closing) return Promise.reject(new TypeError("Stream is closing or closed"));
      if (method !== "write") this._closing = true;
      // Notify a blocked sink now. Its abort cleanup still follows the
      // in-flight write, even if the notification makes that write reject.
      const aborting = method === "abort";
      if (aborting) this._abortController.abort(value);
      const previous = aborting ? this._tail.catch(() => {}) : this._tail;
      const op = previous.then(async () => {
        if (this._errored && !aborting) throw this._error;
        const fn = this._sink[method];
        if (typeof fn === "function") {
          if (method === "write") {
            this._writing = op;
            try { await fn.call(this._sink, value, this._controller); }
            finally { this._writing = undefined; }
          } else await fn.call(this._sink, value);
        }
        if (method === "close") this._finish();
        if (method === "abort") this._fail(value);
      });
      this._tail = op;
      op.catch(this._controller.error);
      return op;
    }
    getWriter() {
      if (this._locked) throw new TypeError("WritableStream is locked");
      this._locked = true;
      let released = false;
      const queue = (method, value) => released
        ? Promise.reject(new TypeError("Writer lock released"))
        : this._queue(method, value);
      const stream = this;
      return {
        get ready() { return stream._ready; },
        closed: this._closed,
        write(chunk) { return queue("write", chunk); },
        close() { return queue("close"); },
        abort(reason) { return queue("abort", reason); },
        releaseLock: () => {
          if (!released) this._locked = false;
          released = true;
        },
      };
    }
  }

  class TransformStream {
    constructor(transformer = {}) {
      let readable, writable, resume, failure;
      let flushing = false;
      // Writes are serialized, so at most one transform waits for a read.
      function wake() {
        if (resume) resume();
        resume = undefined;
      }
      function stopWriting(reason) {
        failure = { reason };
        writable.error(reason);
        wake();
      }
      function fail(reason) {
        if (failure) return;
        readable.error(reason);
        stopWriting(reason);
      }
      const output = new ReadableStream({
        start(c) { readable = c; },
        pull: wake,
        cancel: fail,
      });
      this.readable = output;
      const ctrl = {
        get desiredSize() {
          if (output._errored) return null;
          return output._closed ? 0 : 0 - output._queue.length;
        },
        enqueue(chunk) { readable.enqueue(chunk); },
        close() { readable.close(); wake(); },
        terminate() {
          if (failure) return;
          // Drain queued output. During flush the final close is already in flight.
          readable.close();
          if (!flushing) stopWriting(new TypeError("TransformStream terminated"));
        },
        error: fail,
      };
      this.writable = new WritableStream({
        start(controller) {
          writable = controller;
          controller.signal.addEventListener("abort", () => fail(controller.signal.reason), {once: true});
          if (typeof transformer.start === "function") {
            return Promise.resolve(transformer.start(ctrl)).catch(error => {
              ctrl.error(error);
              throw error;
            });
          }
        },
        async write(chunk) {
          try {
            // The default readable high water mark is zero. A filter may
            // consume several writes for one read, or enqueue several chunks.
            while (!output._waiters.length) {
              if (failure) throw failure.reason;
              if (output._closeRequested) throw new TypeError("Stream is closed");
              await new Promise(resolve => { resume = resolve; });
            }
            if (typeof transformer.transform === "function") await transformer.transform(chunk, ctrl);
            else ctrl.enqueue(chunk);
          } catch (error) { ctrl.error(error); throw error; }
        },
        async close() {
          flushing = true;
          try {
            if (typeof transformer.flush === "function") await transformer.flush(ctrl);
            readable.close();
          } catch (error) { ctrl.error(error); throw error; }
        },
      });
    }
  }
  G.WritableStream = WritableStream;
  G.TransformStream = TransformStream;

  // --- Blob / File / FormData ---
  class Blob {
    constructor(parts = [], options = {}) {
      const chunks = [];
      for (const p of parts) {
        if (p instanceof Blob) chunks.push(p._bytes);
        else if (typeof p === "string") chunks.push(utf8Encode(p));
        else chunks.push(toUint8Array(p));
      }
      this._bytes = concatBytes(chunks);
      this.type = options && options.type ? String(options.type).toLowerCase() : "";
    }
    get size() { return this._bytes.byteLength; }
    async arrayBuffer() { return this._bytes.slice().buffer; }
    async bytes() { return this._bytes.slice(); }
    async text() { return utf8Decode(this._bytes); }
    stream() {
      const data = this._bytes;
      return new ReadableStream({ start(c) { if (data.byteLength > 0) c.enqueue(data); c.close(); } });
    }
    slice(start = 0, end = this.size, contentType = "") {
      const s = start < 0 ? Math.max(this.size + start, 0) : Math.min(start, this.size);
      const e = end < 0 ? Math.max(this.size + end, 0) : Math.min(end, this.size);
      return new Blob([this._bytes.subarray(s, Math.max(s, e))], { type: contentType });
    }
  }

  class File extends Blob {
    constructor(bits, name, options = {}) {
      super(bits, options);
      this.name = String(name);
      this.lastModified = options.lastModified !== undefined ? Number(options.lastModified) : Date.now();
    }
  }

  class FormData {
    constructor() { this._entries = []; }
    append(name, value, filename) {
      const k = String(name);
      if (value instanceof Blob) {
        const f = value instanceof File && filename === undefined ? value : new File([value], filename || "blob", { type: value.type });
        this._entries.push([k, f]);
      } else {
        this._entries.push([k, String(value)]);
      }
    }
    delete(name) { const k = String(name); this._entries = this._entries.filter(([ek]) => ek !== k); }
    get(name) { const k = String(name); const hit = this._entries.find(([ek]) => ek === k); return hit ? hit[1] : null; }
    getAll(name) { const k = String(name); return this._entries.filter(([ek]) => ek === k).map(([, v]) => v); }
    has(name) { const k = String(name); return this._entries.some(([ek]) => ek === k); }
    set(name, value, filename) { this.delete(name); this.append(name, value, filename); }
    forEach(cb, thisArg) { for (const [k, v] of this._entries) cb.call(thisArg, v, k, this); }
    *entries() { for (const pair of this._entries) yield [pair[0], pair[1]]; }
    *keys() { for (const [k] of this._entries) yield k; }
    *values() { for (const [, v] of this._entries) yield v; }
    [Symbol.iterator]() { return this.entries(); }
  }
  G.Blob = Blob;
  G.File = File;
  G.FormData = FormData;

  // --- Body helper ---
  async function readStreamToBytes(stream) {
    const reader = stream.getReader();
    const chunks = [];
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      chunks.push(toUint8Array(value));
    }
    return concatBytes(chunks);
  }

  function escapeFormName(value) {
    return value.replace(/"/g, "%22").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
  }

  function initBody(body, headers) {
    if (body === null || body === undefined) return { bytes: null, stream: null };
    if (body instanceof ReadableStream) return { bytes: null, stream: body };
    if (typeof body === "string") {
      if (!headers.has("content-type")) headers.set("content-type", "text/plain;charset=UTF-8");
      return { bytes: utf8Encode(body), stream: null };
    }
    if (body instanceof URLSearchParams) {
      if (!headers.has("content-type")) headers.set("content-type", "application/x-www-form-urlencoded;charset=UTF-8");
      return { bytes: utf8Encode(body.toString()), stream: null };
    }
    if (body instanceof Blob) {
      if (body.type && !headers.has("content-type")) headers.set("content-type", body.type);
      return { bytes: body._bytes.slice(), stream: null };
    }
    if (body instanceof FormData) {
      const boundary = "----ddFormBoundary" + Math.random().toString(16).slice(2);
      if (!headers.has("content-type")) headers.set("content-type", "multipart/form-data; boundary=" + boundary);
      const chunks = [];
      for (const [k, v] of body.entries()) {
        // Field names use CRLF. Filenames preserve their original line endings.
        const name = escapeFormName(k.replace(/\r\n|\r|\n/g, "\r\n"));
        if (v instanceof Blob) {
          const fname = v instanceof File ? escapeFormName(v.name) : "blob";
          chunks.push(utf8Encode(`--${boundary}\r\nContent-Disposition: form-data; name="${name}"; filename="${fname}"\r\nContent-Type: ${v.type || "application/octet-stream"}\r\n\r\n`));
          chunks.push(v._bytes);
          chunks.push(utf8Encode("\r\n"));
        } else {
          chunks.push(utf8Encode(`--${boundary}\r\nContent-Disposition: form-data; name="${name}"\r\n\r\n${v}\r\n`));
        }
      }
      chunks.push(utf8Encode(`--${boundary}--\r\n`));
      return { bytes: concatBytes(chunks), stream: null };
    }
    if (body instanceof ArrayBuffer || ArrayBuffer.isView(body)) {
      return { bytes: toUint8Array(body).slice(), stream: null };
    }
    return { bytes: utf8Encode(String(body)), stream: null };
  }

  // Split parameters only outside quoted strings (filenames can contain
  // semicolons). Quoted pairs escape the next character.
  function formParameter(header, key) {
    let pos = header.indexOf(";");
    while (pos >= 0) {
      const start = pos + 1;
      let quoted = false;
      pos = start;
      while (pos < header.length) {
        const c = header[pos];
        if (!quoted && c === ";") break;
        if (quoted && c === "\\") pos++;
        else if (c === '"') quoted = !quoted;
        pos++;
      }
      const item = header.slice(start, pos);
      const eq = item.indexOf("=");
      if (eq > 0 && item.slice(0, eq).trim().toLowerCase() === key) {
        const value = item.slice(eq + 1).trim();
        if (!value.startsWith('"')) return value;
        if (quoted || !value.endsWith('"')) throw new TypeError("Invalid quoted form parameter");
        return value.slice(1, -1).replace(/\\(.)/g, "$1");
      }
      if (pos >= header.length) break;
    }
    return null;
  }

  function dispositionParameter(header, key) {
    const value = formParameter(header, key);
    // Decode only the three multipart escapes, leaving unrelated %xx data alone.
    return value === null ? null : value.replace(/%22/g, '"').replace(/%0D/gi, "\r").replace(/%0A/gi, "\n");
  }

  function parseFormData(type, bytes) {
    const form = new FormData();
    const media = type.split(";")[0].trim().toLowerCase();
    if (media === "application/x-www-form-urlencoded") {
      // Preserve a literal leading '?' in the first field name.
      const fields = new URLSearchParams("?" + utf8Decode(bytes));
      fields.forEach((value, name) => form.append(name, value));
      return form;
    }
    if (media !== "multipart/form-data") throw new TypeError("Expected a form data body");
    const boundary = formParameter(type, "boundary");
    if (!boundary || /[\r\n]/.test(boundary)) throw new TypeError("Invalid multipart boundary");

    // Latin-1 gives one code unit per byte. Search for delimiter lines in
    // this string, but decode only headers and text fields as UTF-8.
    const wire = asciiBytesToString(bytes);
    const marker = "--" + boundary;
    function delimiter(start) {
      let at = start;
      while ((at = wire.indexOf(marker, at)) >= 0) {
        const end = at + marker.length;
        if ((at === 0 || wire.slice(at - 2, at) === "\r\n") &&
            (wire.slice(end, end + 2) === "\r\n" ||
             (wire.slice(end, end + 2) === "--" &&
              (end + 2 === wire.length || wire.slice(end + 2, end + 4) === "\r\n")))) return at;
        at++;
      }
      throw new TypeError("Missing multipart delimiter");
    }
    let at = delimiter(0);
    while (true) {
      const lineEnd = at + marker.length;
      if (wire.slice(lineEnd, lineEnd + 2) === "--") return form;
      const start = lineEnd + 2;
      at = delimiter(start);
      const split = wire.indexOf("\r\n\r\n", start);
      if (split < start || split + 4 > at - 2) throw new TypeError("Malformed multipart body");
      let disposition = "";
      let contentType = "text/plain";
      for (const header of utf8Decode(bytes.subarray(start, split)).split("\r\n")) {
        const colon = header.indexOf(":");
        if (colon < 1) throw new TypeError("Invalid multipart header");
        const key = header.slice(0, colon).trim().toLowerCase();
        if (key === "content-disposition") disposition = header.slice(colon + 1).trim();
        if (key === "content-type") contentType = header.slice(colon + 1).trim();
      }
      const name = dispositionParameter(disposition, "name");
      if (name === null || disposition.split(";")[0].trim().toLowerCase() !== "form-data") {
        throw new TypeError("Invalid form data disposition");
      }
      const filename = dispositionParameter(disposition, "filename");
      const data = bytes.subarray(split + 4, at - 2);
      form.append(name, filename === null ? utf8Decode(data) : new File([data], filename, { type: contentType }));
    }
  }

  class BodyMixin {
    constructor(bytes, stream) {
      this._bodyBytes = bytes;
      this._bodyStream = stream;
      this._bytesUsed = false;
    }
    get bodyUsed() {
      return this._bytesUsed || !!(this._bodyStream && this._bodyStream._disturbed);
    }
    get body() {
      if (this._bodyStream) return this._bodyStream;
      if (this._bodyBytes === null) return null;
      const data = this._bytesUsed ? null : this._bodyBytes;
      this._bodyStream = new ReadableStream({
        start(c) {
          if (data && data.byteLength > 0) c.enqueue(data);
          c.close();
        },
      });
      return this._bodyStream;
    }
    async _consumeBytes() {
      if (this.bodyUsed) throw new TypeError("Body has already been consumed");
      if (this._bodyStream) return readStreamToBytes(this._bodyStream);
      this._bytesUsed = this._bodyBytes !== null;
      return this._bodyBytes ? this._bodyBytes : new Uint8Array(0);
    }
    async arrayBuffer() { return (await this._consumeBytes()).slice().buffer; }
    async bytes() { return (await this._consumeBytes()).slice(); }
    async text() { return utf8Decode(await this._consumeBytes()); }
    async json() { return JSON.parse(await this.text()); }
    async formData() {
      const type = this.headers.get("content-type") || "";
      return parseFormData(type, await this._consumeBytes());
    }
    async blob() {
      const b = await this._consumeBytes();
      const ct = this.headers ? (this.headers.get("content-type") || "") : "";
      return new Blob([b], { type: ct });
    }
  }

  // --- Request & Response ---
  class Request extends BodyMixin {
    constructor(input, init = {}) {
      let url = "";
      let method = "GET";
      let headers;
      let bodyBytes = null;
      let bodyStream = null;
      let signal = null;
      let redirect = "follow";

      if (input instanceof Request) {
        if ((!init || init.body == null) && (input.bodyUsed || (input._bodyStream && input._bodyStream.locked))) {
          throw new TypeError("Request body is already used or locked");
        }
        url = input.url;
        method = input.method;
        headers = new Headers(input.headers);
        bodyBytes = input._bodyBytes ? input._bodyBytes.slice() : null;
        bodyStream = input._bodyStream;
        signal = input.signal;
        redirect = input.redirect;
      } else {
        url = String(input);
      }
      if (init && init.method !== undefined) method = String(init.method).toUpperCase();
      if (init && init.headers !== undefined) headers = new Headers(init.headers);
      else if (!headers) headers = new Headers();
      if (init && init.signal !== undefined) signal = init.signal;
      if (init && init.redirect !== undefined) redirect = String(init.redirect);
      if (init && init.body != null) {
        const b = initBody(init.body, headers);
        bodyBytes = b.bytes;
        bodyStream = b.stream;
      }
      if ((method === "GET" || method === "HEAD") && (bodyBytes !== null || bodyStream !== null)) {
        throw new TypeError("Request with GET/HEAD method cannot have body.");
      }
      super(bodyBytes, bodyStream);
      this.url = url;
      this.method = method;
      this.headers = headers;
      this.signal = signal || new AbortSignal();
      this.redirect = redirect;
    }
    clone() {
      if (this.bodyUsed) throw new TypeError("Cannot clone a Request whose body has been used");
      if (this._bodyStream) {
        const [s1, s2] = this._bodyStream.tee();
        this._bodyStream = s1;
        const r = new Request(this.url, { method: this.method, headers: this.headers, redirect: this.redirect, signal: this.signal });
        r._bodyStream = s2;
        return r;
      }
      return new Request(this.url, {
        method: this.method,
        headers: this.headers,
        body: this._bodyBytes && this.method !== "GET" && this.method !== "HEAD" ? this._bodyBytes.slice() : undefined,
        redirect: this.redirect,
        signal: this.signal,
      });
    }
  }

  const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);

  class Response extends BodyMixin {
    constructor(body = null, init = {}) {
      const status = init && init.status !== undefined ? Number(init.status) : 200;
      if (!Number.isInteger(status) || (status !== 101 && (status < 200 || status > 599))) {
        throw new RangeError("Invalid response status: " + status);
      }
      const headers = new Headers(init ? init.headers : undefined);
      let bodyBytes = null;
      let bodyStream = null;
      if (body !== null && body !== undefined) {
        if (NULL_BODY_STATUSES.has(status)) throw new TypeError("Response with null body status cannot have body");
        const b = initBody(body, headers);
        bodyBytes = b.bytes;
        bodyStream = b.stream;
      }
      super(bodyBytes, bodyStream);
      this.status = status;
      this.statusText = init && init.statusText !== undefined ? String(init.statusText) : "";
      this.headers = headers;
      this.ok = status >= 200 && status < 300;
      this.url = init && init.url ? String(init.url) : "";
      this.redirected = !!(init && init.redirected);
      this.type = "default";
      this._wsHandle = init && init._wsHandle ? String(init._wsHandle) : null;
    }
    clone() {
      if (this.bodyUsed) throw new TypeError("Cannot clone a Response whose body has been used");
      const init = {
        status: this.status,
        statusText: this.statusText,
        headers: this.headers,
        url: this.url,
        redirected: this.redirected,
      };
      if (this._bodyStream) {
        const [s1, s2] = this._bodyStream.tee();
        this._bodyStream = s1;
        const r = new Response(null, init);
        r._bodyStream = s2;
        return r;
      }
      return new Response(this._bodyBytes ? this._bodyBytes.slice() : null, init);
    }
    static json(data, init = {}) {
      const headers = new Headers(init.headers);
      if (!headers.has("content-type")) headers.set("content-type", "application/json");
      return new Response(JSON.stringify(data), { ...init, headers });
    }
    static redirect(url, status = 302) {
      return new Response(null, { status, headers: { location: String(url) } });
    }
    static error() {
      const r = new Response(null, { status: 200 });
      r.status = 0;
      r.ok = false;
      r.type = "error";
      return r;
    }
  }
  G.Request = Request;
  G.Response = Response;

  // --- Structured Serialization Codec (supports Date, Map, Set, RegExp, BigInt, Uint8Array, ArrayBuffer, undefined, cycles) ---
  const codec = G.__dd_codec(bytesToBase64, base64ToBytes, DOMException);
  delete G.__dd_codec;
  const encodeStructured = codec.encodeStructured;
  const decodeStructured = codec.decodeStructured;

  G.structuredClone = function structuredClone(value) {
    return decodeStructured(encodeStructured(value));
  };

  // --- WebCrypto ---
  function hashAlgId(alg) {
    const name = (typeof alg === "string" ? alg : alg && alg.name || "").toUpperCase();
    if (name === "SHA-1") return 1;
    if (name === "SHA-256") return 2;
    if (name === "SHA-384") return 3;
    if (name === "SHA-512") return 4;
    throw new DOMException("Unsupported digest algorithm: " + name, "NotSupportedError");
  }

  function u32le(n) {
    return new Uint8Array([n & 0xff, (n >>> 8) & 0xff, (n >>> 16) & 0xff, (n >>> 24) & 0xff]);
  }
  function packSlice(b) {
    const u8 = toUint8Array(b);
    return concatBytes([u32le(u8.length), u8]);
  }

  function gcmPayload(algorithm, raw, data) {
    const requested = algorithm.tagLength;
    const bits = requested === undefined ? 128 : Number(requested);
    if (![32, 64, 96, 104, 112, 120, 128].includes(bits)) {
      throw new DOMException("Invalid AES-GCM tag length", "OperationError");
    }
    const iv = toUint8Array(algorithm.iv);
    const aad = algorithm.additionalData ? toUint8Array(algorithm.additionalData) : new Uint8Array(0);
    return concatBytes([u32le(bits / 8), packSlice(raw), packSlice(iv), packSlice(aad), toUint8Array(data)]);
  }

  const keyStates = new WeakMap();
  const getKeyState = keyStates.get.bind(keyStates);
  const setKeyState = keyStates.set.bind(keyStates);

  function keyState(key) {
    const state = getKeyState(key);
    if (!state) throw new TypeError("Expected a CryptoKey");
    return state;
  }

  function operationKey(key, name, usage) {
    const state = keyState(key);
    if (state.algorithm.name.toUpperCase() !== name || !state.usages.includes(usage)) {
      throw new DOMException("Key does not support this operation", "InvalidAccessError");
    }
    return state;
  }

  function copyAlgorithm(algorithm) {
    const alg = typeof algorithm === "string" ? { name: algorithm } : { ...algorithm };
    if (alg.hash && typeof alg.hash === "object") alg.hash = { ...alg.hash };
    return alg;
  }

  class CryptoKey {
    constructor() { throw new TypeError("Illegal constructor"); }
    get type() { return "secret"; }
    get extractable() { return keyState(this).extractable; }
    get algorithm() { return copyAlgorithm(keyState(this).algorithm); }
    get usages() { return keyState(this).usages.slice(); }
  }
  G.CryptoKey = CryptoKey;

  function secretKey(algorithm, extractable, usages, raw) {
    const key = Object.create(CryptoKey.prototype);
    setKeyState(key, { algorithm: copyAlgorithm(algorithm), extractable: !!extractable, usages: Array.from(usages), raw });
    return key;
  }

  function hmac(algorithm, key, data, usage) {
    const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
    if (name !== "HMAC") throw new DOMException("Unsupported sign algorithm: " + name, "NotSupportedError");
    const state = operationKey(key, name, usage);
    const hid = hashAlgId(state.algorithm.hash || "SHA-256");
    const payload = concatBytes([u32le(hid), packSlice(state.raw), toUint8Array(data)]);
    const resB64 = bridge(13, 5, bytesToBase64(payload), "", "");
    if (!resB64) throw new DOMException("HMAC sign failed", "OperationError");
    return base64ToBytes(resB64).buffer;
  }

  function derive(algorithm, baseKey, length, usage) {
    const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
    const raw = operationKey(baseKey, name, usage).raw;
    const outLen = length >> 3;
    if (name === "PBKDF2") {
      const hid = hashAlgId(algorithm.hash || "SHA-256");
      const payload = concatBytes([u32le(hid), u32le(algorithm.iterations >>> 0), u32le(outLen), packSlice(raw), toUint8Array(algorithm.salt)]);
      const resB64 = bridge(13, 8, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("PBKDF2 failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    }
    if (name === "HKDF") {
      const hid = hashAlgId(algorithm.hash || "SHA-256");
      const payload = concatBytes([u32le(hid), u32le(outLen), packSlice(raw), packSlice(toUint8Array(algorithm.salt)), toUint8Array(algorithm.info)]);
      const resB64 = bridge(13, 9, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("HKDF failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    }
    throw new DOMException("Unsupported deriveBits algorithm: " + name, "NotSupportedError");
  }

  const subtle = {
    async digest(algorithm, data) {
      const id = hashAlgId(algorithm);
      const resB64 = bridge(13, id, bytesToBase64(toUint8Array(data)), "", "");
      if (!resB64) throw new DOMException("digest failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async importKey(format, keyData, algorithm, extractable, keyUsages) {
      if (format !== "raw") throw new DOMException("Only raw key format is supported", "NotSupportedError");
      return secretKey(algorithm, extractable, keyUsages, toUint8Array(keyData).slice());
    },
    async exportKey(format, key) {
      const state = keyState(key);
      if (format !== "raw" || !state.extractable) throw new DOMException("Key cannot be exported", "InvalidAccessError");
      return state.raw.slice().buffer;
    },
    async generateKey(algorithm, extractable, keyUsages) {
      const lenBits = typeof algorithm === "string" ? 256 : algorithm.length || 256;
      const bytes = base64ToBytes(bridge(14, lenBits >> 3, "", "", ""));
      return secretKey(algorithm, extractable, keyUsages, bytes);
    },
    async sign(algorithm, key, data) {
      return hmac(algorithm, key, data, "sign");
    },
    async verify(algorithm, key, signature, data) {
      const expected = new Uint8Array(hmac(algorithm, key, data, "verify"));
      const actual = toUint8Array(signature);
      if (expected.length !== actual.length) return false;
      let diff = 0;
      for (let i = 0; i < expected.length; i++) diff |= expected[i] ^ actual[i];
      return diff === 0;
    },
    async encrypt(algorithm, key, data) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      if (name !== "AES-GCM") throw new DOMException("Unsupported encrypt algorithm: " + name, "NotSupportedError");
      const payload = gcmPayload(algorithm, operationKey(key, name, "encrypt").raw, data);
      const resB64 = bridge(13, 6, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("AES-GCM encrypt failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async decrypt(algorithm, key, data) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      if (name !== "AES-GCM") throw new DOMException("Unsupported decrypt algorithm: " + name, "NotSupportedError");
      const payload = gcmPayload(algorithm, operationKey(key, name, "decrypt").raw, data);
      const resB64 = bridge(13, 7, bytesToBase64(payload), "", "");
      if (resB64 === null) throw new DOMException("AES-GCM decrypt failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async deriveBits(algorithm, baseKey, length) {
      return derive(algorithm, baseKey, length, "deriveBits");
    },
    async deriveKey(algorithm, baseKey, derivedKeyType, extractable, keyUsages) {
      const bits = derive(algorithm, baseKey, derivedKeyType.length || 256, "deriveKey");
      return subtle.importKey("raw", bits, derivedKeyType, extractable, keyUsages);
    },
  };

  G.crypto = {
    subtle,
    getRandomValues(arr) {
      if (!ArrayBuffer.isView(arr)) throw new TypeError("Argument must be a TypedArray");
      const raw = base64ToBytes(bridge(14, arr.byteLength, "", "", ""));
      new Uint8Array(arr.buffer, arr.byteOffset, arr.byteLength).set(raw);
      return arr;
    },
    randomUUID() {
      const b = base64ToBytes(bridge(14, 16, "", "", ""));
      b[6] = (b[6] & 0x0f) | 0x40;
      b[8] = (b[8] & 0x3f) | 0x80;
      const hex = [];
      for (let i = 0; i < 16; i++) hex.push(b[i].toString(16).padStart(2, "0"));
      return `${hex[0]}${hex[1]}${hex[2]}${hex[3]}-${hex[4]}${hex[5]}-${hex[6]}${hex[7]}-${hex[8]}${hex[9]}-${hex[10]}${hex[11]}${hex[12]}${hex[13]}${hex[14]}${hex[15]}`;
    },
  };

  // --- Console ---
  function formatConsoleArgs(args) {
    const parts = [];
    for (let i = 0; i < args.length; i++) {
      const v = args[i];
      if (typeof v === "string") parts.push(v);
      else if (v instanceof Error) parts.push(v.stack || (v.name + ": " + v.message));
      else {
        try { parts.push(JSON.stringify(v)); } catch { parts.push(String(v)); }
      }
    }
    return parts.join(" ");
  }
  G.console = {
    log(...args) { bridge(15, "info", formatConsoleArgs(args), currentWorkerName, ""); },
    info(...args) { bridge(15, "info", formatConsoleArgs(args), currentWorkerName, ""); },
    debug(...args) { bridge(15, "debug", formatConsoleArgs(args), currentWorkerName, ""); },
    warn(...args) { bridge(15, "warn", formatConsoleArgs(args), currentWorkerName, ""); },
    error(...args) { bridge(15, "error", formatConsoleArgs(args), currentWorkerName, ""); },
  };

  // --- Cache API ---
  let currentWorkerName = "";
  const hooks = Object.create(null);
  bridge(19, hooks, "", "", "");

  function cacheKeyFor(reqOrUrl) {
    const req = reqOrUrl instanceof Request ? reqOrUrl : new Request(String(reqOrUrl));
    return { req, method: req.method.toUpperCase(), url: req.url };
  }

  function parseCacheControlMaxAge(cc) {
    if (!cc) return null;
    const lower = cc.toLowerCase();
    if (lower.includes("no-store")) return -1;
    const sm = /s-maxage\s*=\s*(\d+)/.exec(lower);
    if (sm) return Number(sm[1]);
    const ma = /max-age\s*=\s*(\d+)/.exec(lower);
    if (ma) return Number(ma[1]);
    return null;
  }

  function varyMatches(varyHeader, storedReqHeaders, incomingHeaders) {
    if (!varyHeader) return true;
    const fields = varyHeader.split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
    if (fields.includes("*")) return false;
    for (const f of fields) {
      const a = (storedReqHeaders && storedReqHeaders[f]) || "";
      const b = incomingHeaders.get(f) || "";
      if (a !== b) return false;
    }
    return true;
  }

  class Cache {
    constructor(name) { this._name = name; }
    _ns() { return currentWorkerName + ":" + this._name; }
    async match(request) {
      const { req, method, url } = cacheKeyFor(request);
      if (method !== "GET" && method !== "HEAD") return undefined;
      const raw = bridge(8, this._ns(), url, "", "");
      if (!raw) return undefined;
      const rec = JSON.parse(raw);
      const vary = rec.vary || "";
      const hdrObj = rec.headers || {};
      const storedReqHeaders = hdrObj.__req_vary || null;
      if (vary && !varyMatches(vary, storedReqHeaders, req.headers)) return undefined;
      const pairs = hdrObj.pairs || (Array.isArray(hdrObj) ? hdrObj : []);
      const bodyBytes = method === "HEAD" || NULL_BODY_STATUSES.has(rec.status) ? null : base64ToBytes(rec.body_b64 || "");
      return new Response(bodyBytes, { status: rec.status || 200, headers: pairs });
    }
    async put(request, response) {
      const { req, method, url } = cacheKeyFor(request);
      if (method !== "GET") throw new TypeError("Cache.put only supports GET requests");
      const cc = response.headers.get("cache-control");
      const maxAge = parseCacheControlMaxAge(cc);
      if (maxAge === -1) return;
      const expiresAtMs = maxAge !== null ? Date.now() + maxAge * 1000 : 0;
      const vary = response.headers.get("vary") || "";
      if (vary.trim() === "*") return;
      const reqVary = {};
      if (vary) {
        for (const f of vary.split(",").map((s) => s.trim().toLowerCase()).filter(Boolean)) {
          reqVary[f] = req.headers.get(f) || "";
        }
      }
      const bytes = await response.clone().bytes();
      const payload = JSON.stringify({
        status: response.status,
        headers: { pairs: response.headers._toPairs(), __req_vary: reqVary },
        body_b64: bytesToBase64(bytes),
        vary,
        expires_at_ms: expiresAtMs,
      });
      bridge(9, this._ns(), url, payload, "");
    }
    async delete(request) {
      const { url } = cacheKeyFor(request);
      return !!bridge(10, this._ns(), url, "", "");
    }
  }

  G.caches = {
    default: new Cache("default"),
    async open(name) { return new Cache(String(name)); },
  };

  // Every hop goes back through the same deployment policy in Goose.
  const transfers = new Map();
  hooks.__dd_transfer = (id, result) => {
    const resolve = transfers.get(id);
    transfers.delete(id);
    if (resolve) resolve(result);
  };
  function waitForFetch(id, signal) {
    return new Promise((resolve, reject) => {
      const abort = () => {
        if (!signal.aborted || !transfers.delete(id)) return;
        signal.removeEventListener("abort", abort);
        reject(signal.reason);
        bridge(29, id, "", "", "");
      };
      transfers.set(id, result => {
        signal.removeEventListener("abort", abort);
        resolve(result);
      });
      signal.addEventListener("abort", abort);
      if (signal.aborted) abort();
    });
  }
  G.fetch = async function fetch(input, init) {
    const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
    let method = req.method;
    let url = new URL(req.url);
    const headers = new Headers(req.headers);
    if (req.signal) req.signal.throwIfAborted();
    let body = method === "GET" || method === "HEAD" ? "" : bytesToBase64(await req._consumeBytes());
    for (let hop = 0; ; ++hop) {
      if (req.signal) req.signal.throwIfAborted();
      const id = bridge(11, JSON.stringify({
        method, url: url.href, headers: headers._toPairs(), body_b64: body,
      }), "", "", "");
      if (!id) throw new TypeError("fetch unavailable");
      const raw = await waitForFetch(id, req.signal);
      const res = JSON.parse(raw);
      if (res.error) throw new TypeError(res.error);
      const redirect = [301, 302, 303, 307, 308].includes(res.status);
      const location = redirect && new Headers(res.headers).get("location");
      if (redirect && req.redirect === "error") throw new TypeError("Unexpected redirect");
      if (redirect && location !== null && req.redirect !== "manual") {
        if (hop >= 20) throw new TypeError("Too many redirects");
        const next = new URL(location, url.href);
        if (url.origin !== next.origin) {
          headers.delete("authorization");
          headers.delete("cookie");
          headers.delete("proxy-authorization");
        }
        if (((res.status === 301 || res.status === 302) && method === "POST") ||
            (res.status === 303 && method !== "HEAD" && method !== "GET")) {
          method = "GET";
          body = "";
          headers.delete("content-type");
          headers.delete("content-length");
        }
        url = next;
        continue;
      }
      const empty = NULL_BODY_STATUSES.has(res.status) || method === "HEAD";
      return new Response(empty ? null : base64ToBytes(res.body_b64 || ""), {
        status: res.status, headers: res.headers, url: res.url || url.href, redirected: hop > 0,
      });
    }
  };

  // --- WebAssembly (wired to Goose es_wasm_run intrinsics) ---
  if (typeof G.__dd_wasm_module === "function") {
    const W = {
      mod: G.__dd_wasm_module, names: G.__dd_wasm_names, bytes: G.__dd_wasm_bytes,
      inst: G.__dd_wasm_instance, link: G.__dd_wasm_link, start: G.__dd_wasm_start,
      thing: G.__dd_wasm_thing, func: G.__dd_wasm_func, funcOf: G.__dd_wasm_func_of,
      funcObj: G.__dd_wasm_func_obj, call: G.__dd_wasm_call, global: G.__dd_wasm_global,
      gGet: G.__dd_wasm_global_get, gSet: G.__dd_wasm_global_set, table: G.__dd_wasm_table,
      tDo: G.__dd_wasm_table_do, mem: G.__dd_wasm_mem, memBuf: G.__dd_wasm_mem_buf,
      memGrow: G.__dd_wasm_mem_grow, info: G.__dd_wasm_info, hooks: G.__dd_wasm_hooks,
    };
    for (const k of Object.getOwnPropertyNames(G)) if (k.startsWith("__dd_wasm_")) delete G[k];

    class CompileError extends Error { constructor(m) { super(m); setErrorName(this, "CompileError"); } }
    class LinkError extends Error { constructor(m) { super(m); setErrorName(this, "LinkError"); } }
    class RuntimeError extends Error { constructor(m) { super(m); setErrorName(this, "RuntimeError"); } }
    const KIND_NAMES = ["function", "table", "memory", "global", "tag"];

    class Module {
      constructor(src) {
        const u8 = toUint8Array(src);
        const ab = u8.slice().buffer;
        const id = W.mod(ab, 0, ab.byteLength);
        if (typeof id === "string") throw new CompileError(id);
        this._id = id;
      }
      static exports(m) {
        const l = W.names(m._id, 1), out = [];
        for (let i = 0; i < l.length; i += 3) out.push({ name: l[i], kind: KIND_NAMES[l[i + 1]] });
        return out;
      }
      static imports(m) {
        const l = W.names(m._id, 0), out = [];
        for (let i = 0; i < l.length; i += 4) out.push({ module: l[i], name: l[i + 1], kind: KIND_NAMES[l[i + 2]] });
        return out;
      }
    }

    class Memory {
      constructor(desc) {
        const initial = Number(desc.initial || 0);
        const maximum = desc.maximum === undefined ? -1 : Number(desc.maximum);
        this._id = W.mem(initial, maximum, false, false, this);
      }
      get buffer() { return W.memBuf(this._id, ArrayBuffer.prototype, -1); }
      grow(delta) {
        const prev = W.memGrow(this._id, Number(delta));
        if (prev < 0) throw new RangeError("WebAssembly.Memory.grow failed");
        return prev;
      }
    }

    function wrapThing(kind, id) {
      if (kind === 0) return W.funcObj(id);
      if (kind === 2) {
        const m = Object.create(Memory.prototype);
        m._id = id;
        return W.info(2, id, 4, m);
      }
      return { _kind: kind, _id: id };
    }

    class Instance {
      constructor(module, importObject = {}) {
        const imps = W.names(module._id, 0);
        const resolved = [];
        for (let i = 0; i < imps.length; i += 4) {
          const modObj = importObject && importObject[imps[i]];
          if (!modObj) throw new LinkError(`Missing import module "${imps[i]}"`);
          const val = modObj[imps[i + 1]];
          const kind = imps[i + 2];
          const idx = imps[i + 3];
          if (kind === 0) {
            if (typeof val !== "function") throw new LinkError(`Import "${imps[i]}.${imps[i + 1]}" must be a function`);
            const existing = W.funcOf(val);
            resolved.push(existing >= 0 ? existing : W.func(val, W.info(5, idx, 0)));
          } else if (kind === 2) {
            resolved.push(val._id);
          } else if (kind === 3) {
            const t = W.info(5, idx, 1);
            resolved.push(typeof val === "object" && val && val._id !== undefined ? val._id : W.global(t, false, val));
          } else {
            resolved.push(val._id);
          }
        }
        const instId = W.inst(module._id, this);
        for (let i = 0; i < resolved.length; i++) {
          if (!W.link(instId, i, resolved[i])) throw new LinkError("Import link type mismatch");
        }
        W.start(instId);
        const exps = W.names(module._id, 1);
        const out = Object.create(null);
        for (let i = 0; i < exps.length; i += 3) {
          const tid = W.thing(instId, exps[i + 1], exps[i + 2]);
          out[exps[i]] = wrapThing(exps[i + 1], tid);
        }
        this._id = instId;
        this.exports = Object.freeze(out);
      }
    }

    W.hooks(
      (msg) => new RuntimeError(msg),
      (id, index, n) => function (...args) { return W.call(id, args); },
      (id) => new RuntimeError("Wasm exception " + id),
      (v, n) => [...v],
    );

    G.WebAssembly = {
      CompileError, LinkError, RuntimeError, Module, Instance, Memory,
      validate(src) {
        const u8 = toUint8Array(src);
        return u8.byteLength > 0 && typeof W.mod(u8.slice().buffer, 0, u8.byteLength) !== "string";
      },
      async compile(src) { return new Module(src); },
      async instantiate(src, imports) {
        if (src instanceof Module) return new Instance(src, imports);
        const module = new Module(src);
        return { module, instance: new Instance(module, imports) };
      },
    };
  }

  // --- Worker env bindings (KV, Memory, Service, Assets) ---
  function decodeKvValue(rec, type) {
    const bytes = base64ToBytes(rec.val_b64 || "");
    if (type === "auto" && rec.enc === "bytes") return bytes;
    if (type === "arrayBuffer" || (type === "auto" && rec.enc === "arrayBuffer")) return bytes.buffer;
    if (type === "stream") {
      return new ReadableStream({ start(c) { if (bytes.length > 0) c.enqueue(bytes); c.close(); } });
    }
    const text = utf8Decode(bytes);
    if (type === "text") return text;
    if (type === "json" || rec.enc === "json") {
      try { return JSON.parse(text); } catch { return text; }
    }
    return text;
  }

  function makeKvBinding(worker, binding) {
    return {
      async get(key, opts) {
        const type = typeof opts === "string" ? opts : (opts && opts.type) || "auto";
        const raw = bridge(1, worker, binding, String(key), "");
        if (!raw) return null;
        return decodeKvValue(JSON.parse(raw), type);
      },
      async put(key, value) {
        let enc = "text";
        let bytes;
        if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
          enc = value instanceof ArrayBuffer ? "arrayBuffer" : "bytes";
          bytes = toUint8Array(value);
        } else if (typeof value === "string") {
          enc = "text";
          bytes = utf8Encode(value);
        } else {
          enc = "json";
          bytes = utf8Encode(JSON.stringify(value));
        }
        const ok = bridge(2, worker, binding, String(key), JSON.stringify({ val_b64: bytesToBase64(bytes), enc }));
        if (!ok) throw new Error("KV put failed");
      },
      async delete(key) {
        const ok = bridge(3, worker, binding, String(key), "");
        if (!ok) throw new Error("KV delete failed");
      },
      async list(opts = {}) {
        const payload = JSON.stringify({
          prefix: opts && opts.prefix ? String(opts.prefix) : "",
          limit: opts && opts.limit ? Number(opts.limit) : 1000,
          cursor: opts && opts.cursor != null ? String(opts.cursor) : undefined,
        });
        const raw = bridge(4, worker, binding, payload, "");
        if (!raw) throw new Error("KV list failed");
        return JSON.parse(raw).map(row => ({ key: row.key, value: decodeKvValue(row, "auto") }));
      },
    };
  }

  let activeMemoryTxDepth = 0;

  function memoryEntries(values, opts) {
    const prefix = opts && opts.prefix ? String(opts.prefix) : "";
    const limit = opts && opts.limit != null ? Number(opts.limit) : Infinity;
    const keys = [...values.keys()].filter(k => k.startsWith(prefix)).sort();
    if (opts && opts.reverse) keys.reverse();
    const entries = [];
    for (const key of keys) {
      if (entries.length >= limit) break;
      entries.push({ key, value: decodeStructured(values.get(key)) });
    }
    return entries;
  }

  function makeMemoryBinding(worker, binding) {
    function loadSnapshot(entityKey, query = "") {
      const raw = bridge(5, worker, binding, entityKey, query);
      if (!raw) throw new Error("memory snapshot load failed");
      return JSON.parse(raw);
    }

    function makeStub(entityKey) {
      const idObj = {
        name: entityKey,
        toString() { return entityKey; },
        valueOf() { return entityKey; },
      };
      return {
        id: idObj,
        async read(cb) {
          if (typeof cb !== "function") throw new TypeError("memory.read callback must be a function");
          if (activeMemoryTxDepth > 0) throw new Error("nested memory transactions are not allowed");
          const snapshot = loadSnapshot(entityKey, "d");
          const map = new Map();
          for (const it of snapshot.items) map.set(it.k, it.v);
          const missing = new Set();
          const ranges = [];
          let points = 0;
          let alive = true;
          function covered(key) {
            return !snapshot.partial || ranges.some(prefix => key.startsWith(prefix));
          }
          function fetchItems(kind, key) {
            const rows = loadSnapshot(entityKey, kind + snapshot.version + ":" + key).items;
            for (const row of rows) map.set(row.k, row.v);
            if (kind === "l") {
              if (key) ranges.push(key);
              else snapshot.partial = false;
            } else if (!rows.length) missing.add(key);
          }
          const view = {
            get(k) {
              if (!alive) throw new Error("memory snapshot handle has expired");
              const key = String(k);
              if (!map.has(key) && !missing.has(key) && !covered(key)) {
                // Bound round trips for callbacks walking the entire entity.
                if (points++ < 16) fetchItems("g", key);
                else fetchItems("l", "");
              }
              const raw = map.get(key);
              return raw === undefined ? null : decodeStructured(raw);
            },
            list(opts = {}) {
              if (!alive) throw new Error("memory snapshot handle has expired");
              const prefix = opts && opts.prefix ? String(opts.prefix) : "";
              if (!covered(prefix)) fetchItems("l", prefix);
              return memoryEntries(map, { prefix, limit: opts?.limit, reverse: opts?.reverse });
            },
          };
          activeMemoryTxDepth++;
          try {
            const result = cb(view);
            if (result && (typeof result === "object" || typeof result === "function") && typeof result.then === "function") {
              throw new TypeError("memory.read callback must be synchronous");
            }
            return result;
          } finally {
            alive = false;
            activeMemoryTxDepth--;
            map.clear();
            missing.clear();
            snapshot.items.length = ranges.length = 0;
          }
        },
        async atomic(cb, opts = {}) {
          if (typeof cb !== "function") throw new TypeError("memory.atomic callback must be a function");
          if (activeMemoryTxDepth > 0) throw new Error("nested memory transactions are not allowed");
          const idemKey = opts && opts.idempotencyKey ? String(opts.idempotencyKey) : "";
          if (idemKey) {
            const hit = bridge(6, worker, binding, entityKey, idemKey);
            if (hit !== null && hit !== undefined) {
              return decodeStructured(hit);
            }
          }
          const snapshot = loadSnapshot(entityKey);
          const items = snapshot.items;
          const map = new Map();
          for (const it of items) map.set(it.k, it.v);
          const staged = new Map(); // key -> {op:"put", v} | {op:"del"}
          const socketActions = [];
          let accepted = false;
          const outbox = [];
          let alive = true;
          const tx = {
            get(k) {
              if (!alive) throw new Error("memory transaction handle has expired");
              const ks = String(k);
              if (staged.has(ks)) {
                const s = staged.get(ks);
                return s.op === "del" ? null : decodeStructured(s.v);
              }
              const raw = map.get(ks);
              return raw === undefined ? null : decodeStructured(raw);
            },
            emit(kind, payload) {
              if (!alive) throw new Error("memory transaction handle has expired");
              if (typeof kind !== "string" || !kind.trim()) throw new TypeError("Expected a Memory effect kind");
              outbox.push({ kind, payload: encodeStructured(payload) });
            },
            put(k, val) {
              if (!alive) throw new Error("memory transaction handle has expired");
              staged.set(String(k), { op: "put", v: encodeStructured(val), e: "v1" });
            },
            delete(k) {
              if (!alive) throw new Error("memory transaction handle has expired");
              const ks = String(k);
              const existed = staged.has(ks) ? staged.get(ks).op !== "del" : map.has(ks);
              staged.set(ks, { op: "del" });
              return existed;
            },
            list(opts = {}) {
              if (!alive) throw new Error("memory transaction handle has expired");
              const merged = new Map(map);
              for (const [k, s] of staged.entries()) {
                if (s.op === "del") merged.delete(k);
                else merged.set(k, s.v);
              }
              return memoryEntries(merged, opts);
            },
            accept(request) {
              if (!alive) throw new Error("memory transaction handle has expired");
              let handle;
              for (const [id, stream] of activeStreams) {
                if (stream.request === request) {
                  handle = bridge(28, id, worker, binding, entityKey);
                  break;
                }
              }
              if (!handle) throw new TypeError("Expected a pending WebSocket upgrade");
              accepted = true;
              const resp = new Response(null, { status: 101, _wsHandle: handle });
              return { handle, response: resp };
            },
            sockets: {
              send(handle, data) {
                if (!alive) throw new Error("memory transaction handle has expired");
                const isBin = data instanceof ArrayBuffer || ArrayBuffer.isView(data);
                socketActions.push({
                  kind: isBin ? "binary" : "text",
                  handle: String(handle),
                  data: isBin ? bytesToBase64(toUint8Array(data)) : String(data),
                });
              },
              close(handle, code = 1000, reason = "") {
                if (!alive) throw new Error("memory transaction handle has expired");
                socketActions.push({
                  kind: "close",
                  handle: String(handle),
                  code: Number(code),
                  data: String(reason),
                });
              },
              list() {
                if (!alive) throw new Error("memory transaction handle has expired");
                const raw = bridge(16, worker, binding, entityKey, "");
                return raw ? JSON.parse(raw) : [];
              },
            },
          };

          let result;
          activeMemoryTxDepth++;
          try {
            result = cb(tx);
            if (result && (typeof result === "object" || typeof result === "function") && typeof result.then === "function") {
              throw new TypeError("memory.atomic callback must be synchronous");
            }
          } finally {
            alive = false;
            activeMemoryTxDepth--;
          }

          const ops = [];
          for (const [k, s] of staged.entries()) {
            if (s.op === "put") ops.push({ op: "put", k, v: s.v, e: s.e });
            else ops.push({ op: "del", k });
          }
          const resultBlob = idemKey ? encodeStructured(result) : "";
          const commitPayload = JSON.stringify({
            version: snapshot.version,
            ops,
            actions: socketActions,
            accepted: accepted || undefined,
            idem_key: idemKey,
            idem_result: resultBlob,
            outbox,
          });
          const commitRaw = bridge(7, worker, binding, entityKey, commitPayload);
          const commitRes = commitRaw ? JSON.parse(commitRaw) : { status: 0 };
          if (commitRes.status === 2) {
            return decodeStructured(commitRes.replay);
          }
          if (commitRes.status === -1) {
            const conflict = new Error("memory.atomic snapshot changed before commit");
            setErrorName(conflict, "MemoryConflictError");
            throw conflict;
          }
          if (commitRes.status !== 1) {
            throw new Error("memory.atomic commit failed");
          }
          return result;
        },
      };
    }

    return {
      idFromName(name) {
        const key = String(name);
        return { name: key, toString() { return key; }, valueOf() { return key; } };
      },
      get(idOrName) {
        const key = typeof idOrName === "string" ? idOrName : String(idOrName);
        return makeStub(key);
      },
    };
  }

  // Service calls cross realms as serialized data. The target constructs
  // its own Request, environment and task list. No ambient worker switch.
  hooks.__dd_service = async (raw, depth) => {
    try {
      await initialized;
      const data = JSON.parse(raw);
      const req = new Request(data.url, { method: data.method, headers: data.headers,
        body: data.body_b64 ? base64ToBytes(data.body_b64) : undefined });
      const work = [];
      const env = buildEnv(currentWorkerName, entry.config, depth);
      const response = await entry.handler.fetch(req, env, {
        waitUntil(p) { work.push(Promise.resolve(p).catch(() => {})); },
        passThroughOnException() {},
      });
      if (!(response instanceof Response)) throw new TypeError("Invalid service response");
      const bytes = await response._consumeBytes();
      await Promise.all(work);
      return JSON.stringify({ status: response.status, headers: response.headers._toPairs(), body_b64: bytesToBase64(bytes) });
    } catch (e) {
      return JSON.stringify({ error: String(e) });
    }
  };

  hooks.__dd_dispatch_service = (id, raw, depth) => {
    hooks.__dd_service(raw, depth).then(result => bridge(26, id, result, "", ""));
  };

  function makeServiceBinding(targetWorker, depth) {
    return {
      async fetch(input, init) {
        if (depth >= 16) throw new Error("service binding recursion depth exceeded");
        const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
        const body = req.method === "GET" || req.method === "HEAD" ? "" : bytesToBase64(await req._consumeBytes());
        const payload = JSON.stringify({ method: req.method, url: req.url, headers: req.headers._toPairs(), body_b64: body });
        const id = bridge(18, targetWorker, payload, String(depth + 1), "");
        if (!id) throw new Error("service target worker unavailable: " + targetWorker);
        const raw = id < 0 ? bridge(12, targetWorker, payload, "", "") :
          await new Promise(resolve => transfers.set(id, resolve));
        if (!raw) throw new TypeError("service binding fetch failed");
        const res = JSON.parse(raw);
        if (res.error) throw new Error(res.error);
        const empty = req.method === "HEAD" || NULL_BODY_STATUSES.has(res.status);
        return new Response(empty ? null : base64ToBytes(res.body_b64), { status: res.status, headers: res.headers });
      },
    };
  }

  function makeAssetsBinding(worker) {
    return {
      async fetch(input) {
        const req = input instanceof Request ? input : new Request(String(input));
        const u = new URL(req.url);
        const raw = bridge(17, worker, u.pathname, "", "");
        if (!raw) return new Response("not found", { status: 404 });
        const res = JSON.parse(raw);
        if (!res.found) return new Response("not found", { status: 404 });
        const body = req.method === "HEAD" ? null : base64ToBytes(res.body_b64 || "");
        return new Response(body, { status: res.status || 200, headers: res.headers || [] });
      },
    };
  }

  function buildEnv(worker, config, depth = 0) {
    const env = {};
    const bindings = (config && config.bindings) || [];
    for (const b of bindings) {
      if (b.type === "kv") env[b.binding] = makeKvBinding(worker, b.binding);
      else if (b.type === "memory") env[b.binding] = makeMemoryBinding(worker, b.binding);
      else if (b.type === "service") env[b.binding] = makeServiceBinding(b.service, depth);
    }
    env.ASSETS = makeAssetsBinding(worker);
    return env;
  }

  // --- ES Module Loader for Workers & server_modules ---
  function normalizeModPath(p) {
    const parts = String(p).replace(/\\/g, "/").split("/");
    const out = [];
    for (const seg of parts) {
      if (!seg || seg === ".") continue;
      if (seg === "..") { if (out.length === 0) throw new Error("module path escapes root"); out.pop(); }
      else out.push(seg);
    }
    return out.join("/");
  }

  function resolveModPath(from, spec) {
    if (spec.startsWith("/")) return normalizeModPath(spec);
    if (!spec.startsWith("./") && !spec.startsWith("../")) {
      throw new Error(`Unsupported bare module import: ${spec}`);
    }
    const idx = from.lastIndexOf("/");
    const dir = idx >= 0 ? from.slice(0, idx + 1) : "";
    return normalizeModPath(dir + spec);
  }

  let initialized;
  let entry; // One module graph per worker generation.

  async function instantiateModuleGraph(entrySource, serverModules) {
    const table = new Map();
    table.set("worker.js", { kind: "ESModule", source: entrySource });
    for (const sm of (serverModules || [])) {
      const p = normalizeModPath(sm.path);
      const kind = sm.type || sm.kind || "ESModule";
      const bytes = base64ToBytes(sm.content_base64 || "");
      table.set(p, { kind, bytes, source: utf8Decode(bytes) });
    }

    const cache = new Map();
    function loadMod(path) {
      if (cache.has(path)) return cache.get(path);
      const entry = table.get(path);
      if (!entry) throw new Error(`Module not found: ${path}`);
      const m = {
        path,
        ns: Object.create(null, { [Symbol.toStringTag]: { value: "Module" } }),
        deps: [],
        exports: [],
        make: null,
        body: null,
        evaluation: null,
      };
      let imports = [];
      const kind = entry.kind;
      if (kind === "Json" || kind === "json" || kind === "JSON") {
        const val = JSON.parse(entry.source);
        m.exports = [["default", -1, null]];
        m.make = () => [() => {}, () => val];
      } else if (kind === "Text" || kind === "text") {
        const val = entry.source;
        m.exports = [["default", -1, null]];
        m.make = () => [() => {}, () => val];
      } else if (kind === "Data" || kind === "data" || kind === "bytes") {
        const val = entry.bytes.slice().buffer;
        m.exports = [["default", -1, null]];
        m.make = () => [() => {}, () => val];
      } else if (kind === "CompiledWasm" || kind === "wasm" || kind === "compiledwasm") {
        const val = new WebAssembly.Module(entry.bytes);
        m.exports = [["default", -1, null]];
        m.make = () => [() => {}, () => val];
      } else {
        const [makeFn, reqs, _imps, exps, _isAsync] = compileModule(entry.source, path);
        m.make = makeFn;
        m.exports = exps;
        imports = reqs;
      }
      // Cache before descending so cyclic imports share the namespace.
      cache.set(path, m);
      try {
        for (const [spec] of imports) m.deps.push(loadMod(resolveModPath(path, spec)));
      } catch (error) {
        cache.delete(path);
        throw error;
      }
      return m;
    }

    function link(m, visited, order, pending) {
      if (visited.has(m)) return;
      visited.add(m);
      if (!m.evaluation) {
        for (const d of m.deps) link(d, visited, order, pending);
      }
      order.push(m);
      if (m.body) return;
      const meta = Object.create(null);
      meta.url = "file:///" + m.path;
      const dynamicImport = async spec => importModule(resolveModPath(m.path, spec));
      const [body, ...getters] = m.make(meta, dynamicImport, ...m.deps.map((d) => d.ns));
      m.body = body;
      m.bindings = new Map();
      const explicit = new Set();
      const forwards = [];
      let g = 0;
      for (const [name, dep, imported] of m.exports) {
        if (name !== null) explicit.add(name);
        if (dep < 0) m.bindings.set(name, getters[g++]);
        else if (name !== null && imported === null) m.bindings.set(name, () => m.deps[dep].ns);
        else forwards.push({ source: m.deps[dep], name, imported });
      }
      pending.push({ m, explicit, forwards });
    }

    function forwardBinding(bindings, name, getter) {
      const prev = bindings.get(name);
      if (getter === undefined || prev === getter || prev === null) return false;
      bindings.set(name, prev === undefined ? getter : null);
      return true;
    }

    function installExports(pending) {
      // Propagate live getters, never values. A cycle can expose new names
      // on either side until every binding is stable. null means ambiguous.
      let changed = true;
      while (changed) {
        changed = false;
        for (const { m, explicit, forwards } of pending) {
          for (const { source, name, imported } of forwards) {
            if (name !== null) {
              if (forwardBinding(m.bindings, name, source.bindings.get(imported))) changed = true;
              continue;
            }
            for (const [key, getter] of source.bindings) {
              if (key === "default" || explicit.has(key)) continue;
              if (forwardBinding(m.bindings, key, getter)) changed = true;
            }
          }
        }
      }
      for (const { m } of pending) {
        for (const [name, getter] of m.bindings) {
          if (getter) Object.defineProperty(m.ns, name, { get: getter, enumerable: true });
        }
      }
    }

    async function importModule(path) {
      const m = loadMod(path);
      const order = [];
      const pending = [];
      link(m, new Set(), order, pending);
      installExports(pending);
      // Keep depth-first evaluation order. Concurrent imports share each
      // module's promise, including a failed evaluation or top-level await.
      for (const dep of order) {
        if (!dep.evaluation) dep.evaluation = Promise.resolve().then(() => dep.body());
        await dep.evaluation;
      }
      return m.ns;
    }
    return importModule("worker.js");
  }

  // --- Host invocation hooks ---
  hooks.__dd_last_done = false;
  hooks.__dd_last_error = "";

  hooks.__dd_load_worker = function (workerName, source, configJson, serverModulesJson) {
    currentWorkerName = workerName;
    hooks.__dd_last_done = false;
    hooks.__dd_last_error = "";
    const config = configJson ? JSON.parse(configJson) : {};
    const serverModules = serverModulesJson ? JSON.parse(serverModulesJson) : [];
    initialized = Promise.resolve()
      .then(() => instantiateModuleGraph(source, serverModules))
      .then((ns) => {
        const handler = ns.default;
        if (!handler || (typeof handler.fetch !== "function" && typeof handler.wake !== "function")) {
          throw new TypeError("Worker module must export default object with fetch() handler");
        }
        entry = { handler, config };
        hooks.__dd_last_done = true;
      })
      .catch((e) => {
        hooks.__dd_last_error = e && e.stack ? String(e.stack) : String(e);
        hooks.__dd_last_done = true;
      });
  };

  // --- Streaming fetch hooks for production and development ---
  const activeStreams = new Map();

  hooks.__dd_start_stream_fetch = function (streamId, workerName, reqJson, hasReqBody, devMode) {
    const reqData = JSON.parse(reqJson);
    const method = (reqData.method || "GET").toUpperCase();
    const st = {
      abortController: new AbortController(),
      reqController: null,
      reader: null,
      cancelled: false,
      workerName,
      doneSent: false,
    };
    activeStreams.set(streamId, st);

    let reqBody = undefined;
    if (method !== "GET" && method !== "HEAD") {
      if (hasReqBody) {
        reqBody = new ReadableStream({
          start(controller) {
            st.reqController = controller;
          },
          cancel() {
            st.reqController = null;
          },
        });
      } else if (reqData.body_b64) {
        const b = base64ToBytes(reqData.body_b64);
        if (b.length > 0) reqBody = b;
      }
    }

    const request = new Request(reqData.url, {
      method,
      headers: reqData.headers || [],
      body: reqBody,
      signal: st.abortController.signal,
    });

    const head = method === "HEAD";
    const acceptEncoding = head && !devMode && request.headers.get("accept-encoding");
    st.request = request;
    const waitList = [];
    const ctx = {
      waitUntil(p) { waitList.push(Promise.resolve(p).catch(() => {})); },
      passThroughOnException() {},
    };

    initialized
      .then(() => {
        if (st.cancelled) return;
        return entry.handler.fetch(request, buildEnv(workerName, entry.config), ctx);
      })
      .then(async (resp) => {
        if (st.cancelled) return;
        if (!(resp instanceof Response)) throw new TypeError("Worker fetch() must return a Response");
        const isNull = NULL_BODY_STATUSES.has(resp.status);
        const isStreaming = !head && !isNull && resp._bodyStream instanceof ReadableStream && !resp._wsHandle;
        if (!isStreaming) {
          // HEAD normally needs only the length. Pass buffered bytes when
          // the host may compress them, but never drain a stream to measure it.
          const measureEncoded = acceptEncoding && acceptEncoding !== "identity";
          const respBytes = isNull || head ? (measureEncoded && resp._bodyBytes || new Uint8Array(0))
            : await resp._consumeBytes();
          if (!st.cancelled) {
            const headers = resp.headers._toPairs();
            if (head && !isNull && resp._bodyBytes && !resp.headers.has("content-length")) {
              headers.push(["content-length", String(resp._bodyBytes.byteLength)]);
            }
            bridge(devMode ? 21 : 20, streamId, JSON.stringify({
              streaming: false,
              status: resp.status,
              headers,
              body_b64: bytesToBase64(respBytes),
              ws_handle: resp._wsHandle || "",
            }), "", "");
          }
          return;
        }
        bridge(21, streamId, JSON.stringify({
          streaming: true,
          status: resp.status,
          headers: resp.headers._toPairs(),
          body_b64: "",
          ws_handle: "",
        }), "", "");
        const reader = resp._bodyStream.getReader();
        st.reader = reader;
        try {
          while (!st.cancelled) {
            // The production transport grants one pull after the preceding
            // write (and any encoding work) has drained.
            if (!devMode) await new Promise(resolve => { st.resume = resolve; });
            if (st.cancelled) break;
            const chunk = await reader.read();
            if (st.cancelled) break;
            if (chunk.done) {
              bridge(22, streamId, null);
              st.doneSent = true;
              break;
            }
            bridge(22, streamId, responseBytes(reader, chunk.value));
          }
        } finally {
          st.reader = null;
          try { reader.releaseLock(); } catch {}
        }
      })
      .catch((e) => {
        if (!st.cancelled) {
          const msg = e && e.stack ? String(e.stack) : String(e);
          bridge(24, streamId, msg, "", "");
        }
      })
      .then(async () => {
        // Publish the HTTP result first. Keep the invocation pinned until
        // background work, including any tasks it registers, has settled.
        while (waitList.length) await Promise.all(waitList.splice(0, waitList.length));
      })
      .finally(() => {
        if (activeStreams.delete(streamId)) bridge(23, streamId, workerName, "", "");
      });
  };

  hooks.__dd_stream_req_chunk = function (streamId, b64) {
    const st = activeStreams.get(streamId);
    if (!st || st.cancelled || !st.reqController) return;
    const bytes = base64ToBytes(b64);
    if (bytes.length > 0) {
      try { st.reqController.enqueue(bytes); } catch {}
    }
  };

  hooks.__dd_stream_req_eof = function (streamId) {
    const st = activeStreams.get(streamId);
    if (!st || !st.reqController) return;
    const ctrl = st.reqController;
    st.reqController = null;
    try { ctrl.close(); } catch {}
  };

  hooks.__dd_stream_pull = function (streamId) {
    const st = activeStreams.get(streamId);
    if (st && st.resume) {
      const resume = st.resume;
      st.resume = null;
      resume();
    }
  };

  hooks.__dd_limit = function (id) {
    // Cleanup runs on a fresh host turn. Do not execute user cancel hooks
    // while unwinding a depleted invocation.
    for (const [sid, st] of activeStreams) {
      if (id && sid !== id) continue;
      st.cancelled = true;
      activeStreams.delete(sid);
      bridge(24, sid, "worker execution budget exhausted", "", "");
      bridge(23, sid, st.workerName, "", "");
    }
    activeMemoryTxDepth = 0;
  };

  hooks.__dd_stream_cancel = function (streamId) {
    const st = activeStreams.get(streamId);
    if (!st) return;
    st.cancelled = true;
    activeStreams.delete(streamId);
    bridge(23, streamId, st.workerName, "", "");
    // Notify work waiting on request.signal even before a response reader exists.
    try { st.abortController.abort(); } catch {}
    const reason = st.abortController.signal.reason;
    if (st.resume) st.resume();
    const ctrl = st.reqController;
    st.reqController = null;
    if (ctrl) {
      try { ctrl.error(reason); } catch {}
    }
    const reader = st.reader;
    st.reader = null;
    if (reader) {
      try { Promise.resolve(reader.cancel(reason)).catch(() => {}); } catch {}
    }
  };

  hooks.__dd_invoke_wake = async function (id, workerName, binding, entityKey, evJson) {
    await initialized;
    if (!entry || typeof entry.handler.wake !== "function") {
      bridge(27, id, "", "", "");
      return;
    }
    const evData = JSON.parse(evJson);
    const memBinding = makeMemoryBinding(workerName, binding);
    const event = {
      type: evData.type,
      handle: evData.handle,
      data: evData.binary ? base64ToBytes(evData.data_b64 || "").buffer : evData.data,
      code: evData.code,
      reason: evData.reason,
      stub: memBinding.get(entityKey),
    };
    const env = buildEnv(workerName, entry.config);
    Promise.resolve()
      .then(() => entry.handler.wake(event, env))
      .then(() => bridge(27, id, "", "", ""),
        e => bridge(27, id, String(e && e.stack || e), "", ""));
  };
})();
