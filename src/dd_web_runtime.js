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

  function utf8Decode(bytes, fatal = false) {
    const u8 = toUint8Array(bytes);
    const len = u8.length;
    if (len === 0) return "";
    if (!fatal && $ && $.utf8Decode) return $.utf8Decode(u8.buffer, u8.byteOffset, u8.byteLength);
    // Fast path for pure ASCII (zero per-char string allocations).
    let ascii = true;
    for (let k = 0; k < len; k++) {
      if (u8[k] >= 0x80) { ascii = false; break; }
    }
    if (ascii) return asciiBytesToString(u8);
    const parts = [];
    const chunk = [];
    const flush = () => {
      if (chunk.length > 0) {
        parts.push(String.fromCharCode.apply(null, chunk));
        chunk.length = 0;
      }
    };
    let i = 0;
    while (i < len) {
      const b0 = u8[i++];
      if (b0 < 0x80) {
        chunk.push(b0);
      } else if ((b0 & 0xe0) === 0xc0 && i < len) {
        const b1 = u8[i++];
        const cp = ((b0 & 0x1f) << 6) | (b1 & 0x3f);
        if ((b1 & 0xc0) !== 0x80 || cp < 0x80) {
          if (fatal) throw new TypeError("Invalid UTF-8 sequence");
          chunk.push(0xfffd);
        } else chunk.push(cp);
      } else if ((b0 & 0xf0) === 0xe0 && i + 1 < len) {
        const b1 = u8[i++], b2 = u8[i++];
        const cp = ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
        if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80 || cp < 0x800) {
          if (fatal) throw new TypeError("Invalid UTF-8 sequence");
          chunk.push(0xfffd);
        } else chunk.push(cp);
      } else if ((b0 & 0xf8) === 0xf0 && i + 2 < len) {
        const b1 = u8[i++], b2 = u8[i++], b3 = u8[i++];
        const cp = ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
        if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80 || cp < 0x10000 || cp > 0x10ffff) {
          if (fatal) throw new TypeError("Invalid UTF-8 sequence");
          chunk.push(0xfffd);
        } else {
          const adj = cp - 0x10000;
          chunk.push(0xd800 | (adj >> 10), 0xdc00 | (adj & 0x3ff));
        }
      } else {
        if (fatal) throw new TypeError("Invalid UTF-8 sequence");
        chunk.push(0xfffd);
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
  class DOMException extends Error {
    constructor(message = "", name = "Error") {
      super(String(message));
      this.name = String(name);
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
      const bytes = utf8Encode(src);
      const n = Math.min(bytes.length, dest.byteLength);
      dest.set(bytes.subarray(0, n));
      return { read: n, written: n };
    }
  }

  class TextDecoder {
    constructor(label = "utf-8", options = {}) {
      this.encoding = String(label || "utf-8").trim().toLowerCase();
      this.fatal = !!options.fatal;
      this.ignoreBOM = !!options.ignoreBOM;
    }
    decode(input = new Uint8Array(0)) {
      let bytes = toUint8Array(input);
      if (!this.ignoreBOM && bytes.length >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf) {
        bytes = bytes.subarray(3);
      }
      return utf8Decode(bytes, this.fatal);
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
        item.fn.call(this, event);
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
      if (typeof this.onabort === "function") this.onabort(ev);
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

  // --- URLSearchParams & URL ---
  function encodeFormComponent(s) {
    return encodeURIComponent(String(s)).replace(/%20/g, "+");
  }
  function decodeFormComponent(s) {
    try { return decodeURIComponent(String(s).replace(/\+/g, " ")); }
    catch { return String(s).replace(/\+/g, " "); }
  }

  class URLSearchParams {
    constructor(init = "") {
      this._list = [];
      this._onChange = null;
      if (init instanceof URLSearchParams) {
        for (const [k, v] of init._list) this._list.push([k, v]);
      } else if (Array.isArray(init)) {
        for (const pair of init) {
          if (!Array.isArray(pair) || pair.length !== 2) throw new TypeError("URLSearchParams tuple must have 2 elements");
          this._list.push([String(pair[0]), String(pair[1])]);
        }
      } else if (init && typeof init === "object") {
        for (const k of Object.keys(init)) this._list.push([String(k), String(init[k])]);
      } else if (typeof init === "string" && init.length > 0) {
        const raw = init.startsWith("?") ? init.slice(1) : init;
        for (const part of raw.split("&")) {
          if (!part) continue;
          const eq = part.indexOf("=");
          if (eq < 0) this._list.push([decodeFormComponent(part), ""]);
          else this._list.push([decodeFormComponent(part.slice(0, eq)), decodeFormComponent(part.slice(eq + 1))]);
        }
      }
    }
    _notify() { if (this._onChange) this._onChange(); }
    get size() { return this._list.length; }
    append(name, value) { this._list.push([String(name), String(value)]); this._notify(); }
    delete(name, value) {
      const k = String(name);
      const hasVal = arguments.length > 1 && value !== undefined;
      const v = hasVal ? String(value) : "";
      this._list = this._list.filter(([ek, ev]) => ek !== k || (hasVal && ev !== v));
      this._notify();
    }
    get(name) {
      const k = String(name);
      for (const [ek, ev] of this._list) if (ek === k) return ev;
      return null;
    }
    getAll(name) {
      const k = String(name);
      const out = [];
      for (const [ek, ev] of this._list) if (ek === k) out.push(ev);
      return out;
    }
    has(name, value) {
      const k = String(name);
      const hasVal = arguments.length > 1 && value !== undefined;
      const v = hasVal ? String(value) : "";
      return this._list.some(([ek, ev]) => ek === k && (!hasVal || ev === v));
    }
    set(name, value) {
      const k = String(name), v = String(value);
      let found = false;
      const next = [];
      for (const pair of this._list) {
        if (pair[0] === k) {
          if (!found) { next.push([k, v]); found = true; }
        } else next.push(pair);
      }
      if (!found) next.push([k, v]);
      this._list = next;
      this._notify();
    }
    sort() {
      this._list.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      this._notify();
    }
    toString() {
      return this._list.map(([k, v]) => encodeFormComponent(k) + "=" + encodeFormComponent(v)).join("&");
    }
    forEach(cb, thisArg) { for (const [k, v] of this._list) cb.call(thisArg, v, k, this); }
    *entries() { for (const pair of this._list) yield [pair[0], pair[1]]; }
    *keys() { for (const [k] of this._list) yield k; }
    *values() { for (const [, v] of this._list) yield v; }
    [Symbol.iterator]() { return this.entries(); }
  }

  function normalizeDotSegments(path) {
    const trailing = path.endsWith("/") || path.endsWith("/.") || path.endsWith("/..");
    const parts = path.split("/");
    const out = [];
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i];
      if (p === "." || (p === "" && i === 0)) continue;
      if (p === "..") { if (out.length > 0) out.pop(); }
      else out.push(p);
    }
    let res = "/" + out.join("/");
    if (trailing && !res.endsWith("/")) res += "/";
    return res;
  }

  function defaultPortFor(proto) {
    if (proto === "http:" || proto === "ws:") return "80";
    if (proto === "https:" || proto === "wss:") return "443";
    return "";
  }

  class URL {
    constructor(input, base) {
      let s = String(input).trim();
      let b = base !== undefined ? (base instanceof URL ? base : new URL(base)) : null;
      const schemeMatch = /^([a-zA-Z][a-zA-Z0-9+.-]*):(.*)$/s.exec(s);
      if (!schemeMatch) {
        if (!b) throw new TypeError("Invalid URL: " + s);
        if (s.startsWith("//")) {
          s = b.protocol + s;
        } else if (s.startsWith("/")) {
          s = b.origin + s;
        } else if (s.startsWith("?")) {
          s = b.origin + b.pathname + s;
        } else if (s.startsWith("#")) {
          s = b.origin + b.pathname + b.search + s;
        } else {
          const dir = b.pathname.slice(0, b.pathname.lastIndexOf("/") + 1);
          s = b.origin + dir + s;
        }
      }
      const m = /^([a-zA-Z][a-zA-Z0-9+.-]*):(\/\/)?(.*)$/s.exec(s);
      if (!m) throw new TypeError("Invalid URL: " + input);
      this._protocol = m[1].toLowerCase() + ":";
      let rest = m[3];
      let hash = "";
      const hashIdx = rest.indexOf("#");
      if (hashIdx >= 0) { hash = rest.slice(hashIdx); rest = rest.slice(0, hashIdx); }
      let search = "";
      const qIdx = rest.indexOf("?");
      if (qIdx >= 0) { search = rest.slice(qIdx); rest = rest.slice(0, qIdx); }

      this._username = "";
      this._password = "";
      this._hostname = "";
      this._port = "";
      this._pathname = "/";

      if (m[2] === "//") {
        const slashIdx = rest.indexOf("/");
        let auth = slashIdx >= 0 ? rest.slice(0, slashIdx) : rest;
        let pathPart = slashIdx >= 0 ? rest.slice(slashIdx) : "/";
        const atIdx = auth.lastIndexOf("@");
        if (atIdx >= 0) {
          const userInfo = auth.slice(0, atIdx);
          auth = auth.slice(atIdx + 1);
          const col = userInfo.indexOf(":");
          if (col >= 0) { this._username = userInfo.slice(0, col); this._password = userInfo.slice(col + 1); }
          else this._username = userInfo;
        }
        if (auth.startsWith("[")) {
          const endB = auth.indexOf("]");
          if (endB < 0) throw new TypeError("Invalid IPv6 host in URL");
          this._hostname = auth.slice(0, endB + 1).toLowerCase();
          if (auth[endB + 1] === ":") this._port = auth.slice(endB + 2);
        } else {
          const col = auth.lastIndexOf(":");
          if (col >= 0) {
            this._hostname = auth.slice(0, col).toLowerCase();
            this._port = auth.slice(col + 1);
          } else {
            this._hostname = auth.toLowerCase();
          }
        }
        if (this._port === defaultPortFor(this._protocol)) this._port = "";
        this._pathname = pathPart.startsWith("/") ? pathPart : "/" + pathPart;
        // Preserve leading double slashes if explicitly provided (as dev transport tests expect),
        // only resolve dot segments when `.` or `..` is present.
        if (this._pathname.includes("/.") || this._pathname.endsWith("/.")) {
          this._pathname = normalizeDotSegments(this._pathname);
        }
      } else {
        this._pathname = rest;
      }
      this._hash = hash;
      this._search = search;
      this._params = new URLSearchParams(search);
      this._params._onChange = () => {
        const q = this._params.toString();
        this._search = q ? "?" + q : "";
      };
    }
    get protocol() { return this._protocol; }
    set protocol(v) { this._protocol = String(v).replace(/:$/, "").toLowerCase() + ":"; }
    get username() { return this._username; }
    set username(v) { this._username = String(v); }
    get password() { return this._password; }
    set password(v) { this._password = String(v); }
    get hostname() { return this._hostname; }
    set hostname(v) { this._hostname = String(v).toLowerCase(); }
    get port() { return this._port; }
    set port(v) { const p = String(v); this._port = p === defaultPortFor(this._protocol) ? "" : p; }
    get host() { return this._port ? this._hostname + ":" + this._port : this._hostname; }
    set host(v) {
      const s = String(v);
      const col = s.lastIndexOf(":");
      if (col >= 0 && !s.endsWith("]")) { this.hostname = s.slice(0, col); this.port = s.slice(col + 1); }
      else { this.hostname = s; this._port = ""; }
    }
    get origin() {
      if (this._protocol === "http:" || this._protocol === "https:" || this._protocol === "ws:" || this._protocol === "wss:") {
        return this._protocol + "//" + this.host;
      }
      return "null";
    }
    get pathname() { return this._pathname; }
    set pathname(v) { const s = String(v); this._pathname = s.startsWith("/") ? s : "/" + s; }
    get search() { return this._search; }
    set search(v) {
      const s = String(v);
      this._search = s ? (s.startsWith("?") ? s : "?" + s) : "";
      this._params = new URLSearchParams(this._search);
      this._params._onChange = () => {
        const q = this._params.toString();
        this._search = q ? "?" + q : "";
      };
    }
    get searchParams() { return this._params; }
    get hash() { return this._hash; }
    set hash(v) { const s = String(v); this._hash = s ? (s.startsWith("#") ? s : "#" + s) : ""; }
    get href() {
      let auth = "";
      if (this._username || this._password) {
        auth = this._username + (this._password ? ":" + this._password : "") + "@";
      }
      const authority = this._hostname ? "//" + auth + this.host : "";
      return this._protocol + authority + this._pathname + this._search + this._hash;
    }
    set href(v) {
      const parsed = new URL(v);
      this._protocol = parsed._protocol;
      this._username = parsed._username;
      this._password = parsed._password;
      this._hostname = parsed._hostname;
      this._port = parsed._port;
      this._pathname = parsed._pathname;
      this._search = parsed._search;
      this._hash = parsed._hash;
      this._params = parsed._params;
    }
    toString() { return this.href; }
    toJSON() { return this.href; }
    static canParse(url, base) {
      try { new URL(url, base); return true; } catch { return false; }
    }
    static parse(url, base) {
      try { return new URL(url, base); } catch { return null; }
    }
  }
  G.URL = URL;
  G.URLSearchParams = URLSearchParams;

  // --- Headers ---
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
      const k = String(name).toLowerCase();
      const v = String(value).trim();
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
      const k = String(name).toLowerCase();
      this._map.delete(k);
      if (k === "set-cookie") this._setCookies = [];
    }
    get(name) {
      const v = this._map.get(String(name).toLowerCase());
      return v === undefined ? null : v;
    }
    getSetCookie() { return this._setCookies.slice(); }
    has(name) { return this._map.has(String(name).toLowerCase()); }
    set(name, value) {
      const k = String(name).toLowerCase();
      const v = String(value).trim();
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
  class ReadableStreamDefaultController {
    constructor(stream) { this._stream = stream; }
    get desiredSize() { return this._stream._closed ? 0 : Math.max(0, 1 - this._stream._queue.length); }
    enqueue(chunk) {
      if (this._stream._closed || this._stream._errored) throw new TypeError("Stream is closed or errored");
      this._stream._enqueue(chunk);
    }
    close() { this._stream._close(); }
    error(e) { this._stream._error(e); }
  }

  class ReadableStreamDefaultReader {
    constructor(stream) {
      if (stream.locked) throw new TypeError("ReadableStream is locked");
      this._stream = stream;
      stream._reader = this;
      this.closed = new Promise((res, rej) => { this._resolveClosed = res; this._rejectClosed = rej; });
      if (stream._closed) this._resolveClosed(undefined);
      else if (stream._errored) this._rejectClosed(stream._errorVal);
    }
    read() {
      const s = this._stream;
      if (s._queue.length > 0) {
        const val = s._queue.shift();
        return Promise.resolve({ value: val, done: false });
      }
      if (s._errored) return Promise.reject(s._errorVal);
      if (s._closed) return Promise.resolve({ value: undefined, done: true });
      return new Promise((resolve, reject) => {
        s._waiters.push({ resolve, reject });
        s._maybePull();
      });
    }
    cancel(reason) {
      return this._stream._cancel(reason);
    }
    releaseLock() {
      if (this._stream && this._stream._reader === this) this._stream._reader = null;
    }
  }

  class ReadableStream {
    constructor(underlyingSource = {}) {
      this._source = underlyingSource || {};
      this._queue = [];
      this._waiters = [];
      this._closed = false;
      this._errored = false;
      this._errorVal = undefined;
      this._reader = null;
      this._pulling = false;
      this._controller = new ReadableStreamDefaultController(this);
      if (typeof this._source.start === "function") {
        try {
          const r = this._source.start(this._controller);
          if (r && typeof r.then === "function") r.catch((e) => this._error(e));
        } catch (e) { this._error(e); }
      }
    }
    get locked() { return this._reader !== null; }
    _enqueue(chunk) {
      if (this._waiters.length > 0) {
        const w = this._waiters.shift();
        w.resolve({ value: chunk, done: false });
      } else {
        this._queue.push(chunk);
      }
    }
    _close() {
      if (this._closed || this._errored) return;
      this._closed = true;
      while (this._waiters.length > 0) {
        this._waiters.shift().resolve({ value: undefined, done: true });
      }
      if (this._reader) this._reader._resolveClosed(undefined);
    }
    _error(e) {
      if (this._closed || this._errored) return;
      this._errored = true;
      this._errorVal = e;
      while (this._waiters.length > 0) {
        this._waiters.shift().reject(e);
      }
      if (this._reader) this._reader._rejectClosed(e);
    }
    _maybePull() {
      if (this._pulling || this._closed || this._errored) return;
      if (typeof this._source.pull !== "function") return;
      this._pulling = true;
      Promise.resolve()
        .then(() => this._source.pull(this._controller))
        .then(() => { this._pulling = false; if (this._waiters.length > 0 && this._queue.length === 0 && !this._closed && !this._errored) this._maybePull(); })
        .catch((e) => { this._pulling = false; this._error(e); });
    }
    _cancel(reason) {
      this._queue.length = 0;
      this._close();
      if (typeof this._source.cancel === "function") {
        return Promise.resolve().then(() => this._source.cancel(reason));
      }
      return Promise.resolve(undefined);
    }
    getReader() { return new ReadableStreamDefaultReader(this); }
    cancel(reason) { return this._cancel(reason); }
    tee() {
      const reader = this.getReader();
      let c1, c2;
      let reading = false;
      const pull = async () => {
        if (reading) return;
        reading = true;
        try {
          const { value, done } = await reader.read();
          if (done) { c1.close(); c2.close(); }
          else { c1.enqueue(value); c2.enqueue(value); }
        } catch (e) { c1.error(e); c2.error(e); }
        finally { reading = false; }
      };
      const s1 = new ReadableStream({ start(c) { c1 = c; }, pull });
      const s2 = new ReadableStream({ start(c) { c2 = c; }, pull });
      return [s1, s2];
    }
    async pipeTo(dest) {
      const reader = this.getReader();
      const writer = dest.getWriter();
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          await writer.write(value);
        }
        await writer.close();
      } catch (e) {
        await writer.abort(e);
        throw e;
      } finally {
        reader.releaseLock();
        writer.releaseLock();
      }
    }
    pipeThrough(transform) {
      this.pipeTo(transform.writable).catch(() => {});
      return transform.readable;
    }
    async *[Symbol.asyncIterator]() {
      const reader = this.getReader();
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) return;
          yield value;
        }
      } finally {
        reader.releaseLock();
      }
    }
  }

  class WritableStream {
    constructor(sink = {}) {
      this._sink = sink || {};
      this._locked = false;
      this._closed = false;
    }
    get locked() { return this._locked; }
    getWriter() {
      if (this._locked) throw new TypeError("WritableStream is locked");
      this._locked = true;
      const self = this;
      return {
        ready: Promise.resolve(undefined),
        closed: Promise.resolve(undefined),
        async write(chunk) {
          if (typeof self._sink.write === "function") await self._sink.write(chunk);
        },
        async close() {
          self._closed = true;
          if (typeof self._sink.close === "function") await self._sink.close();
        },
        async abort(reason) {
          self._closed = true;
          if (typeof self._sink.abort === "function") await self._sink.abort(reason);
        },
        releaseLock() { self._locked = false; },
      };
    }
  }

  class TransformStream {
    constructor(transformer = {}) {
      let ctrl;
      this.readable = new ReadableStream({ start(c) { ctrl = c; } });
      this.writable = new WritableStream({
        async write(chunk) {
          if (typeof transformer.transform === "function") await transformer.transform(chunk, ctrl);
          else ctrl.enqueue(chunk);
        },
        async close() {
          if (typeof transformer.flush === "function") await transformer.flush(ctrl);
          ctrl.close();
        },
        abort(e) { ctrl.error(e); },
      });
    }
  }
  G.ReadableStream = ReadableStream;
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
        if (v instanceof Blob) {
          const fname = v instanceof File ? v.name : "blob";
          chunks.push(utf8Encode(`--${boundary}\r\nContent-Disposition: form-data; name="${k}"; filename="${fname}"\r\nContent-Type: ${v.type || "application/octet-stream"}\r\n\r\n`));
          chunks.push(v._bytes);
          chunks.push(utf8Encode("\r\n"));
        } else {
          chunks.push(utf8Encode(`--${boundary}\r\nContent-Disposition: form-data; name="${k}"\r\n\r\n${v}\r\n`));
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

  class BodyMixin {
    constructor(bytes, stream) {
      this._bodyBytes = bytes;
      this._bodyStream = stream;
      this.bodyUsed = false;
    }
    get body() {
      if (this._bodyStream) return this._bodyStream;
      if (this._bodyBytes === null) return null;
      const data = this._bodyBytes;
      this._bodyStream = new ReadableStream({
        start(c) {
          if (data.byteLength > 0) c.enqueue(data);
          c.close();
        },
      });
      return this._bodyStream;
    }
    async _consumeBytes() {
      if (this.bodyUsed) throw new TypeError("Body has already been consumed");
      this.bodyUsed = true;
      if (this._bodyStream) return readStreamToBytes(this._bodyStream);
      return this._bodyBytes ? this._bodyBytes : new Uint8Array(0);
    }
    async arrayBuffer() { return (await this._consumeBytes()).slice().buffer; }
    async bytes() { return (await this._consumeBytes()).slice(); }
    async text() { return utf8Decode(await this._consumeBytes()); }
    async json() { return JSON.parse(await this.text()); }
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
        url = input.url;
        method = input.method;
        headers = new Headers(input.headers);
        bodyBytes = input._bodyBytes ? input._bodyBytes.slice() : null;
        bodyStream = input._bodyStream;
        signal = input.signal;
        redirect = input.redirect;
      } else {
        url = String(input);
        headers = new Headers();
      }
      if (init && init.method !== undefined) method = String(init.method).toUpperCase();
      if (init && init.headers !== undefined) headers = new Headers(init.headers);
      if (init && init.signal !== undefined) signal = init.signal;
      if (init && init.redirect !== undefined) redirect = String(init.redirect);
      if (init && init.body !== undefined) {
        if (method === "GET" || method === "HEAD") throw new TypeError("Request with GET/HEAD method cannot have body.");
        const b = initBody(init.body, headers);
        bodyBytes = b.bytes;
        bodyStream = b.stream;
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
        const r = new Request(this.url, { method: this.method, headers: this.headers, redirect: this.redirect });
        r._bodyStream = s2;
        return r;
      }
      return new Request(this.url, {
        method: this.method,
        headers: this.headers,
        body: this._bodyBytes && this.method !== "GET" && this.method !== "HEAD" ? this._bodyBytes.slice() : undefined,
        redirect: this.redirect,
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
      if (this._bodyStream) {
        const [s1, s2] = this._bodyStream.tee();
        this._bodyStream = s1;
        const r = new Response(null, { status: this.status, statusText: this.statusText, headers: this.headers, url: this.url });
        r._bodyStream = s2;
        return r;
      }
      return new Response(this._bodyBytes ? this._bodyBytes.slice() : null, {
        status: this.status,
        statusText: this.statusText,
        headers: this.headers,
        url: this.url,
      });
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
      if (t === "bigint") return { $t: "bi", v: v.toString() };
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
        for (const [ok, ov] of o.e) made[i][ok] = rev(ov);
      }
    }
    return rev(parsed.r);
  }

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

  class CryptoKey {
    constructor(type, extractable, algorithm, usages, raw) {
      this.type = type;
      this.extractable = !!extractable;
      this.algorithm = algorithm;
      this.usages = usages.slice();
      this._raw = raw;
    }
  }
  G.CryptoKey = CryptoKey;

  const subtle = {
    async digest(algorithm, data) {
      const id = hashAlgId(algorithm);
      const resB64 = bridge(13, id, bytesToBase64(toUint8Array(data)), "", "");
      if (!resB64) throw new DOMException("digest failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async importKey(format, keyData, algorithm, extractable, keyUsages) {
      if (format !== "raw") throw new DOMException("Only raw key format is supported", "NotSupportedError");
      const alg = typeof algorithm === "string" ? { name: algorithm } : { ...algorithm };
      return new CryptoKey("secret", extractable, alg, keyUsages, toUint8Array(keyData).slice());
    },
    async exportKey(format, key) {
      if (format !== "raw" || !key.extractable) throw new DOMException("Key cannot be exported", "InvalidAccessError");
      return key._raw.slice().buffer;
    },
    async generateKey(algorithm, extractable, keyUsages) {
      const alg = typeof algorithm === "string" ? { name: algorithm } : { ...algorithm };
      const lenBits = alg.length || 256;
      const bytes = base64ToBytes(bridge(14, lenBits >> 3, "", "", ""));
      return new CryptoKey("secret", extractable, alg, keyUsages, bytes);
    },
    async sign(algorithm, key, data) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      if (name !== "HMAC") throw new DOMException("Unsupported sign algorithm: " + name, "NotSupportedError");
      const hid = hashAlgId(key.algorithm.hash || "SHA-256");
      const payload = concatBytes([u32le(hid), packSlice(key._raw), toUint8Array(data)]);
      const resB64 = bridge(13, 5, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("HMAC sign failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async verify(algorithm, key, signature, data) {
      const expected = new Uint8Array(await subtle.sign(algorithm, key, data));
      const actual = toUint8Array(signature);
      if (expected.length !== actual.length) return false;
      let diff = 0;
      for (let i = 0; i < expected.length; i++) diff |= expected[i] ^ actual[i];
      return diff === 0;
    },
    async encrypt(algorithm, key, data) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      if (name !== "AES-GCM") throw new DOMException("Unsupported encrypt algorithm: " + name, "NotSupportedError");
      const iv = toUint8Array(algorithm.iv);
      const aad = algorithm.additionalData ? toUint8Array(algorithm.additionalData) : new Uint8Array(0);
      const payload = concatBytes([packSlice(key._raw), packSlice(iv), packSlice(aad), toUint8Array(data)]);
      const resB64 = bridge(13, 6, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("AES-GCM encrypt failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async decrypt(algorithm, key, data) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      if (name !== "AES-GCM") throw new DOMException("Unsupported decrypt algorithm: " + name, "NotSupportedError");
      const iv = toUint8Array(algorithm.iv);
      const aad = algorithm.additionalData ? toUint8Array(algorithm.additionalData) : new Uint8Array(0);
      const payload = concatBytes([packSlice(key._raw), packSlice(iv), packSlice(aad), toUint8Array(data)]);
      const resB64 = bridge(13, 7, bytesToBase64(payload), "", "");
      if (!resB64) throw new DOMException("AES-GCM decrypt failed", "OperationError");
      return base64ToBytes(resB64).buffer;
    },
    async deriveBits(algorithm, baseKey, length) {
      const name = (typeof algorithm === "string" ? algorithm : algorithm.name).toUpperCase();
      const outLen = length >> 3;
      if (name === "PBKDF2") {
        const hid = hashAlgId(algorithm.hash || "SHA-256");
        const payload = concatBytes([u32le(hid), u32le(algorithm.iterations >>> 0), u32le(outLen), packSlice(baseKey._raw), toUint8Array(algorithm.salt)]);
        const resB64 = bridge(13, 8, bytesToBase64(payload), "", "");
        if (!resB64) throw new DOMException("PBKDF2 failed", "OperationError");
        return base64ToBytes(resB64).buffer;
      }
      if (name === "HKDF") {
        const hid = hashAlgId(algorithm.hash || "SHA-256");
        const payload = concatBytes([u32le(hid), u32le(outLen), packSlice(baseKey._raw), packSlice(toUint8Array(algorithm.salt)), toUint8Array(algorithm.info)]);
        const resB64 = bridge(13, 9, bytesToBase64(payload), "", "");
        if (!resB64) throw new DOMException("HKDF failed", "OperationError");
        return base64ToBytes(resB64).buffer;
      }
      throw new DOMException("Unsupported deriveBits algorithm: " + name, "NotSupportedError");
    },
    async deriveKey(algorithm, baseKey, derivedKeyType, extractable, keyUsages) {
      const bits = await subtle.deriveBits(algorithm, baseKey, derivedKeyType.length || 256);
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
    log(...args) { bridge(15, "info", formatConsoleArgs(args), "", ""); },
    info(...args) { bridge(15, "info", formatConsoleArgs(args), "", ""); },
    debug(...args) { bridge(15, "debug", formatConsoleArgs(args), "", ""); },
    warn(...args) { bridge(15, "warn", formatConsoleArgs(args), "", ""); },
    error(...args) { bridge(15, "error", formatConsoleArgs(args), "", ""); },
  };

  // --- Cache API ---
  let currentWorkerName = "";
  let currentEgressAllow = null;
  let currentDevUnscopedFetch = false;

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
      const bodyBytes = method === "HEAD" ? null : base64ToBytes(rec.body_b64 || "");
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

  // --- Outbound fetch ---
  G.fetch = async function fetch(input, init) {
    const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
    const parsed = new URL(req.url);
    if (!currentDevUnscopedFetch && Array.isArray(currentEgressAllow)) {
      const host = parsed.hostname.toLowerCase();
      const hostPort = parsed.host.toLowerCase();
      const allowed = currentEgressAllow.some((h) => {
        const rule = String(h).toLowerCase();
        return rule === "*" || rule === host || rule === hostPort;
      });
      if (!allowed) {
        throw new TypeError(`Outbound fetch to host "${parsed.host}" is not allowed by egress_allow_hosts`);
      }
    }
    const bodyBytes = req.method === "GET" || req.method === "HEAD" ? new Uint8Array(0) : await req._consumeBytes();
    const payload = JSON.stringify({
      method: req.method,
      url: req.url,
      headers: req.headers._toPairs(),
      body_b64: bytesToBase64(bodyBytes),
      follow_redirects: req.redirect !== "manual",
    });
    const raw = bridge(11, payload, "", "", "");
    if (!raw) throw new TypeError("fetch failed");
    const res = JSON.parse(raw);
    if (res.error) throw new TypeError(res.error);
    const respBytes = res.body_b64 ? base64ToBytes(res.body_b64) : null;
    const isNull = NULL_BODY_STATUSES.has(res.status) || req.method === "HEAD";
    return new Response(isNull ? null : respBytes, {
      status: res.status,
      headers: res.headers || [],
      url: res.url || req.url,
    });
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
    for (const k of Object.keys(G)) if (k.startsWith("__dd_wasm_")) delete G[k];

    class CompileError extends Error { constructor(m) { super(m); this.name = "CompileError"; } }
    class LinkError extends Error { constructor(m) { super(m); this.name = "LinkError"; } }
    class RuntimeError extends Error { constructor(m) { super(m); this.name = "RuntimeError"; } }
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
  function makeKvBinding(worker, binding) {
    return {
      async get(key, opts) {
        const type = typeof opts === "string" ? opts : (opts && opts.type) || "auto";
        const raw = bridge(1, worker, binding, String(key), "");
        if (!raw) return null;
        const rec = JSON.parse(raw);
        const bytes = base64ToBytes(rec.val_b64 || "");
        if (type === "arrayBuffer") return bytes.slice().buffer;
        if (type === "stream") {
          return new ReadableStream({ start(c) { if (bytes.length > 0) c.enqueue(bytes); c.close(); } });
        }
        const text = utf8Decode(bytes);
        if (type === "text") return text;
        if (type === "json" || rec.enc === "json") {
          try { return JSON.parse(text); } catch { return text; }
        }
        return text;
      },
      async put(key, value) {
        let enc = "text";
        let bytes;
        if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
          enc = "bytes";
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
          cursor: opts && opts.cursor ? String(opts.cursor) : "",
        });
        const raw = bridge(4, worker, binding, payload, "");
        return raw ? JSON.parse(raw) : { keys: [], list_complete: true };
      },
    };
  }

  let activeMemoryTxDepth = 0;

  function makeMemoryBinding(worker, binding) {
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
          const snapRaw = bridge(5, worker, binding, entityKey, "");
          const items = snapRaw ? JSON.parse(snapRaw) : [];
          const map = new Map();
          for (const it of items) map.set(it.k, it.v);
          let alive = true;
          const view = {
            get(k) {
              if (!alive) throw new Error("memory snapshot handle has expired");
              const raw = map.get(String(k));
              return raw === undefined ? null : decodeStructured(raw);
            },
            list(opts = {}) {
              if (!alive) throw new Error("memory snapshot handle has expired");
              const prefix = opts && opts.prefix ? String(opts.prefix) : "";
              const limit = opts && opts.limit ? Number(opts.limit) : Infinity;
              const reverse = !!(opts && opts.reverse);
              let keys = [...map.keys()].filter((k) => !prefix || k.startsWith(prefix)).sort();
              if (reverse) keys.reverse();
              if (keys.length > limit) keys = keys.slice(0, limit);
              const out = new Map();
              for (const k of keys) out.set(k, decodeStructured(map.get(k)));
              return out;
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
          const snapRaw = bridge(5, worker, binding, entityKey, "");
          const items = snapRaw ? JSON.parse(snapRaw) : [];
          const map = new Map();
          for (const it of items) map.set(it.k, it.v);
          const staged = new Map(); // key -> {op:"put", v} | {op:"del"}
          const socketActions = [];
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
              const prefix = opts && opts.prefix ? String(opts.prefix) : "";
              const limit = opts && opts.limit ? Number(opts.limit) : Infinity;
              const reverse = !!(opts && opts.reverse);
              const merged = new Map(map);
              for (const [k, s] of staged.entries()) {
                if (s.op === "del") merged.delete(k);
                else merged.set(k, s.v);
              }
              let keys = [...merged.keys()].filter((k) => !prefix || k.startsWith(prefix)).sort();
              if (reverse) keys.reverse();
              if (keys.length > limit) keys = keys.slice(0, limit);
              const out = new Map();
              for (const k of keys) out.set(k, decodeStructured(merged.get(k)));
              return out;
            },
            accept(request) {
              if (!alive) throw new Error("memory transaction handle has expired");
              const handle = bridge(16, "accept", worker, binding, entityKey);
              const resp = new Response(null, { status: 101, _wsHandle: handle });
              return { handle, response: resp };
            },
            sockets: {
              send(handle, data) {
                if (!alive) throw new Error("memory transaction handle has expired");
                const isBin = data instanceof ArrayBuffer || ArrayBuffer.isView(data);
                socketActions.push({
                  action: "send",
                  handle: String(handle),
                  binary: isBin,
                  data: isBin ? bytesToBase64(toUint8Array(data)) : String(data),
                });
              },
              close(handle, code = 1000, reason = "") {
                if (!alive) throw new Error("memory transaction handle has expired");
                socketActions.push({
                  action: "close",
                  handle: String(handle),
                  code: Number(code),
                  reason: String(reason),
                });
              },
              list() {
                if (!alive) throw new Error("memory transaction handle has expired");
                const raw = bridge(16, "list", worker, binding, entityKey);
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
            ops,
            idem_key: idemKey,
            idem_result: resultBlob,
            outbox,
          });
          const commitRaw = bridge(7, worker, binding, entityKey, commitPayload);
          const commitRes = commitRaw ? JSON.parse(commitRaw) : { status: 0 };
          if (commitRes.status === 2) {
            return decodeStructured(commitRes.replay);
          }
          if (commitRes.status !== 1) {
            throw new Error("memory.atomic commit failed");
          }
          for (const act of socketActions) {
            if (act.action === "send") {
              bridge(16, act.binary ? "send_bin" : "send_text", act.handle, act.data, "");
            } else if (act.action === "close") {
              bridge(16, "close", act.handle, String(act.code), act.reason);
            }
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

  let serviceCallDepth = 0;

  const loadedWasmWorkers = new Map();

  async function invokePureWasmService(targetWorker, req) {
    const raw = bridge(12, targetWorker, "", "", "");
    if (!raw) throw new TypeError("service binding fetch failed");
    const res = JSON.parse(raw);
    if (res.error) throw new Error(res.error);
    const cacheKey = targetWorker + "@" + (res.dep_id || "");
    let inst = loadedWasmWorkers.get(cacheKey);
    if (!inst) {
      const wasmBytes = base64ToBytes(res.wasm_b64 || "");
      const imports = {
        dd: {
          now_ms: () => BigInt(Date.now()),
          log: () => {},
        },
        env: {
          now_ms: () => BigInt(Date.now()),
          log: () => {},
        },
      };
      const built = await WebAssembly.instantiate(wasmBytes, imports);
      inst = built.instance;
      loadedWasmWorkers.set(cacheKey, inst);
    }
    const exp = inst.exports;
    if (!exp.memory || (typeof exp.dd_fetch !== "function" && typeof exp.dd_handle !== "function")) {
      throw new Error("pure-Wasm worker missing memory or dd_fetch/dd_handle export");
    }
    const bodyBytes = req.method === "GET" || req.method === "HEAD" ? new Uint8Array(0) : await req._consumeBytes();
    let payload;
    const isFetch = typeof exp.dd_fetch === "function";
    if (isFetch) {
      const mBytes = utf8Encode(req.method);
      const uBytes = utf8Encode(req.url);
      payload = new Uint8Array(16 + mBytes.length + uBytes.length + bodyBytes.length);
      const dv = new DataView(payload.buffer);
      dv.setUint32(0, mBytes.length, true);
      dv.setUint32(4, uBytes.length, true);
      dv.setUint32(8, 0, true);
      dv.setUint32(12, bodyBytes.length, true);
      payload.set(mBytes, 16);
      payload.set(uBytes, 16 + mBytes.length);
      payload.set(bodyBytes, 16 + mBytes.length + uBytes.length);
    } else {
      payload = bodyBytes;
    }
    let inPtr = 0;
    if (typeof exp.dd_alloc === "function" && payload.length > 0) {
      inPtr = exp.dd_alloc(payload.length) >>> 0;
    }
    new Uint8Array(exp.memory.buffer, inPtr, payload.length).set(payload);
    const packed = isFetch ? exp.dd_fetch(inPtr, payload.length) : exp.dd_handle(inPtr, payload.length);
    const packedBig = typeof packed === "bigint" ? packed : BigInt(packed);
    const outPtr = Number(packedBig & 0xffffffffn);
    const outLen = Number((packedBig >> 32n) & 0xffffffffn);
    const rawOut = new Uint8Array(exp.memory.buffer, outPtr, outLen).slice();
    if (isFetch && rawOut.length >= 12) {
      const dv = new DataView(rawOut.buffer, rawOut.byteOffset, rawOut.byteLength);
      const status = dv.getUint32(0, true);
      const hcnt = dv.getUint32(4, true);
      const blen = dv.getUint32(8, true);
      let pos = 12;
      const headers = [];
      for (let i = 0; i < hcnt && pos + 8 <= rawOut.length; i++) {
        const kl = dv.getUint32(pos, true);
        const vl = dv.getUint32(pos + 4, true);
        pos += 8;
        if (pos + kl + vl > rawOut.length) break;
        const k = utf8Decode(rawOut.subarray(pos, pos + kl));
        const v = utf8Decode(rawOut.subarray(pos + kl, pos + kl + vl));
        headers.push([k, v]);
        pos += kl + vl;
      }
      const respBody = pos + blen <= rawOut.length ? rawOut.subarray(pos, pos + blen) : rawOut.subarray(pos);
      const isNull = NULL_BODY_STATUSES.has(status) || req.method === "HEAD";
      return new Response(isNull ? null : respBody, { status, headers });
    }
    return new Response(req.method === "HEAD" ? null : rawOut, { status: 200 });
  }

  function makeServiceBinding(targetWorker) {
    return {
      async fetch(input, init) {
        if (serviceCallDepth >= 16) throw new Error("service binding recursion depth exceeded");
        const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
        const infoRaw = bridge(18, targetWorker, "", "", "");
        if (!infoRaw) throw new Error("service target worker not found: " + targetWorker);
        const info = JSON.parse(infoRaw);
        if (!info.is_wasm && info.key && loadedWorkers.has(info.key)) {
          const targetEntry = loadedWorkers.get(info.key);
          const prevWorker = currentWorkerName;
          const prevEgress = currentEgressAllow;
          currentWorkerName = targetWorker;
          currentEgressAllow = targetEntry.config && Array.isArray(targetEntry.config.egress_allow_hosts) && targetEntry.config.egress_allow_hosts.length > 0
            ? targetEntry.config.egress_allow_hosts : null;
          serviceCallDepth++;
          const waitList = [];
          const ctx = {
            waitUntil(p) { waitList.push(Promise.resolve(p).catch(() => {})); },
            passThroughOnException() {},
          };
          try {
            const resp = await targetEntry.handler.fetch(req, buildEnv(targetWorker, targetEntry.config), ctx);
            if (!(resp instanceof Response)) throw new TypeError("Service worker fetch() must return a Response");
            if (waitList.length > 0) await Promise.all(waitList);
            return resp;
          } finally {
            serviceCallDepth--;
            currentWorkerName = prevWorker;
            currentEgressAllow = prevEgress;
          }
        }
        return invokePureWasmService(targetWorker, req);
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

  function buildEnv(worker, config) {
    const env = {};
    const bindings = (config && config.bindings) || [];
    for (const b of bindings) {
      if (b.type === "kv") env[b.binding] = makeKvBinding(worker, b.binding);
      else if (b.type === "memory") env[b.binding] = makeMemoryBinding(worker, b.binding);
      else if (b.type === "service") env[b.binding] = makeServiceBinding(b.service);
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

  const loadedWorkers = new Map(); // key = worker + "@" + depId -> { handler, config }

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
        ran: false,
      };
      cache.set(path, m);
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
        for (const [spec] of reqs) {
          m.deps.push(loadMod(resolveModPath(path, spec)));
        }
      }
      return m;
    }

    const root = loadMod("worker.js");
    const order = [];
    const visited = new Set();
    function link(m) {
      if (visited.has(m)) return;
      visited.add(m);
      for (const d of m.deps) link(d);
      const meta = Object.create(null);
      meta.url = "file:///" + m.path;
      const [body, ...getters] = m.make(meta, async (s) => loadMod(resolveModPath(m.path, s)).ns, ...m.deps.map((d) => d.ns));
      m.body = body;
      let g = 0;
      const names = new Map();
      for (const [name, dep, imported] of m.exports) {
        if (name !== null) {
          names.set(name, dep < 0 ? getters[g++] : (imported === null ? () => m.deps[dep].ns : () => m.deps[dep].ns[imported]));
        } else if (dep >= 0) {
          const depNs = m.deps[dep].ns;
          for (const k of Object.keys(depNs)) {
            if (k !== "default" && !names.has(k)) names.set(k, () => depNs[k]);
          }
        }
      }
      for (const [name, getter] of names.entries()) {
        Object.defineProperty(m.ns, name, { get: getter, enumerable: true });
      }
      order.push(m);
    }
    link(root);
    for (const m of order) {
      if (!m.ran) {
        m.ran = true;
        await m.body();
      }
    }
    return root.ns;
  }

  // --- Host invocation hooks ---
  G.__dd_last_result = "";
  G.__dd_last_done = false;
  G.__dd_last_error = "";

  G.__dd_load_worker = function (key, source, configJson, serverModulesJson) {
    G.__dd_last_done = false;
    G.__dd_last_error = "";
    G.__dd_last_result = "";
    const config = configJson ? JSON.parse(configJson) : {};
    const serverModules = serverModulesJson ? JSON.parse(serverModulesJson) : [];
    Promise.resolve()
      .then(() => instantiateModuleGraph(source, serverModules))
      .then((ns) => {
        const handler = ns.default;
        if (!handler || (typeof handler.fetch !== "function" && typeof handler.wake !== "function")) {
          throw new TypeError("Worker module must export default object with fetch() handler");
        }
        loadedWorkers.set(key, { handler, config });
        G.__dd_last_result = "ok";
        G.__dd_last_done = true;
      })
      .catch((e) => {
        G.__dd_last_error = e && e.stack ? String(e.stack) : String(e);
        G.__dd_last_done = true;
      });
  };

  G.__dd_invoke_fetch = function (key, workerName, reqJson, devUnscoped) {
    G.__dd_last_done = false;
    G.__dd_last_error = "";
    G.__dd_last_result = "";
    const entry = loadedWorkers.get(key);
    if (!entry) {
      G.__dd_last_error = "Worker not loaded: " + key;
      G.__dd_last_done = true;
      return;
    }
    const prevWorker = currentWorkerName;
    const prevEgress = currentEgressAllow;
    const prevUnscoped = currentDevUnscopedFetch;
    currentWorkerName = workerName;
    currentEgressAllow = entry.config && Array.isArray(entry.config.egress_allow_hosts) && entry.config.egress_allow_hosts.length > 0
      ? entry.config.egress_allow_hosts : null;
    currentDevUnscopedFetch = !!devUnscoped;

    const reqData = JSON.parse(reqJson);
    const bodyBytes = reqData.body_b64 ? base64ToBytes(reqData.body_b64) : undefined;
    const method = (reqData.method || "GET").toUpperCase();
    const request = new Request(reqData.url, {
      method,
      headers: reqData.headers || [],
      body: method !== "GET" && method !== "HEAD" && bodyBytes && bodyBytes.length > 0 ? bodyBytes : undefined,
    });
    const env = buildEnv(workerName, entry.config);
    const waitList = [];
    const ctx = {
      waitUntil(p) { waitList.push(Promise.resolve(p).catch(() => {})); },
      passThroughOnException() {},
    };

    Promise.resolve()
      .then(() => entry.handler.fetch(request, env, ctx))
      .then(async (resp) => {
        if (!(resp instanceof Response)) throw new TypeError("Worker fetch() must return a Response");
        const isNull = NULL_BODY_STATUSES.has(resp.status) || method === "HEAD";
        const respBytes = isNull ? new Uint8Array(0) : await resp._consumeBytes();
        if (waitList.length > 0) await Promise.all(waitList);
        G.__dd_last_result = JSON.stringify({
          status: resp.status,
          headers: resp.headers._toPairs(),
          body_b64: bytesToBase64(respBytes),
          ws_handle: resp._wsHandle || "",
        });
        G.__dd_last_done = true;
      })
      .catch((e) => {
        G.__dd_last_error = e && e.stack ? String(e.stack) : String(e);
        G.__dd_last_done = true;
      })
      .finally(() => {
        currentWorkerName = prevWorker;
        currentEgressAllow = prevEgress;
        currentDevUnscopedFetch = prevUnscoped;
      });
  };

  // --- Full-duplex streaming fetch hooks (used by dd_dev_runtime) ---
  const activeStreams = new Map();

  G.__dd_start_stream_fetch = function (streamId, key, workerName, reqJson, hasReqBody, devUnscoped) {
    const entry = loadedWorkers.get(key);
    if (!entry) {
      bridge(24, streamId, "Worker not loaded: " + key, "", "");
      return;
    }
    const reqData = JSON.parse(reqJson);
    const method = (reqData.method || "GET").toUpperCase();
    const st = {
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
    });

    const prevWorker = currentWorkerName;
    const prevEgress = currentEgressAllow;
    const prevUnscoped = currentDevUnscopedFetch;
    currentWorkerName = workerName;
    currentEgressAllow = entry.config && Array.isArray(entry.config.egress_allow_hosts) && entry.config.egress_allow_hosts.length > 0
      ? entry.config.egress_allow_hosts : null;
    currentDevUnscopedFetch = !!devUnscoped;

    const env = buildEnv(workerName, entry.config);
    const waitList = [];
    const ctx = {
      waitUntil(p) { waitList.push(Promise.resolve(p).catch(() => {})); },
      passThroughOnException() {},
    };

    Promise.resolve()
      .then(() => {
        currentWorkerName = workerName;
        currentEgressAllow = entry.config && Array.isArray(entry.config.egress_allow_hosts) && entry.config.egress_allow_hosts.length > 0
          ? entry.config.egress_allow_hosts : null;
        currentDevUnscopedFetch = !!devUnscoped;
        return entry.handler.fetch(request, env, ctx);
      })
      .then(async (resp) => {
        if (st.cancelled) return;
        if (!(resp instanceof Response)) throw new TypeError("Worker fetch() must return a Response");
        const isNull = NULL_BODY_STATUSES.has(resp.status) || method === "HEAD";
        const isStreaming = !isNull && resp._bodyStream instanceof ReadableStream && !resp._wsHandle;
        if (!isStreaming) {
          const respBytes = isNull ? new Uint8Array(0) : await resp._consumeBytes();
          if (waitList.length > 0) await Promise.all(waitList);
          if (!st.cancelled) {
            bridge(21, streamId, JSON.stringify({
              streaming: false,
              status: resp.status,
              headers: resp.headers._toPairs(),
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
            const chunk = await reader.read();
            if (st.cancelled) break;
            if (chunk.done) {
              bridge(22, streamId, "", "1", "");
              st.doneSent = true;
              break;
            }
            if (chunk.value && chunk.value.byteLength > 0) {
              bridge(22, streamId, bytesToBase64(toUint8Array(chunk.value)), "0", "");
            }
          }
        } finally {
          st.reader = null;
          try { reader.releaseLock(); } catch {}
        }
        if (waitList.length > 0) await Promise.all(waitList);
      })
      .catch((e) => {
        if (!st.cancelled) {
          const msg = e && e.stack ? String(e.stack) : String(e);
          bridge(24, streamId, msg, "", "");
        }
      })
      .finally(() => {
        activeStreams.delete(streamId);
        bridge(23, streamId, workerName, "", "");
        currentWorkerName = prevWorker;
        currentEgressAllow = prevEgress;
        currentDevUnscopedFetch = prevUnscoped;
      });
  };

  G.__dd_stream_req_chunk = function (streamId, b64) {
    const st = activeStreams.get(streamId);
    if (!st || st.cancelled || !st.reqController) return;
    const bytes = base64ToBytes(b64);
    if (bytes.length > 0) {
      try { st.reqController.enqueue(bytes); } catch {}
    }
  };

  G.__dd_stream_req_eof = function (streamId) {
    const st = activeStreams.get(streamId);
    if (!st || !st.reqController) return;
    const ctrl = st.reqController;
    st.reqController = null;
    try { ctrl.close(); } catch {}
  };

  G.__dd_stream_cancel = function (streamId) {
    const st = activeStreams.get(streamId);
    if (!st) return;
    st.cancelled = true;
    const ctrl = st.reqController;
    st.reqController = null;
    if (ctrl) {
      try { ctrl.error(new DOMException("The operation was aborted.", "AbortError")); } catch {}
    }
    const reader = st.reader;
    st.reader = null;
    if (reader) {
      try { Promise.resolve(reader.cancel()).catch(() => {}); } catch {}
    }
  };

  G.__dd_invoke_wake = function (key, workerName, binding, entityKey, evJson) {
    G.__dd_last_done = false;
    G.__dd_last_error = "";
    G.__dd_last_result = "";
    const entry = loadedWorkers.get(key);
    if (!entry || typeof entry.handler.wake !== "function") {
      G.__dd_last_result = "ok";
      G.__dd_last_done = true;
      return;
    }
    const prevWorker = currentWorkerName;
    currentWorkerName = workerName;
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
      .then(() => {
        G.__dd_last_result = "ok";
        G.__dd_last_done = true;
      })
      .catch((e) => {
        G.__dd_last_error = e && e.stack ? String(e.stack) : String(e);
        G.__dd_last_done = true;
      })
      .finally(() => {
        currentWorkerName = prevWorker;
      });
  };
})();
