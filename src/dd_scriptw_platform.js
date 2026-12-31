// Compiled into the guest. The host resolves capabilities from the active
// deployment and never accepts a worker identity from the guest.
(function (G) {
  const { toUint8Array, concatBytes } = G.__dd_platform;
  delete G.__dd_platform;
  const host = G.__dd_host;
  delete G.__dd_host;
  // Memory commits can wait for others that start in the same turn. They have
  // to be on disk before anything else leaves the worker.
  let settle = () => {};
  G.__dd_onSettle = callback => { settle = callback; };
  const bridge = (...args) => { settle(); return host(...args); };
  const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);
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
  const values = G.__dd_codec(bytesToBase64, base64ToBytes, DOMException);
  G.__dd_values = { ...values, encodeBytes: bytesToBase64, decodeBytes: base64ToBytes };
  G.structuredClone = value => values.decodeStructured(values.encodeStructured(value));
  delete G.__dd_codec;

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
    randomUUID: G.crypto.randomUUID,
  };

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
    _ns() { return this._name; }
    async match(request) {
      const { req, method, url } = cacheKeyFor(request);
      if (method !== "GET" && method !== "HEAD") return undefined;
      const raw = bridge(9, this._ns(), url, "", "");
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
        headers: { pairs: response.headers.pairs, __req_vary: reqVary },
        body_b64: bytesToBase64(bytes),
        vary,
        expires_at_ms: expiresAtMs,
      });
      bridge(10, this._ns(), url, payload, "");
    }
    async delete(request) {
      const { url } = cacheKeyFor(request);
      return !!bridge(11, this._ns(), url, "", "");
    }
  }

  G.caches = {
    default: new Cache("default"),
    async open(name) { return new Cache(String(name)); },
  };

  G.__dd_upload = request => {
    request._body = new ReadableStream({
      pull(controller) {
        const chunk = bridge(16, "", "", "");
        if (chunk === null) {
          request.signal._trigger();
          controller.error(request.signal.reason);
        } else if (chunk === "") controller.close();
        else controller.enqueue(new TextEncoder().encode(chunk));
      },
    });
  };

  G.__dd_service = binding => ({
    async fetch(input, init) {
      const req = new Request(input, init);
      const raw = bridge(15, binding, JSON.stringify({
        url: req.url, method: req.method, headers: req.headers.pairs,
        body_b64: bytesToBase64(await req.bytes()),
      }), "");
      if (raw === null) throw new TypeError("Service binding unavailable");
      const res = JSON.parse(raw);
      return new Response(NULL_BODY_STATUSES.has(res.status) ? null : base64ToBytes(res.body_b64), res);
    },
  });

  function decodeKV(text, encoding, type = "auto") {
    const binary = encoding === "bytes" || encoding === "arrayBuffer";
    if (type === "auto" && encoding === "text") return text;
    const bytes = binary ? base64ToBytes(text) : new TextEncoder().encode(text);
    if (type === "arrayBuffer" || (type === "auto" && encoding === "arrayBuffer")) return bytes.buffer;
    if (type === "auto" && binary) return bytes;
    if (type === "stream") return new Response(bytes).body;
    if (binary) text = new TextDecoder().decode(bytes);
    return type === "json" || (type === "auto" && encoding === "json") ? JSON.parse(text) : text;
  }

  // Every storage call suspends the whole guest. Reads that a worker starts
  // together, as with Promise.all, therefore share one call once there are
  // enough of them. Fewer go one by one, through the lane's row cache.
  const KV_GATHER = 4;
  let reads = [];
  function kvFlush() {
    const all = reads;
    if (all.length === 0) return;
    reads = [];
    settle();
    const groups = new Map();
    for (const read of all) {
      const group = groups.get(read.name);
      if (group) group.push(read);
      else groups.set(read.name, [read]);
    }
    for (const [name, group] of groups) {
      let rows = null;
      if (group.length >= KV_GATHER && group.every(read => !read.key.includes("\n"))) {
        const raw = bridge(18, name, group.map(read => read.key).join("\n"), "");
        if (raw) rows = JSON.parse(raw);
      }
      for (let i = 0; i < group.length; i++) {
        const { kv, key, resolve, reject } = group[i];
        try { resolve(rows && rows[i] !== 1 ? rows[i] : kv.get(key)); } catch (error) { reject(error); }
      }
    }
  }
  const kvRead = (kv, name, key) => new Promise((resolve, reject) => {
    if (reads.push({ kv, name, key: `${key}`, resolve, reject }) === 1) Promise.resolve().then(kvFlush);
  });

  G.__dd_kv = (kv, name) => ({
    async get(key, options) {
      const raw = await kvRead(kv, name, key);
      if (raw === null) return null;
      if (raw[0] !== "\0" && !options) return raw;
      const type = typeof options === "string" ? options : options?.type;
      if (raw[0] !== "\0") return decodeKV(raw, "text", type);
      const enc = { b: "bytes", a: "arrayBuffer", j: "json", t: "text" };
      return decodeKV(raw.slice(2), enc[raw[1]], type);
    },
    put(key, value) {
      kvFlush();
      settle();
      if (typeof value === "string") return kv.put(key, value[0] === "\0" ? "\0t" + value : value);
      if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
        const tag = value instanceof ArrayBuffer ? "\0a" : "\0b";
        return kv.put(key, tag + bytesToBase64(toUint8Array(value)));
      }
      return kv.put(key, "\0j" + JSON.stringify(value));
    },
    delete(key) {
      kvFlush();
      settle();
      return kv.delete(key);
    },
    async list({ prefix = "", limit = 1000, cursor } = {}) {
      kvFlush();
      const rows = bridge(17, name, JSON.stringify({ prefix, limit, cursor }), "");
      if (!rows) throw new Error("KV list failed");
      return JSON.parse(rows).map(({ key, val_b64, enc }) => {
        const text = enc === "bytes" || enc === "arrayBuffer" ? val_b64 : new TextDecoder().decode(base64ToBytes(val_b64));
        return { key, value: decodeKV(text, enc) };
      });
    },
  });

  G.fetch = async function fetch(input, init) {
    const req = input instanceof Request ? (init ? new Request(input, init) : input) : new Request(input, init);
    let method = req.method;
    let url = new URL(req.url);
    const headers = new Headers(req.headers);
    if (req.signal) req.signal.throwIfAborted();
    let body = method === "GET" || method === "HEAD" ? "" : bytesToBase64(await req.bytes());
    for (let hop = 0; ; ++hop) {
      if (req.signal) req.signal.throwIfAborted();
      const raw = bridge(12, JSON.stringify({
        method, url: url.href, headers: headers.pairs, body_b64: body,
      }), req.signal._deadline ? String(Math.max(1, req.signal._deadline - Date.now())) : "", "");
      if (!raw) throw new TypeError("fetch unavailable");
      const res = JSON.parse(raw);
      if (res.timeout) {
        req.signal._trigger(new DOMException("The operation was aborted due to timeout", "TimeoutError"));
        throw req.signal.reason;
      }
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
      const response = new Response(empty ? null : base64ToBytes(res.body_b64 || ""), {
        status: res.status, headers: res.headers,
      });
      response.url = res.url || url.href;
      response.redirected = hop > 0;
      return response;
    }
  };
})(globalThis);
