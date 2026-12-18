// The Wasm HTTP ABI uses length-prefixed byte strings. Keep the bytes intact
// when passing through ArrayBuffer, including NULs and non-UTF-8 form data.
(function (G) {
  function bufferOf(value) {
    const text = String(value);
    const buffer = new ArrayBuffer(G.__dd_bytes(text));
    G.__dd_bytes(text, buffer);
    return buffer;
  }

  function withBytes(value, visit) {
    if (value instanceof ArrayBuffer) return visit(value, 0, value.byteLength);
    if (ArrayBuffer.isView(value)) return visit(value.buffer, value.byteOffset, value.byteLength);
    throw new TypeError("Expected a byte buffer");
  }

  class TextEncoder {
    constructor() {}
    get encoding() { return "utf-8"; }
    encode(value = "") { return new Uint8Array(bufferOf(value)); }
    encodeInto(value, destination) {
      const bytes = this.encode(value);
      let end = Math.min(bytes.length, destination.length);
      while (end && end < bytes.length && (bytes[end] & 192) === 128) end--;
      let read = 0;
      for (let i = 0; i < end; i++) {
        const b = bytes[i];
        destination[i] = b;
        if ((b & 192) !== 128) read += b >= 240 ? 2 : 1;
      }
      return { read, written: end };
    }
  }
  G.TextEncoder = TextEncoder;

  G.__dd_platform = G.__dd_installPlatform(G, { utf8Decode: G.__dd_utf8 }, value => new TextEncoder().encode(value));
  delete G.__dd_installPlatform;

  Headers.prototype.entries = function () {
    return this.pairs.map(pair => pair.slice())[Symbol.iterator]();
  };
  Headers.prototype[Symbol.iterator] = Headers.prototype.entries;
  Headers.prototype.keys = function () { return this.pairs.map(pair => pair[0])[Symbol.iterator](); };
  Headers.prototype.values = function () { return this.pairs.map(pair => pair[1])[Symbol.iterator](); };
  Headers.prototype.getSetCookie = function () {
    return this.pairs.filter(pair => pair[0] === "set-cookie").map(pair => pair[1]);
  };
  Headers.prototype.forEach = function (callback, receiver) {
    for (const [key, value] of this.pairs) callback.call(receiver, value, key, this);
  };

  function cloneBody(message) {
    if (message.bodyUsed) throw new TypeError("Body has already been consumed");
    if (!(message._body instanceof ReadableStream)) return message._body;
    const [original, copy] = message.body.tee();
    message._body = original;
    return copy;
  }
  // Incoming requests and constructed requests use the same Wasm prototype.
  const NativeRequest = G.Request;
  function Request(input, init = {}) {
    if (!new.target) throw new TypeError("Request requires new");
    const from = input instanceof NativeRequest ? input : undefined;
    if (from && from.bodyUsed && init?.body == null) throw new TypeError("Body has already been consumed");
    const method = String(init?.method ?? from?.method ?? "GET").toUpperCase();
    const body = init?.body ?? from?.body;
    if ((method === "GET" || method === "HEAD") && body != null) throw new TypeError("Request cannot have a body");
    const result = new NativeRequest(from ? from.url : input, {
      method: init?.method ?? from?.method,
      headers: init?.headers ?? from?.headers,
      body: init?.body ?? from?.body,
    });
    result.method = method;
    if (body == null) result._body = null;
    result.redirect = init?.redirect ?? from?.redirect ?? "follow";
    result._signal = init?.signal ?? from?.signal;
    return result;
  }
  Request.prototype = NativeRequest.prototype;
  Object.defineProperty(Request.prototype, "constructor", { value: Request, configurable: true, writable: true });
  Object.defineProperty(Request.prototype, "signal", {
    configurable: true,
    get() { return this._signal ??= new AbortSignal(); },
  });
  Request.prototype.clone = function () { return new Request(this, { body: cloneBody(this) }); };
  G.Request = Request;
  Response.prototype.clone = function () {
    const copy = new Response(cloneBody(this), this);
    copy.url = this.url;
    copy.redirected = this.redirected;
    return copy;
  };

  const { toUint8Array, concatBytes } = G.__dd_platform;
  const utf8Encode = text => new TextEncoder().encode(text);
  const utf8Decode = bytes => new TextDecoder().decode(bytes);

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
  function escapeFormName(value) {
    return value.replace(/"/g, "%22").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
  }


  G.__dd_body = function (body, headers) {
    if (body instanceof ReadableStream) return body;
    if (body instanceof ArrayBuffer || ArrayBuffer.isView(body)) return withBytes(body, G.__dd_raw);
    if (body instanceof URLSearchParams) {
      if (!headers.has("content-type")) headers.set("content-type", "application/x-www-form-urlencoded;charset=UTF-8");
    }
    if (body instanceof Blob) {
      if (body.type && !headers.has("content-type")) headers.set("content-type", body.type);
      return withBytes(body._bytes, G.__dd_raw);
    }
    if (body instanceof FormData) {
      const boundary = "dd-" + crypto.randomUUID();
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
      return withBytes(concatBytes(chunks), G.__dd_raw);
    }
    return String(body);
  };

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
    const wire = new TextDecoder("latin1").decode(bytes);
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

  async function consume(message) {
    if (message.bodyUsed) throw new TypeError("Body has already been consumed");
    const body = message._body;
    if (body == null) return "";
    if (!(body instanceof ReadableStream)) message._bytesUsed = true;
    if (typeof body === "string") return body;
    if (!(body instanceof ReadableStream)) return withBytes(body, G.__dd_raw);
    const reader = body.getReader();
    const chunks = [];
    while (true) {
      const part = await reader.read();
      if (part.done) return chunks.join("");
      chunks.push(withBytes(part.value, G.__dd_raw));
    }
  }

  function install(proto) {
    // Keep buffered responses on the Wasm byte path unless user code
    // actually asks for a stream.
    Object.defineProperty(proto, "body", {
      configurable: true,
      get() {
        const value = this._body;
        if (value == null || value instanceof ReadableStream) return value;
        const stream = new ReadableStream({
          start(controller) {
            controller.enqueue(new Uint8Array(bufferOf(value)));
            controller.close();
          },
        });
        if (this._bytesUsed) stream._disturbed = true;
        this._body = stream;
        return stream;
      },
    });
    Object.defineProperty(proto, "bodyUsed", {
      configurable: true,
      get() {
        return !!this._bytesUsed || (this._body instanceof ReadableStream && this._body._disturbed);
      },
    });
    proto.text = async function () { return utf8Decode(await this.bytes()); };
    proto.json = async function () { return JSON.parse(await consume(this)); };
    proto.arrayBuffer = async function () { return bufferOf(await consume(this)); };
    proto.bytes = async function () { return new Uint8Array(await this.arrayBuffer()); };
    proto.formData = async function () {
      return parseFormData(this.headers.get("content-type") || "", await this.bytes());
    };
  }
  install(Request.prototype);
  install(Response.prototype);

  G.__dd_emptyHead = response => {
    if (!response.headers.has("content-length")) response.headers.set("content-length", "0");
  };

  G.__dd_stream = async function (body, request) {
    const reader = body.getReader();
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) return;
        const bytes = typeof part.value === "string" ? new TextEncoder().encode(part.value) : part.value;
        if (!withBytes(bytes, G.__dd_write)) {
          request.signal._trigger();
          await reader.cancel(request.signal.reason);
          return;
        }
      }
    } catch (error) {
      await reader.cancel(error);
      throw error;
    } finally {
      reader.releaseLock();
    }
  };
})(globalThis);
