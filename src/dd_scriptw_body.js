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

  G.__dd_installPlatform(G, { utf8Decode: G.__dd_utf8 }, value => new TextEncoder().encode(value));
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
    if (!(message.body instanceof ReadableStream)) return message.body;
    const [original, copy] = message.body.tee();
    message.body = original;
    return copy;
  }
  // Incoming requests and constructed requests use the same Wasm prototype.
  const NativeRequest = G.Request;
  function Request(input, init = {}) {
    if (!new.target) throw new TypeError("Request requires new");
    const from = input instanceof NativeRequest ? input : undefined;
    if (from && from.bodyUsed && init?.body == null) throw new TypeError("Body has already been consumed");
    const result = new NativeRequest(from ? from.url : input, {
      method: init?.method ?? from?.method,
      headers: init?.headers ?? from?.headers,
      body: init?.body ?? from?.body,
    });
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
  Response.prototype.clone = function () { return new Response(cloneBody(this), this); };

  class FormData {
    constructor() { this._fields = new URLSearchParams(); }
    append(name, value) { this._fields.append(name, value); }
    set(name, value) { this._fields.set(name, value); }
    delete(name) { this._fields.delete(name); }
    has(name) { return this._fields.has(name); }
    get(name) { return this._fields.get(name); }
    getAll(name) { return this._fields.getAll(name); }
    entries() { return this._fields.entries(); }
    keys() { return this._fields.keys(); }
    values() { return this._fields.values(); }
    [Symbol.iterator]() { return this.entries(); }
    forEach(callback, receiver) {
      this._fields.forEach((value, name) => callback.call(receiver, value, name, this));
    }
  }
  G.FormData = FormData;

  function parameter(header, key) {
    for (const item of header.split(";")) {
      const eq = item.indexOf("=");
      if (eq < 0 || item.slice(0, eq).trim().toLowerCase() !== key) continue;
      const value = item.slice(eq + 1).trim();
      return value.startsWith('"') && value.endsWith('"') ? value.slice(1, -1) : value;
    }
    return null;
  }

  function parseForm(type, text) {
    const form = new FormData();
    const media = type.split(";")[0].trim().toLowerCase();
    if (media === "application/x-www-form-urlencoded") {
      form._fields = new URLSearchParams("?" + text);
      return form;
    }
    if (media !== "multipart/form-data") throw new TypeError("Expected form data");
    const boundary = parameter(type, "boundary");
    if (!boundary) throw new TypeError("Missing multipart boundary");
    const marker = "--" + boundary;
    let pos = 0;
    while (text.slice(pos, pos + marker.length) === marker) {
      pos += marker.length;
      if (text.slice(pos, pos + 2) === "--") return form;
      if (text.slice(pos, pos + 2) !== "\r\n") break;
      const split = text.indexOf("\r\n\r\n", pos);
      if (split < 0) break;
      let name = null;
      for (const header of text.slice(pos + 2, split).split("\r\n")) {
        if (header.toLowerCase().startsWith("content-disposition:")) {
          if (parameter(header, "filename") !== null) throw new TypeError("File uploads are unsupported");
          name = parameter(header, "name");
        }
      }
      const end = text.indexOf("\r\n" + marker, split + 4);
      if (end < 0 || name === null) break;
      form.append(name, text.slice(split + 4, end));
      pos = end + 2;
    }
    throw new TypeError("Expected a multipart form with text fields");
  }

  G.__dd_body = function (body, headers) {
    if (body instanceof ReadableStream) return body;
    if (body instanceof ArrayBuffer || ArrayBuffer.isView(body)) return withBytes(body, G.__dd_raw);
    if (body instanceof FormData) {
      const boundary = "dd-" + crypto.randomUUID();
      if (!headers.has("content-type")) headers.set("content-type", "multipart/form-data; boundary=" + boundary);
      const parts = [];
      body.forEach((value, key) => {
        const name = key.split('"').join("%22").split("\r").join("%0D").split("\n").join("%0A");
        parts.push("--" + boundary + '\r\nContent-Disposition: form-data; name="' + name + '"\r\n\r\n' + value + "\r\n");
      });
      return parts.join("") + "--" + boundary + "--\r\n";
    }
    if (body instanceof URLSearchParams) {
      if (!headers.has("content-type")) headers.set("content-type", "application/x-www-form-urlencoded;charset=UTF-8");
    }
    return String(body);
  };

  async function consume(message) {
    if (message.bodyUsed) throw new TypeError("Body has already been consumed");
    const body = message.body;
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
    Object.defineProperty(proto, "bodyUsed", {
      configurable: true,
      get() {
        return !!this._bytesUsed || (this.body instanceof ReadableStream && this.body._disturbed);
      },
    });
    proto.text = async function () { return consume(this); };
    proto.json = async function () { return JSON.parse(await consume(this)); };
    proto.arrayBuffer = async function () { return bufferOf(await consume(this)); };
    proto.bytes = async function () { return new Uint8Array(await this.arrayBuffer()); };
    proto.formData = async function () {
      return parseForm(this.headers.get("content-type") || "", await consume(this));
    };
  }
  install(Request.prototype);
  install(Response.prototype);

  G.__dd_stream = async function (body) {
    const reader = body.getReader();
    try {
      while (true) {
        const part = await reader.read();
        if (part.done) return;
        withBytes(part.value, G.__dd_write);
      }
    } catch (error) {
      await reader.cancel(error);
      throw error;
    } finally {
      reader.releaseLock();
    }
  };
})(globalThis);
