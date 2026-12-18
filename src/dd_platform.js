// Compiled into the worker with Scriptw. The adapter supplies byte
// conversion primitives after installing its own typed array constructors.
globalThis.__dd_installPlatform = function (G, $, utf8Encode) {
  "use strict";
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
      s._deadline = Date.now() + Math.max(0, Number(ms) | 0);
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
  // The host records the origin when the lane starts. Only observing
  // it should make an initializer depend on the clock.
  const origin = G.__dd_origin;
  delete G.__dd_origin;
  G.performance = {
    get timeOrigin() { return origin(); },
    now() { return Date.now() - origin(); },
  };

  if (typeof G.queueMicrotask !== "function") {
    G.queueMicrotask = function queueMicrotask(fn) {
      Promise.resolve().then(fn);
    };
  }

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

  return { setErrorName, utf8Decode, toUint8Array, concatBytes };
};
