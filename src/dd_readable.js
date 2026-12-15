(function (G) {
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
  }
  G.ReadableStream = ReadableStream;
})(globalThis);
