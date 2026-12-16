(function (G) {
  class ReadableStreamDefaultController {
    constructor(stream) { this._stream = stream; }
    get desiredSize() { return this._stream._closed ? 0 : Math.max(0, 1 - this._stream._queue.length); }
    enqueue(chunk) {
      if (this._stream._closeRequested || this._stream._errored) throw new TypeError("Stream is closed or errored");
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
      if (!s) return Promise.reject(new TypeError("Reader lock released"));
      s._disturbed = true;
      if (s._queue.length > 0) {
        const val = s._queue.shift();
        if (s._closeRequested && !s._queue.length) s._close();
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
      if (!this._stream) return Promise.reject(new TypeError("Reader lock released"));
      return this._stream._cancel(reason);
    }
    releaseLock() {
      const s = this._stream;
      if (!s) return;
      this._stream = null;
      s._reader = null;
      const error = new TypeError("Reader lock released");
      // A settled closed promise stays settled for its original observers.
      if (s._closed || s._errored) this.closed = Promise.reject(error);
      else this._rejectClosed(error);
      this.closed.catch(() => {});
      // Only the lock holder can have pending reads. Leave queued data intact.
      s._rejectReads(error);
    }
  }

  class ReadableStream {
    constructor(underlyingSource = {}) {
      this._source = underlyingSource || {};
      this._queue = [];
      this._waiters = [];
      this._disturbed = false;
      this._closeRequested = false;
      this._closed = false;
      this._errored = false;
      this._errorVal = undefined;
      this._reader = null;
      this._pulling = false;
      this._pullAgain = false;
      this._starting = false;
      this._controller = new ReadableStreamDefaultController(this);
      if (typeof this._source.start === "function") {
        try {
          const r = this._source.start(this._controller);
          if (r && typeof r.then === "function") {
            this._starting = true;
            Promise.resolve(r).then(() => {
              this._starting = false;
              if (this._waiters.length) this._maybePull();
            }, e => this._error(e));
          }
        } catch (e) { this._error(e); }
      }
    }
    get locked() { return this._reader !== null; }
    _enqueue(chunk) {
      if (this._waiters.length > 0) {
        const w = this._waiters.shift();
        w.resolve({ value: chunk, done: false });
        if (this._waiters.length) this._maybePull();
      } else {
        this._queue.push(chunk);
      }
    }
    _close() {
      if (this._closed || this._errored) return;
      // Closing stops the producer immediately. The reader stays active
      // until the last queued chunk is consumed or cancelled.
      this._closeRequested = true;
      if (this._queue.length) return;
      this._closed = true;
      while (this._waiters.length > 0) {
        this._waiters.shift().resolve({ value: undefined, done: true });
      }
      if (this._reader) this._reader._resolveClosed(undefined);
    }
    _error(e) {
      if (this._closed || this._errored) return;
      this._queue.length = 0;
      this._errored = true;
      this._errorVal = e;
      this._rejectReads(e);
      if (this._reader) this._reader._rejectClosed(e);
    }
    _rejectReads(reason) {
      while (this._waiters.length > 0) this._waiters.shift().reject(reason);
    }
    _maybePull() {
      if (this._starting || this._closeRequested || this._errored || !this._waiters.length) return;
      // Coalesce demand during pull. An outstanding read alone is not a
      // reason to pull again when the producer will enqueue asynchronously.
      if (this._pulling) { this._pullAgain = true; return; }
      if (typeof this._source.pull !== "function") return;
      this._pulling = true;
      this._pullAgain = false;
      Promise.resolve()
        .then(() => this._source.pull(this._controller))
        .then(() => {
          this._pulling = false;
          if (this._pullAgain) this._maybePull();
        })
        .catch((e) => { this._pulling = false; this._error(e); });
    }
    _cancel(reason) {
      this._disturbed = true;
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
      const controllers = [], cancelled = [false, false], reasons = [];
      let reading;
      function pull() {
        if (!reading) {
          reading = reader.read().then(({ value, done }) => {
            for (let i = 0; i < 2; i++) {
              if (cancelled[i]) continue;
              if (done) controllers[i].close();
              else controllers[i].enqueue(value);
            }
          }).catch(error => {
            for (let i = 0; i < 2; i++) if (!cancelled[i]) controllers[i].error(error);
          }).finally(() => { reading = null; });
        }
        return reading;
      }
      function branch(index) {
        return new ReadableStream({
          start(controller) { controllers[index] = controller; },
          pull,
          cancel(reason) {
            cancelled[index] = true;
            reasons[index] = reason;
            if (cancelled[0] && cancelled[1]) return reader.cancel(reasons);
          },
        });
      }
      return [branch(0), branch(1)];
    }
    async pipeTo(dest, options = {}) {
      const { preventClose, preventAbort, preventCancel, signal } = options;
      if (this.locked || dest.locked) throw new TypeError("Stream is locked");
      const writer = dest.getWriter();
      const reader = this.getReader();
      let failure;
      const stop = (error, origin) => {
        // The destination may fail after being handed to another pipe.
        if (failure || this._reader !== reader) return;
        failure = { error, origin };
        // Wake a pending write as well as a pending read. A transform
        // may otherwise wait indefinitely for downstream demand.
        if (origin !== "destination" && !preventAbort) {
          failure.abort = writer.abort(error);
          failure.abort.catch(() => {});
        }
        this._rejectReads(error);
      };
      const abort = () => stop(signal.reason, "signal");
      reader.closed.catch(error => stop(error, "source"));
      if (writer.closed) writer.closed.catch(error => stop(error, "destination"));
      try {
        if (signal) {
          if (signal.aborted) abort();
          else signal.addEventListener("abort", abort);
        }
        try {
          while (!failure) {
            const { value, done } = await reader.read();
            if (failure || done) break;
            try { await writer.write(value); }
            catch (error) { stop(error, "destination"); }
          }
        } catch (error) {
          stop(error, "source");
        }
        if (failure) {
          const cleanup = [];
          if (failure.abort) cleanup.push(failure.abort);
          if (failure.origin !== "source" && !preventCancel && !this._closed && !this._errored) {
            cleanup.push(reader.cancel(failure.error));
          }
          await Promise.all(cleanup);
          throw failure.error;
        }
        if (!preventClose) await writer.close();
      } finally {
        if (signal) signal.removeEventListener("abort", abort);
        reader.releaseLock();
        writer.releaseLock();
      }
    }
    pipeThrough(transform, options) {
      if (this.locked || transform.writable.locked) throw new TypeError("Stream is locked");
      this.pipeTo(transform.writable, options).catch(() => {});
      return transform.readable;
    }
  }
  G.ReadableStream = ReadableStream;
})(globalThis);
