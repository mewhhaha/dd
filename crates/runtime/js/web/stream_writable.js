// Write requests and their promises remain associated until the underlying
// sink has acknowledged the write. Abort waits for an in-flight write or close.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { AbortController } = core.loadExtScript("ext:web/abort.js");
  const {
    then,
    resolved,
    deferred,
    callback,
    promiseCall,
    strategy,
    chunkSize,
    Queue,
    state,
    install,
  } = core.loadExtScript("ext:web/stream_common.js");
  const streams = new p.SafeWeakMap(),
    writers = new p.SafeWeakMap(),
    controllers = new p.SafeWeakMap();
  const internal = p.Symbol(),
    error = (message) => new p.TypeError(message);
  function pressure(s) {
    const w = s.writer;
    if (!w) return;
    const back = s.high - s.total <= 0 && !s.closing && s.phase === "writable";
    if (!back) w.ready.resolve();
    else if (!w.back) w.ready = deferred(true);
    w.back = back;
  }
  function rejectReady(w, reason) {
    if (!w) return;
    if (!w.back) w.ready = deferred(true);
    w.ready.reject(reason);
    w.back = false;
  }
  function startError(s, e) {
    if (s.phase !== "writable") return;
    s.phase = "erroring";
    s.reason = e;
    rejectReady(s.writer, e);
    drain(s);
  }
  function finishError(s) {
    s.phase = "errored";
    s.notifying = true;
    while (s.queue.length) {
      const item = s.queue.shift();
      if (!item.close) item.d.reject(s.reason);
    }
    const finish = () => {
      s.notifying = false;
      s.closing?.reject(s.reason);
      s.writer?.closed.reject(s.reason);
    };
    if (!s.abort) {
      finish();
      return;
    }
    const request = s.abort;
    s.abort = null;
    if (request.already) {
      request.d.reject(s.reason);
      finish();
      return;
    }
    then(
      promiseCall(s.onAbort, request.reason),
      () => {
        request.d.resolve();
        finish();
      },
      (e) => {
        request.d.reject(e);
        finish();
      },
    );
  }
  function drain(s) {
    if (!s.started || s.busy) return;
    if (s.phase === "erroring") {
      finishError(s);
      return;
    }
    if (s.phase !== "writable") return;
    const item = s.queue.first;
    if (!item) return;
    s.busy = true;
    const call = item.close
      ? promiseCall(s.onClose)
      : promiseCall(s.onWrite, item.chunk, s.controller);
    then(
      call,
      () => {
        s.queue.shift();
        s.busy = false;
        item.d.resolve();
        if (item.close) {
          s.phase = "closed";
          s.abort?.d.resolve();
          s.writer?.closed.resolve();
          return;
        }
        s.total = p.MathMax(0, s.total - item.size);
        if (s.phase === "writable") pressure(s);
        drain(s);
      },
      (e) => {
        s.queue.shift();
        s.busy = false;
        item.d.reject(e);
        if (item.close) {
          s.abort?.d.reject(e);
          s.abort = null;
        }
        if (s.phase === "writable") startError(s, e);
        else drain(s);
      },
    );
  }
  function close(s) {
    if (s.phase === "errored" || s.phase === "closed" || s.closing)
      return p.PromiseReject(error("Stream is closing or closed"));
    const d = deferred();
    s.closing = d;
    s.queue.push({ close: true, d });
    if (s.phase === "writable") pressure(s);
    drain(s);
    return d.promise;
  }
  function abort(s, reason) {
    if (s.phase === "closed" || s.phase === "errored") return resolved();
    s.abortController.abort(reason);
    if (s.phase === "closed" || s.phase === "errored") return resolved();
    if (s.abort) return s.abort.d.promise;
    const already = s.phase === "erroring";
    const d = deferred();
    s.abort = { reason, d, already };
    if (!already) startError(s, reason);
    else drain(s);
    return d.promise;
  }
  class WritableStream {
    constructor(sink = null, queuing = undefined) {
      const admitted = strategy(queuing, 1);
      if (sink !== null && idl.type(sink) !== "Object") throw error("Invalid underlying sink");
      const onAbort = callback(sink, "abort"),
        onClose = callback(sink, "close"),
        onStart = callback(sink, "start"),
        onWrite = callback(sink, "write");
      if (sink?.type !== undefined) throw new p.RangeError("Unsupported writable type");
      const s = {
        __proto__: null,
        ...admitted,
        onWrite,
        onAbort,
        onClose,
        phase: "writable",
        total: 0,
        queue: new Queue(),
        writer: null,
        controller: new WritableStreamDefaultController(internal),
        abortController: new AbortController(),
      };
      this[idl.brand] = idl.brand;
      p.WeakMapPrototypeSet(streams, this, s);
      p.WeakMapPrototypeSet(controllers, s.controller, s);
      const startResult = onStart(s.controller);
      // Adopt a pending start promise before advancing the writable queue.
      // A concurrent readable cancellation may settle during that adoption.
      then(
        new p.Promise((resolve) => resolve(startResult)),
        () => {
          s.started = true;
          drain(s);
        },
        (e) => {
          s.started = true;
          startError(s, e);
          drain(s);
        },
      );
    }
    get locked() {
      return !!state(streams, this).writer;
    }
    abort(reason = undefined) {
      try {
        const s = state(streams, this);
        if (s.writer) throw error("Stream is locked");
        return abort(s, reason);
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    close() {
      try {
        const s = state(streams, this);
        if (s.writer) throw error("Stream is locked");
        return close(s);
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    getWriter() {
      return new WritableStreamDefaultWriter(this);
    }
  }
  class WritableStreamDefaultController {
    constructor(token = undefined) {
      if (token !== internal) idl.illegalConstructor();
    }
    get signal() {
      return state(controllers, this).abortController.signal;
    }
    error(reason = undefined) {
      startError(state(controllers, this), reason);
    }
  }
  function owner(w) {
    if (!w.s) throw error("Writer has been released");
    return w.s;
  }
  class WritableStreamDefaultWriter {
    constructor(stream) {
      const s = state(streams, stream);
      if (s.writer) throw error("Stream is locked");
      const w = { __proto__: null, s, ready: deferred(true), closed: deferred(true), back: true };
      p.WeakMapPrototypeSet(writers, this, w);
      s.writer = w;
      if (s.phase === "errored" || s.phase === "erroring") {
        w.ready.reject(s.reason);
        if (s.phase === "errored") w.closed.reject(s.reason);
      } else {
        pressure(s);
        if (s.phase === "closed") w.closed.resolve();
      }
    }
    get desiredSize() {
      const s = owner(state(writers, this));
      return s.phase === "closed" ? 0 : s.phase === "writable" ? s.high - s.total : null;
    }
    get ready() {
      try {
        return state(writers, this).ready.promise;
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    get closed() {
      try {
        return state(writers, this).closed.promise;
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    abort(reason = undefined) {
      try {
        return abort(owner(state(writers, this)), reason);
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    close() {
      try {
        return close(owner(state(writers, this)));
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    write(chunk = undefined) {
      try {
        const w = state(writers, this),
          s = owner(w);
        let size;
        try {
          size = chunkSize(s.size, chunk);
        } catch (e) {
          startError(s, e);
          throw e;
        }
        owner(w);
        if (s.phase === "erroring" || s.phase === "errored") throw s.reason;
        if (s.phase === "closed" || s.closing) throw error("Stream is closing or closed");
        const d = deferred();
        s.queue.push({ chunk, size, d });
        s.total += size;
        pressure(s);
        drain(s);
        return d.promise;
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    releaseLock() {
      const w = state(writers, this);
      if (!w.s) return;
      const e = error("Writer has been released");
      if (!w.back || w.s.phase !== "writable") w.ready = deferred(true);
      if (w.s.phase === "closed" || (w.s.phase === "errored" && !w.s.notifying))
        w.closed = deferred(true);
      w.ready.reject(e);
      w.closed.reject(e);
      w.s.writer = null;
      w.s = null;
    }
  }
  install(WritableStream, true);
  install(WritableStreamDefaultWriter);
  install(WritableStreamDefaultController);
  idl.converters.WritableStream = idl.createInterfaceConverter(
    "WritableStream",
    WritableStream.prototype,
  );
  return {
    WritableStream,
    WritableStreamDefaultWriter,
    WritableStreamDefaultController,
    writableState: (stream) => state(streams, stream),
  };
})();
