// TransformStream connects one writable sink to one readable source. A pull
// releases a pending write, and enqueue re-applies readable-side backpressure.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const C = core.loadExtScript("ext:web/stream_common.js");
  const R = core.loadExtScript("ext:web/stream_readable.js"),
    W = core.loadExtScript("ext:web/stream_writable.js");
  const token = p.Symbol(),
    controllers = new p.SafeWeakMap(),
    streams = new p.SafeWeakMap();
  function pressure(s, next) {
    if (next === s.back) return;
    s.changed.resolve();
    s.changed = C.deferred();
    s.back = next;
  }
  function stop(s, reason) {
    s.w.error(reason);
    pressure(s, false);
  }
  function fail(s, reason) {
    s.r.error(reason);
    stop(s, reason);
  }
  function finish(s, fn, reason, close) {
    if (s.finish) return s.finish;
    const d = C.deferred();
    s.finish = d.promise;
    C.then(
      C.promiseCall(fn, reason),
      () => {
        if (close) {
          const r = R.readableState(s.readable);
          if (r.phase === "errored") {
            d.reject(r.reason);
            return;
          }
          if (r.phase === "readable" && !r.closing) s.r.close();
        } else {
          const w = W.writableState(s.writable);
          if (w.phase === "errored") {
            d.reject(w.reason);
            return;
          }
          stop(s, reason);
        }
        d.resolve();
      },
      (e) => {
        fail(s, e);
        d.reject(e);
      },
    );
    return d.promise;
  }
  class TransformStreamDefaultController {
    constructor(key = undefined) {
      if (key !== token) idl.illegalConstructor();
    }
    get desiredSize() {
      return C.state(controllers, this).r.desiredSize;
    }
    enqueue(chunk = undefined) {
      const s = C.state(controllers, this);
      const initial = R.readableState(s.readable);
      if (initial.phase !== "readable" || initial.closing)
        throw new p.TypeError("Transform cannot enqueue");
      try {
        s.r.enqueue(chunk);
      } catch (e) {
        const r = R.readableState(s.readable);
        const reason = r.phase === "errored" ? r.reason : e;
        stop(s, reason);
        throw reason;
      }
      const r = R.readableState(s.readable);
      if (!r.reader?.queue.length && s.r.desiredSize <= 0) pressure(s, true);
    }
    error(reason = undefined) {
      fail(C.state(controllers, this), reason);
    }
    terminate() {
      const s = C.state(controllers, this),
        r = R.readableState(s.readable);
      if (r.phase === "readable" && !r.closing) s.r.close();
      stop(s, new p.TypeError("TransformStream terminated"));
    }
  }
  class TransformStream {
    constructor(transformer = null, writableStrategy = undefined, readableStrategy = undefined) {
      if (transformer !== null) idl.converters.object(transformer);
      const cancelCallback = C.callback(transformer, "cancel");
      const cancel = (reason) => {
        const result = cancelCallback(reason);
        // Web IDL converts a callback's promised result to undefined.
        return typeof result?.then === "function"
          ? C.then(new p.Promise((resolve) => resolve(result)), C.noop)
          : undefined;
      };
      const flush = C.callback(transformer, "flush"),
        start = C.callback(transformer, "start");
      const transform =
        transformer?.transform === undefined
          ? (chunk, c) => c.enqueue(chunk)
          : C.callback(transformer, "transform");
      if (transformer?.readableType !== undefined || transformer?.writableType !== undefined)
        throw new p.RangeError("Unsupported transform stream type");
      const controller = new TransformStreamDefaultController(token),
        started = C.deferred();
      const s = { __proto__: null, controller, back: true, changed: C.deferred() };
      p.WeakMapPrototypeSet(controllers, controller, s);
      p.WeakMapPrototypeSet(streams, this, s);
      s.writable = new W.WritableStream(
        {
          start(c) {
            s.w = c;
            return started.promise;
          },
          async write(chunk) {
            if (s.back) await s.changed.promise;
            const w = W.writableState(s.writable);
            if (w.phase === "erroring" || w.phase === "errored") throw w.reason;
            try {
              await transform(chunk, controller);
            } catch (e) {
              fail(s, e);
              throw e;
            }
          },
          close() {
            return finish(s, () => flush(controller), undefined, true);
          },
          async abort(reason) {
            if (s.finish) return s.finish;
            const d = C.deferred();
            s.finish = d.promise;
            try {
              await cancel(reason);
              const r = R.readableState(s.readable);
              if (r.phase === "errored") throw r.reason;
              s.r.error(reason);
              d.resolve();
            } catch (e) {
              s.r.error(e);
              d.reject(e);
            }
            return d.promise;
          },
        },
        writableStrategy,
      );
      const st = C.strategy(readableStrategy, 0);
      s.readable = new R.ReadableStream(
        {
          start(c) {
            s.r = c;
            return started.promise;
          },
          pull() {
            pressure(s, false);
            return s.changed.promise;
          },
          cancel(reason) {
            return finish(s, cancel, reason, false);
          },
        },
        { highWaterMark: st.high, size: st.size },
      );
      started.resolve(start(controller));
    }
    get writable() {
      return C.state(streams, this).writable;
    }
    get readable() {
      return C.state(streams, this).readable;
    }
  }
  C.install(TransformStream, true);
  C.install(TransformStreamDefaultController);
  return p.ObjectAssign({}, R, W, {
    ByteLengthQueuingStrategy: C.ByteLengthQueuingStrategy,
    CountQueuingStrategy: C.CountQueuingStrategy,
    TransformStream,
    TransformStreamDefaultController,
    createProxy: (stream) => stream.pipeThrough(new TransformStream()),
  });
})();
