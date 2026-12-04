// Generic chunks, JS callbacks and pending promises have guest identity. Byte
// streams keep queued backing data in Rust and transfer BYOB views in the guest.
return (() => {
  const { core, primordials: p } = __bootstrap,
    ops = core.ops;
  const idl = core.loadExtScript("ext:web/idl.js");
  const {
    then,
    resolved,
    deferred,
    handled,
    callback,
    promiseCall,
    strategy,
    chunkSize,
    Queue,
    state,
    install,
  } = core.loadExtScript("ext:web/stream_common.js");
  const { writableState, WritableStreamDefaultWriter } = core.loadExtScript(
    "ext:web/stream_writable.js",
  );
  const { add, remove } = core.loadExtScript("ext:web/abort.js");
  const streams = new p.SafeWeakMap(),
    readers = new p.SafeWeakMap(),
    controllers = new p.SafeWeakMap(),
    requests = new p.SafeWeakMap();
  const internal = p.Symbol(),
    error = (message) => new p.TypeError(message);
  const buffers = new p.SafeFinalizationRegistry((id) => ops.op_stream_buffer_drop(id));
  const tag = p.TypedArrayPrototypeGetSymbolToStringTag;
  const byteLen = p.TypedArrayPrototypeGetByteLength;
  const bytesOf = (b, start, len) => new p.Uint8Array(b, start, len);
  const transfer = p.ArrayBufferPrototypeTransferToFixedLength;
  function shape(view) {
    if (!p.ArrayBufferIsView(view)) throw error("Expected an ArrayBufferView");
    if (core.isDataView(view))
      return {
        __proto__: null,
        ctor: p.DataView,
        unit: 1,
        buf: p.DataViewPrototypeGetBuffer(view),
        start: p.DataViewPrototypeGetByteOffset(view),
        len: p.DataViewPrototypeGetByteLength(view),
      };
    const name = tag(view),
      ctor = p[name];
    return {
      __proto__: null,
      ctor,
      unit: ctor.BYTES_PER_ELEMENT,
      buf: p.TypedArrayPrototypeGetBuffer(view),
      start: p.TypedArrayPrototypeGetByteOffset(view),
      len: byteLen(view),
    };
  }
  const pending = (s) => s.reader?.queue.length ?? 0;
  function desired(s) {
    return s.phase === "errored" ? null : s.phase === "closed" ? 0 : s.high - s.total;
  }
  function shouldPull(s) {
    return s.phase === "readable" && !s.closing && s.started && (pending(s) > 0 || desired(s) > 0);
  }
  function pull(s) {
    if (!shouldPull(s)) return;
    if (s.pulling) {
      s.again = true;
      return;
    }
    s.pulling = true;
    then(
      promiseCall(s.onPull, s.controller),
      () => {
        s.pulling = false;
        if (s.again) {
          s.again = false;
          pull(s);
        }
      },
      (e) => fail(s, e),
    );
  }
  function dropBuffer(entry) {
    buffers.unregister(entry);
    ops.op_stream_buffer_drop(entry.id);
  }
  function discard(s) {
    if (s.byte) while (s.queue.length) dropBuffer(s.queue.shift());
    s.queue = new Queue();
    s.total = 0;
  }
  function invalidate(s) {
    if (s.byob) {
      const r = state(requests, s.byob);
      r.view = null;
      r.s = null;
      s.byob = null;
    }
  }
  function fail(s, e) {
    if (s.phase !== "readable") return;
    s.phase = "errored";
    s.reason = e;
    discard(s);
    invalidate(s);
    s.onPull = s.onCancel = null;
    if (s.reader) {
      s.reader.closed.reject(e);
      while (pending(s)) s.reader.queue.shift().d.reject(e);
    }
  }
  function deliver(q, value, done) {
    q.d.resolve(q.public ? { value, done } : { __proto__: null, value, done });
  }
  function closeStream(s) {
    if (s.phase !== "readable") return;
    s.phase = "closed";
    s.onPull = s.onCancel = null;
    if (s.reader) {
      s.reader.closed.resolve();
      if (!s.reader.byob) {
        if (s.byob && !s.orphan) s.orphan = s.reader.queue.first?.desc;
        while (pending(s)) deliver(s.reader.queue.shift(), undefined, true);
      }
    }
  }
  function finishDrain(s, rethrow = false) {
    if (s.closing && !s.total && !s.queue.length) {
      if (s.reader?.queue.first?.desc?.filled % (s.reader?.queue.first?.desc?.unit ?? 1) > 0) {
        const e = error("Incomplete BYOB element");
        fail(s, e);
        if (rethrow) throw e;
        return;
      }
      closeStream(s);
    } else pull(s);
  }
  function close(s) {
    if (s.phase !== "readable" || s.closing) throw error("Stream cannot close");
    s.closing = true;
    finishDrain(s, true);
  }
  function cancel(s, reason) {
    s.disturbed = true;
    if (s.phase === "closed") return resolved();
    if (s.phase === "errored") return p.PromiseReject(s.reason);
    const onCancel = s.onCancel;
    discard(s);
    closeStream(s);
    invalidate(s);
    while (pending(s)) deliver(s.reader.queue.shift(), undefined, true);
    return then(promiseCall(onCancel, reason), () => undefined);
  }
  function pushBytes(s, bytes) {
    const len = byteLen(bytes);
    if (!len) return;
    const backing = new p.Uint8Array(p.TypedArrayPrototypeGetBuffer(bytes));
    const capacity = byteLen(backing),
      entry = {
        __proto__: null,
        id: 0,
        start: p.TypedArrayPrototypeGetByteOffset(bytes),
        remaining: len,
        capacity,
      };
    try {
      for (let off = 0; off < capacity; off += 65536) {
        const part =
          capacity <= 65536 ? backing : p.TypedArrayPrototypeSubarray(backing, off, off + 65536);
        entry.id = ops.op_stream_buffer_push(entry.id, part);
      }
      buffers.register(entry, entry.id, entry);
      s.queue.push(entry);
      s.total += len;
    } catch (e) {
      if (entry.id) ops.op_stream_buffer_drop(entry.id);
      fail(s, e);
      throw e;
    }
  }
  function loadRange(entry, start, len) {
    if (len <= 65536) return ops.op_stream_buffer_read(entry.id, start, len);
    const bytes = new p.Uint8Array(len);
    for (let off = 0; off < len; off += 65536)
      p.TypedArrayPrototypeSet(
        bytes,
        ops.op_stream_buffer_read(entry.id, start + off, p.MathMin(65536, len - off)),
        off,
      );
    return bytes;
  }
  function takeBytes(s, count = null) {
    if (count === null) {
      const entry = s.queue.shift(),
        raw = loadRange(entry, 0, entry.capacity);
      const bytes = bytesOf(p.TypedArrayPrototypeGetBuffer(raw), entry.start, entry.remaining);
      s.total -= entry.remaining;
      dropBuffer(entry);
      return bytes;
    }
    const result = new p.Uint8Array(count);
    let offset = 0;
    while (offset < count) {
      const entry = s.queue.first,
        n = p.MathMin(entry.remaining, count - offset);
      p.TypedArrayPrototypeSet(result, loadRange(entry, entry.start, n), offset);
      entry.start += n;
      entry.remaining -= n;
      offset += n;
      if (!entry.remaining) {
        s.queue.shift();
        dropBuffer(entry);
      }
    }
    s.total -= count;
    return result;
  }
  function commit(s, done, results = null) {
    invalidate(s);
    const q = s.reader.queue.shift(),
      desc = q.desc;
    const value = new desc.ctor(transfer(desc.buf), desc.start, desc.filled / desc.unit);
    if (results) p.ArrayPrototypePush(results, { q, value, done });
    else deliver(q, value, done);
  }
  function drain(s) {
    const results = [];
    while (s.total > 0 && pending(s)) {
      const q = s.reader.queue.first;
      if (q.desc && s.reader.byob) {
        const v = q.desc;
        const max = p.MathMin(v.len - v.filled, s.total);
        const aligned = v.filled + max - ((v.filled + max) % v.unit);
        const n = aligned >= v.min ? aligned - v.filled : max;
        invalidate(s);
        p.TypedArrayPrototypeSet(bytesOf(v.buf, v.start + v.filled, n), takeBytes(s, n));
        v.filled += n;
        if (v.filled >= v.min) commit(s, false, results);
        else break;
      } else {
        invalidate(s);
        s.reader.queue.shift();
        if (s.byte) deliver(q, takeBytes(s), false);
        else {
          const item = s.queue.shift();
          s.total = p.MathMax(0, s.total - item.size);
          deliver(q, item.value, false);
        }
      }
    }
    // Zero-size generic chunks still occupy the queue.
    while (!s.byte && s.queue.length && pending(s)) {
      const item = s.queue.shift();
      s.total = p.MathMax(0, s.total - item.size);
      deliver(s.reader.queue.shift(), item.value, false);
    }
    for (let i = 0; i < results.length; i++) {
      const item = results[i];
      deliver(item.q, item.value, item.done);
    }
    if (!s.queue.length || s.byte) finishDrain(s);
    else pull(s);
  }
  function enqueue(s, value) {
    if (s.phase !== "readable" || s.closing) throw error("Stream cannot enqueue");
    if (s.byte) {
      const v = shape(value);
      if (!v.len || !p.ArrayBufferPrototypeGetByteLength(v.buf))
        throw error("Empty or detached byte chunk");
      const bytes = bytesOf(transfer(v.buf), v.start, v.len);
      if (s.byob) {
        const desc = s.orphan ?? s.reader?.queue.first?.desc;
        invalidate(s);
        if (desc) desc.buf = transfer(desc.buf);
      }
      if (s.orphan) {
        const orphan = s.orphan;
        s.orphan = null;
        if (orphan.filled)
          pushBytes(
            s,
            p.TypedArrayPrototypeSlice(bytesOf(orphan.buf, orphan.start, orphan.filled)),
          );
      }
      if (!s.total && pending(s) && !s.reader.byob) deliver(s.reader.queue.shift(), bytes, false);
      else pushBytes(s, bytes);
    } else if (pending(s)) deliver(s.reader.queue.shift(), value, false);
    else {
      let size;
      try {
        size = chunkSize(s.size, value);
      } catch (e) {
        fail(s, e);
        throw e;
      }
      s.queue.push({ value, size });
      s.total += size;
    }
    if (s.byte) drain(s);
    else pull(s);
  }
  function getRequest(s) {
    if (s.byob) return s.byob;
    const desc = s.orphan ?? s.reader?.queue.first?.desc;
    if (!desc) return null;
    const req = new ReadableStreamBYOBRequest(internal);
    p.WeakMapPrototypeSet(requests, req, {
      __proto__: null,
      s,
      view: bytesOf(desc.buf, desc.start + desc.filled, desc.len - desc.filled),
    });
    s.byob = req;
    return req;
  }
  function respond(s, n, newView) {
    if (!s) throw error("BYOB request is no longer active");
    const desc = s.orphan ?? s.reader.queue.first.desc;
    if (newView) {
      const v = shape(newView);
      if (
        p.ArrayBufferPrototypeGetDetached(v.buf) ||
        (s.phase === "readable" && v.len === 0) ||
        (s.phase === "closed" && v.len !== 0)
      )
        throw error("Invalid BYOB view");
      if (
        v.start !== desc.start + desc.filled ||
        p.ArrayBufferPrototypeGetByteLength(v.buf) !== desc.capacity
      )
        throw new p.RangeError("BYOB view does not match request");
      n = v.len;
      if (n <= desc.len - desc.filled) desc.buf = v.buf;
    }
    if (s.phase === "closed" ? n !== 0 : n === 0)
      throw error("Invalid byte count for stream state");
    if (n > desc.len - desc.filled) throw new p.RangeError("Too many bytes written");
    desc.buf = transfer(desc.buf);
    invalidate(s);
    desc.filled += n;
    if (s.orphan) {
      s.orphan = null;
      if (desc.filled && s.phase === "readable")
        pushBytes(s, bytesOf(desc.buf, desc.start, desc.filled));
      if (s.phase !== "closed") {
        drain(s);
        return;
      }
    }
    if (s.phase === "closed") {
      while (pending(s)) commit(s, true);
      return;
    }
    if (desc.filled >= desc.min) {
      const extra = desc.filled % desc.unit;
      desc.filled -= extra;
      if (extra) pushBytes(s, bytesOf(desc.buf, desc.start + desc.filled, extra));
      commit(s, false);
    }
    drain(s);
  }
  class ReadableStreamBYOBRequest {
    constructor(token = undefined) {
      if (token !== internal) idl.illegalConstructor();
    }
    get view() {
      return state(requests, this).view;
    }
    respond(count) {
      idl.requiredArguments(arguments.length, 1, "respond");
      const n = idl.converters["unsigned long long"](count, undefined, undefined, {
        enforceRange: true,
      });
      respond(state(requests, this).s, n, null);
    }
    respondWithNewView(view) {
      idl.converters.ArrayBufferView(view);
      respond(state(requests, this).s, 0, view);
    }
  }
  class ReadableByteStreamController {
    constructor(token = undefined) {
      if (token !== internal) idl.illegalConstructor();
    }
    get byobRequest() {
      return getRequest(state(controllers, this));
    }
    get desiredSize() {
      return desired(state(controllers, this));
    }
    close() {
      close(state(controllers, this));
    }
    error(e = undefined) {
      fail(state(controllers, this), e);
    }
    enqueue(chunk) {
      idl.requiredArguments(arguments.length, 1, "enqueue");
      enqueue(state(controllers, this), chunk);
    }
  }
  class ReadableStreamDefaultController {
    constructor(token = undefined) {
      if (token !== internal) idl.illegalConstructor();
    }
    get desiredSize() {
      return desired(state(controllers, this));
    }
    close() {
      close(state(controllers, this));
    }
    error(e = undefined) {
      fail(state(controllers, this), e);
    }
    enqueue(chunk = undefined) {
      enqueue(state(controllers, this), chunk);
    }
  }
  function lock(reader, stream, byob) {
    const s = state(streams, stream);
    if (s.reader || (byob && !s.byte)) throw error("Cannot acquire reader");
    const r = { __proto__: null, s, byob, closed: deferred(true), queue: new Queue() };
    p.WeakMapPrototypeSet(readers, reader, r);
    s.reader = r;
    if (s.phase === "closed") r.closed.resolve();
    else if (s.phase === "errored") r.closed.reject(s.reason);
  }
  function owner(r) {
    if (!r.s) throw error("Reader has been released");
    return r.s;
  }
  function release(r) {
    if (!r.s) return;
    const s = r.s,
      e = error("Reader has been released");
    if (s.phase !== "readable") r.closed = deferred(true);
    r.closed.reject(e);
    if (s.byte && !s.orphan) s.orphan = r.queue.first?.desc ?? null;
    while (r.queue.length) r.queue.shift().d.reject(e);
    r.s = null;
    s.reader = null;
  }
  function read(r, view, min, expose = false) {
    try {
      let desc = null;
      if (r.byob) {
        desc = shape(view);
        if (!desc.len || !min) throw error("Empty BYOB read");
        if (min > desc.len / desc.unit) throw new p.RangeError("BYOB minimum exceeds view length");
        desc.capacity = p.ArrayBufferPrototypeGetByteLength(desc.buf);
        desc.buf = transfer(desc.buf);
        desc.filled = 0;
        desc.min = min * desc.unit;
      }
      const s = owner(r);
      s.disturbed = true;
      if (s.phase === "errored") throw s.reason;
      if (s.phase === "closed") {
        const value = desc ? new desc.ctor(desc.buf, desc.start, 0) : undefined;
        return resolved(expose ? { value, done: true } : { __proto__: null, value, done: true });
      }
      if (!desc && s.auto && !s.total)
        desc = {
          __proto__: null,
          buf: new p.ArrayBuffer(s.auto),
          capacity: s.auto,
          start: 0,
          len: s.auto,
          unit: 1,
          min: 1,
          filled: 0,
          ctor: p.Uint8Array,
        };
      const d = deferred();
      r.queue.push({ desc, d, public: expose });
      drain(s);
      return d.promise;
    } catch (e) {
      return p.PromiseReject(e);
    }
  }
  class ReadableStreamDefaultReader {
    constructor(stream) {
      lock(this, stream, false);
    }
    get closed() {
      try {
        return state(readers, this).closed.promise;
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    async cancel(reason = undefined) {
      return cancel(owner(state(readers, this)), reason);
    }
    read() {
      try {
        return read(state(readers, this), undefined, 1, true);
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    releaseLock() {
      release(state(readers, this));
    }
  }
  class ReadableStreamBYOBReader {
    constructor(stream) {
      lock(this, stream, true);
    }
    get closed() {
      try {
        return state(readers, this).closed.promise;
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    async cancel(reason = undefined) {
      return cancel(owner(state(readers, this)), reason);
    }
    read(view, options = undefined) {
      try {
        return read(
          state(readers, this),
          view,
          idl.converters["unsigned long long"](options?.min ?? 1, undefined, undefined, {
            enforceRange: true,
          }),
          true,
        );
      } catch (e) {
        return p.PromiseReject(e);
      }
    }
    releaseLock() {
      release(state(readers, this));
    }
  }
  function pipe(source, destination, opts) {
    const s = state(streams, source),
      w = writableState(destination);
    const preventAbort = !!opts?.preventAbort,
      preventCancel = !!opts?.preventCancel,
      preventClose = !!opts?.preventClose,
      signal = opts?.signal;
    if (signal !== undefined) idl.converters.AbortSignal(signal);
    if (s.reader || w.writer) throw error("A pipe endpoint is locked");
    const reader = new ReadableStreamDefaultReader(source),
      writer = new WritableStreamDefaultWriter(destination);
    const r = state(readers, reader);
    s.disturbed = true;
    const result = deferred();
    let stopping = false,
      reading = false,
      last = null;
    function finish(ok, value, action) {
      if (stopping) return;
      stopping = true;
      const settle = () => {
        release(r);
        writer.releaseLock();
        if (signal) signal[remove](aborted);
        if (ok) result.resolve();
        else result.reject(value);
      };
      let effect;
      if (w.phase === "writable" && !w.closing) effect = then(last ?? resolved(), action, action);
      else effect = promiseCall(action);
      then(effect, settle, (e) => {
        ok = false;
        value = e;
        settle();
      });
    }
    function aborted() {
      const reason = signal.reason;
      finish(false, reason, () => {
        const abort = preventAbort || w.phase !== "writable" ? resolved() : writer.abort(reason);
        const cancelled = preventCancel || s.phase !== "readable" ? resolved() : cancel(s, reason);
        handled(cancelled);
        return then(abort, () => cancelled);
      });
    }
    const sourceClosed = () =>
      finish(true, undefined, () => {
        if (w.phase === "errored") throw w.reason;
        if (!preventClose && !w.closing && w.phase !== "closed") return writer.close();
      });
    const sourceFailed = (e) =>
      finish(false, e, () => (preventAbort ? undefined : writer.abort(e)));
    const destFailed = (e) => finish(false, e, () => (preventCancel ? undefined : cancel(s, e)));
    // A settled endpoint is observed synchronously when the pipe is created.
    if (signal?.aborted) aborted();
    else if (s.phase === "errored") sourceFailed(s.reason);
    else if (w.phase === "errored") destFailed(w.reason);
    else if (s.phase === "closed") sourceClosed();
    else if (w.closing || w.phase === "closed") destFailed(error("Destination is closing"));
    then(
      r.closed.promise,
      () => {
        if (!reading) sourceClosed();
      },
      sourceFailed,
    );
    then(
      writer.closed,
      () => {
        const e = error("Destination closed before source");
        finish(false, e, () => (preventCancel ? undefined : cancel(s, e)));
      },
      destFailed,
    );
    if (signal) {
      if (signal.aborted) aborted();
      else signal[add](aborted);
    }
    async function pump() {
      while (!stopping) {
        await writer.ready;
        if (stopping) break;
        if (s.phase === "closed") {
          sourceClosed();
          break;
        }
        reading = true;
        const step = await read(r);
        reading = false;
        if (stopping) break;
        if (!step.done) {
          last = writer.write(step.value);
          handled(last);
        }
        if (step.done || s.phase === "closed") {
          sourceClosed();
          break;
        }
      }
    }
    handled(pump());
    return result.promise;
  }
  function tee(stream, clone) {
    const s = state(streams, stream);
    let reader = new ReadableStreamDefaultReader(stream);
    const controllers = [],
      cancelled = [false, false],
      reasons = [],
      joint = deferred();
    let busy = false,
      again = false;
    function sourceError(e) {
      for (let i = 0; i < 2; i++) if (!cancelled[i]) controllers[i].error(e);
      joint.resolve();
    }
    function monitor(r) {
      then(r.closed, undefined, (e) => {
        if (r === reader && !busy) sourceError(e);
      });
    }
    monitor(reader);
    async function branchPull(index) {
      if (busy) {
        again = index;
        return;
      }
      busy = true;
      try {
        const req = s.byte ? controllers[index].byobRequest : null;
        const want = !!req;
        if (want !== state(readers, reader).byob) {
          reader.releaseLock();
          reader = want
            ? new ReadableStreamBYOBReader(stream)
            : new ReadableStreamDefaultReader(stream);
          monitor(reader);
        }
        const step = await read(state(readers, reader), want ? req.view : undefined, 1);
        again = false;
        if (step.done) {
          for (let i = 0; i < 2; i++) if (!cancelled[i]) controllers[i].close();
          if (want && !cancelled[index]) req.respondWithNewView(step.value);
          for (let i = 0; i < 2; i++)
            if (s.byte && !cancelled[i]) controllers[i].byobRequest?.respond(0);
          joint.resolve();
          return;
        }
        const other = 1 - index;
        const copy =
          !cancelled[other] && !cancelled[index] && (s.byte || clone)
            ? s.byte
              ? p.TypedArrayPrototypeSlice(step.value)
              : core.structuredClone(step.value)
            : step.value;
        if (!cancelled[index]) {
          if (want) req.respondWithNewView(step.value);
          else controllers[index].enqueue(step.value);
        }
        if (!cancelled[other]) controllers[other].enqueue(copy);
      } catch (e) {
        if (s.phase === "errored") {
          sourceError(s.reason);
          return;
        }
        for (let i = 0; i < 2; i++) if (!cancelled[i]) controllers[i].error(e);
        joint.resolve(reader.cancel(e));
        return;
      } finally {
        busy = false;
      }
      if (s.phase === "errored") {
        sourceError(s.reason);
        return;
      }
      if (again !== false) {
        const next = again;
        again = false;
        return branchPull(cancelled[next] ? 1 - next : next);
      }
    }
    function branch(i) {
      return new ReadableStream({
        type: s.byte ? "bytes" : undefined,
        start(c) {
          controllers[i] = c;
        },
        pull() {
          handled(branchPull(i));
        },
        cancel(reason) {
          cancelled[i] = true;
          reasons[i] = reason;
          if (cancelled[1 - i]) joint.resolve(reader.cancel(reasons));
          return joint.promise;
        },
      });
    }
    return [branch(0), branch(1)];
  }
  const iterators = new p.SafeWeakMap();
  const iteratorPrototype = p.ObjectCreate(p.ObjectGetPrototypeOf(p.AsyncGeneratorPrototype));
  function iterate(receiver, ending, value) {
    try {
      const it = state(iterators, receiver);
      async function step() {
        if (it.done) return { value: ending ? value : undefined, done: true };
        if (ending) {
          it.done = true;
          const operation = it.prevent ? undefined : cancel(owner(it.r), value);
          release(it.r);
          await operation;
          return { value, done: true };
        }
        try {
          const item = await read(it.r);
          if (item.done) {
            it.done = true;
            release(it.r);
          }
          return { value: item.value, done: item.done };
        } catch (e) {
          it.done = true;
          release(it.r);
          throw e;
        }
      }
      const current = it.previous ? then(it.previous, step, step) : step();
      it.previous = current;
      const clear = () => {
        if (it.previous === current) it.previous = null;
      };
      then(current, clear, clear);
      return current;
    } catch (e) {
      return p.PromiseReject(e);
    }
  }
  p.ObjectDefineProperties(
    iteratorPrototype,
    p.ObjectGetOwnPropertyDescriptors({
      next() {
        return iterate(this, false, undefined);
      },
      return(value) {
        return iterate(this, true, value);
      },
    }),
  );
  class ReadableStream {
    constructor(source = undefined, queuing = undefined) {
      const admitted = strategy(queuing, undefined);
      if (source !== undefined) idl.converters.object(source);
      const autoRaw = source?.autoAllocateChunkSize,
        onCancel = callback(source, "cancel"),
        onPull = callback(source, "pull"),
        onStart = callback(source, "start");
      const type = source?.type,
        byte = type !== undefined;
      if (byte && idl.converters.DOMString(type) !== "bytes")
        throw error("Invalid readable stream type");
      if (byte && admitted.customSize) throw new p.RangeError("Byte streams have no size callback");
      const auto =
        autoRaw === undefined
          ? 0
          : idl.converters["unsigned long long"](autoRaw, undefined, undefined, {
              enforceRange: true,
            });
      if (byte && autoRaw !== undefined && !auto)
        throw error("autoAllocateChunkSize must be positive");
      const s = {
        __proto__: null,
        ...admitted,
        high: admitted.high ?? (byte ? 0 : 1),
        byte,
        auto: byte ? auto : 0,
        onCancel,
        onPull,
        phase: "readable",
        reader: null,
        queue: new Queue(),
        total: 0,
        controller: byte
          ? new ReadableByteStreamController(internal)
          : new ReadableStreamDefaultController(internal),
      };
      this[idl.brand] = idl.brand;
      p.WeakMapPrototypeSet(streams, this, s);
      p.WeakMapPrototypeSet(controllers, s.controller, s);
      then(
        resolved(onStart(s.controller)),
        () => {
          s.started = true;
          pull(s);
        },
        (e) => fail(s, e),
      );
    }
    get locked() {
      return !!state(streams, this).reader;
    }
    getReader(opts = undefined) {
      state(streams, this);
      if (opts != null) idl.converters.object(opts);
      const mode = opts?.mode;
      if (mode === undefined) return new ReadableStreamDefaultReader(this);
      if (idl.converters.DOMString(mode) !== "byob") throw error("Invalid reader mode");
      return new ReadableStreamBYOBReader(this);
    }
    async cancel(reason = undefined) {
      const s = state(streams, this);
      if (s.reader) throw error("Stream is locked");
      return cancel(s, reason);
    }
    tee() {
      return tee(this, false);
    }
    async pipeTo(dest, opts = undefined) {
      return pipe(this, dest, opts);
    }
    pipeThrough(pair, opts = undefined) {
      state(streams, this);
      state(streams, this);
      const readable = pair.readable;
      state(streams, readable);
      const writable = pair.writable;
      handled(pipe(this, writable, opts));
      return readable;
    }
    values(opts = undefined) {
      const reader = new ReadableStreamDefaultReader(this);
      const it = p.ObjectCreate(iteratorPrototype);
      p.WeakMapPrototypeSet(iterators, it, {
        __proto__: null,
        r: state(readers, reader),
        prevent: !!opts?.preventCancel,
        previous: null,
        done: false,
      });
      return it;
    }
    static from(input) {
      idl.converters.object(input);
      const async = input?.[p.SymbolAsyncIterator],
        iter = p.ReflectApply(async ?? input[p.SymbolIterator], input, []),
        next = idl.converters.object(iter).next;
      return new ReadableStream(
        {
          async pull(c) {
            const result = await p.ReflectApply(next, iter, []);
            idl.converters.object(result);
            if (result.done) c.close();
            else c.enqueue(async ? result.value : await result.value);
          },
          async cancel(reason) {
            const end = iter.return;
            if (end != null) idl.converters.object(await p.ReflectApply(end, iter, [reason]));
          },
        },
        { highWaterMark: 0 },
      );
    }
  }
  p.ObjectDefineProperty(ReadableStream.prototype, p.SymbolAsyncIterator, {
    __proto__: null,
    value: ReadableStream.prototype.values,
    writable: true,
    configurable: true,
  });
  for (const ctor of [
    ReadableStreamDefaultReader,
    ReadableStreamBYOBReader,
    ReadableStreamBYOBRequest,
    ReadableStreamDefaultController,
    ReadableByteStreamController,
  ])
    install(ctor);
  install(ReadableStream, true);
  idl.converters.ReadableStream = idl.createInterfaceConverter(
    "ReadableStream",
    ReadableStream.prototype,
  );
  async function collect(stream) {
    const reader = new ReadableStreamDefaultReader(stream),
      r = state(readers, reader);
    const chunks = [];
    let len = 0;
    try {
      for (;;) {
        const step = await read(r);
        if (step.done) break;
        if (tag(step.value) !== "Uint8Array") throw error("Expected Uint8Array body chunk");
        p.ArrayPrototypePush(chunks, step.value);
        len += byteLen(step.value);
      }
    } finally {
      release(r);
    }
    const out = new p.Uint8Array(len);
    let off = 0;
    for (let i = 0; i < chunks.length; i++) {
      p.TypedArrayPrototypeSet(out, chunks[i], off);
      off += byteLen(chunks[i]);
    }
    return out;
  }
  // Only native producers with zero read-ahead register their original stream.
  // Tee and transform branches have their own queues and stay on the reader path.
  const nativeSources = new p.SafeWeakMap();
  function nativeStream(source, create) {
    const stream = create();
    nativeSources.set(stream, { source, create });
    return stream;
  }
  function claimNativeStream(stream, accepts) {
    const native = nativeSources.get(stream);
    if (!native || !accepts(native.source)) return null;
    const s = state(streams, stream);
    if (s.reader || s.disturbed || s.phase !== "readable" || s.pulling || s.queue.length)
      return null;
    const reader = new ReadableStreamDefaultReader(stream);
    s.disturbed = true;
    return {
      source: native.source,
      proxy() {
        closeStream(s);
        return nativeStream(native.source, native.create);
      },
      finish(error) {
        if (error === undefined) closeStream(s);
        else fail(s, error);
        release(state(readers, reader));
      },
    };
  }
  function tryTakePreparedNativeStream(stream, consume) {
    const native = nativeSources.get(stream);
    if (!native || !(native.source.prepared > 0)) return false;
    const s = state(streams, stream);
    if (s.reader || s.disturbed || s.phase !== "readable" || s.pulling || s.queue.length)
      return false;
    if (!consume(native.source)) return false;
    s.disturbed = true;
    closeStream(s);
    return true;
  }
  return {
    ReadableStream,
    ReadableByteStreamController,
    ReadableStreamDefaultController,
    ReadableStreamDefaultReader,
    ReadableStreamBYOBReader,
    ReadableStreamBYOBRequest,
    ReadableStreamPrototype: ReadableStream.prototype,
    nativeStream,
    claimNativeStream,
    tryTakePreparedNativeStream,
    readableState: (stream) => state(streams, stream),
    readableStreamTee: tee,
    readableStreamCollectIntoUint8Array: collect,
    readableStreamClose: (stream) => closeStream(state(streams, stream)),
    isReadableStreamDisturbed: (stream) => !!state(streams, stream).disturbed,
    readableStreamDisturb: (stream) => {
      state(streams, stream).disturbed = true;
    },
    errorReadableStream: (stream, e) => fail(state(streams, stream), e),
    readableStreamThrowIfErrored: (stream) => {
      const s = state(streams, stream);
      if (s.phase === "errored") throw s.reason;
    },
    createReadableStream: (start, pull, cancel, highWaterMark = 1, size = undefined) =>
      new ReadableStream({ start, pull, cancel }, { highWaterMark, size }),
  };
})();
