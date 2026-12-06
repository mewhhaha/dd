// dd's worker globals over the web layer. Runs once while the bootstrap
// snapshot is built, with the bootstrap object as `__bootstrap`. What it
// defines on globalThis is the worker-visible platform; what it puts on
// `__bootstrap.dd` stays private to the runtime.
//
// Everything here runs on primordials, the web classes as init.js captured
// them and their prototype methods from `dd.webPrimordials`, so worker code
// that replaces globals or built-in methods cannot change how timers, the
// frozen clock, base64, async context or the cache behave.
const { core, dd, primordials } = __bootstrap;

const {
  ArrayFrom,
  Boolean,
  Date,
  DateNow,
  DatePrototypeToString,
  Error,
  FunctionPrototypeBind,
  MapPrototypeForEach,
  MathFloor,
  MathMin,
  Number,
  NumberIsFinite,
  ObjectCreate,
  ObjectDefineProperty,
  ObjectFreeze,
  ObjectKeys,
  ObjectPrototypeIsPrototypeOf,
  PromisePrototypeThen,
  PromiseReject,
  PromiseResolve,
  Proxy,
  ReflectApply,
  ReflectConstruct,
  SafeMap,
  String,
  StringPrototypeIndexOf,
  StringPrototypeSlice,
  StringPrototypeTrim,
  Symbol,
  TypeError,
  Uint8Array,
  globalThis,
} = primordials;

// V8's own console, which V8 installs in every context (the snapshot's
// included), taken before dd's replaces it. Only DevTools sees its calls.
const inspectorConsole = globalThis.console;

const {
  AbortController,
  AbortSignal,
  Blob,
  ByteLengthQueuingStrategy,
  CloseEvent,
  CountQueuingStrategy,
  CustomEvent,
  DOMException,
  ErrorEvent,
  Event,
  EventTarget,
  File,
  FormData,
  Headers,
  MessageEvent,
  ProgressEvent,
  PromiseRejectionEvent,
  ReadableByteStreamController,
  ReadableStream,
  ReadableStreamBYOBReader,
  ReadableStreamBYOBRequest,
  ReadableStreamDefaultController,
  ReadableStreamDefaultReader,
  Request,
  Response,
  TextDecoder,
  TextDecoderStream,
  TextEncoder,
  TextEncoderStream,
  TransformStream,
  TransformStreamDefaultController,
  URL,
  URLSearchParams,
  WritableStream,
  WritableStreamDefaultController,
  WritableStreamDefaultWriter,
  fetch,
  performance,
  reportError,
  structuredClone,
} = dd.web;

const {
  AbortSignalPrototypeGetAborted,
  AbortSignalPrototypeGetReason,
  HeadersPrototype,
  RequestPrototype,
  RequestPrototypeGetHeaders,
  RequestPrototypeGetMethod,
  RequestPrototypeGetUrl,
  ResponsePrototype,
  ResponsePrototypeArrayBuffer,
  ResponsePrototypeGetBody,
  ResponsePrototypeGetHeaders,
  ResponsePrototypeGetStatus,
} = dd.webPrimordials;
const {
  cachedPreparedResponse,
  cacheHitResponse,
  tryPeekFastCacheRequest,
  claimNativeStream,
  headerPairs,
  preparedBodyResponse,
  tryTakeStaticResponseBody,
} = dd;
const {
  op_base64_atob,
  op_base64_btoa,
  op_cache_delete,
  op_cache_match,
  op_cache_match_hot,
  op_cache_put,
  op_cache_revalidate,
  op_call_console,
  op_console_write,
  op_console_table,
  op_http_body_drop,
  op_http_body_from_native,
  op_http_body_store,
  op_http_body_store_text,
  op_http_headers_store,
  op_http_headers_take,
  op_request_body_close,
  op_time_now,
  op_time_take_frozen,
  op_time_sleep,
} = core.ops;

// The records and option dictionaries the runtime builds per call, here and
// in the execute-worker bundle, which takes RECORD, `record` and the shared
// constructors from dd. Each constructor's prototype is RECORD, an empty
// object with a null prototype, so nothing worker code adds to
// Object.prototype reads through into them. A `{ __proto__: null }` literal
// would do the same, but V8 builds those as dictionary-mode objects, several
// times slower to create and to read. One constructor per kind of record
// gives every record of that kind one shape.
const RECORD = ObjectFreeze(ObjectCreate(null));
const record = (constructor) => {
  constructor.prototype = RECORD;
  return constructor;
};
const TimerState = record(function TimerState(delay, repeat) {
  this.canceled = false;
  this.delay = delay;
  this.repeat = repeat;
});
const CachedResponseParts = record(function CachedResponseParts(bodyHandle, headers, status) {
  this.bodyHandle = bodyHandle;
  this.headers = headers;
  this.status = status;
});
// The init dictionary of the Responses the runtime makes. An undefined
// member reads as absent.
const ResponseInit = record(function ResponseInit(status, statusText) {
  this.status = status;
  this.statusText = statusText;
});

const define = (name, value, enumerable = false) => {
  ObjectDefineProperty(globalThis, name, {
    __proto__: null,
    value,
    enumerable,
    configurable: true,
    writable: true,
  });
};

const defineLazy = (name, load) => {
  ObjectDefineProperty(globalThis, name, {
    __proto__: null,
    get() {
      const value = load();
      define(name, value);
      return value;
    },
    set(value) {
      define(name, value);
    },
    enumerable: false,
    configurable: true,
  });
};

const requireRuntimeFunction = (name, value) => {
  if (typeof value !== "function") {
    throw new Error(`dd bootstrap is missing the web class ${name}`);
  }
  return value;
};

const RuntimeHeaders = requireRuntimeFunction("Headers", Headers);
const RuntimeResponse = requireRuntimeFunction("Response", Response);
const RuntimeFormData = requireRuntimeFunction("FormData", FormData);
const RuntimeRequest = requireRuntimeFunction("Request", Request);
const RuntimeURL = requireRuntimeFunction("URL", URL);
const RuntimeURLSearchParams = requireRuntimeFunction("URLSearchParams", URLSearchParams);
const RuntimeBlob = requireRuntimeFunction("Blob", Blob);
const RuntimeFile = requireRuntimeFunction("File", File);
const RuntimeReadableStream = requireRuntimeFunction("ReadableStream", ReadableStream);
const RuntimeWritableStream = requireRuntimeFunction("WritableStream", WritableStream);
const RuntimeTransformStream = requireRuntimeFunction("TransformStream", TransformStream);

let frozenNowMs = DateNow();
let frozenPerfMs = 0;
let frozenClockPending = false;
const takeFrozenTime = op_time_take_frozen.fast;

function markFrozenClockPending() {
  frozenClockPending = true;
}

function pullFrozenClock() {
  const time = takeFrozenTime();
  frozenClockPending = false;
  if (time[0] >= 0) setFrozenTime(time[0], time[1]);
}

let initProbeActive = false;
let initProbeTainted = false;

function frozenDateNow() {
  if (initProbeActive) initProbeTainted = true;
  if (frozenClockPending) pullFrozenClock();
  return frozenNowMs;
}

function frozenPerformanceNow() {
  if (initProbeActive) initProbeTainted = true;
  if (frozenClockPending) pullFrozenClock();
  return frozenPerfMs;
}

function ensureAbortGlobals() {
  define("AbortSignal", AbortSignal);
  define("AbortController", AbortController);
}

function setRequestStartTime(nowMs, perfMs) {
  frozenClockPending = false;
  setFrozenTime(nowMs, perfMs);
}

function setFrozenTime(nowMs, perfMs) {
  if (frozenClockPending) pullFrozenClock();
  frozenClockPending = false;
  // Both the host and the request bootstrap call this at every I/O boundary.
  if (perfMs === undefined) perfMs = nowMs;
  const nextNowMs = typeof nowMs === "number" ? nowMs : Number(nowMs);
  if (nextNowMs > -Infinity && nextNowMs < Infinity) {
    frozenNowMs = nextNowMs;
  }
  const nextPerfMs = typeof perfMs === "number" ? perfMs : Number(perfMs);
  // The monotonic clock starts at positive zero and only advances.
  if (nextPerfMs > frozenPerfMs && nextPerfMs < Infinity) {
    frozenPerfMs = nextPerfMs;
  }
}

ObjectDefineProperty(setFrozenTime, "length", { __proto__: null, value: 1 });

// Workers see the clock frozen between I/O boundaries through Date.now and
// performance.now. The runtime reads the same clock through dd.frozenPerfNow,
// never through those globals. performance.now counts from the process's
// monotonic start, so the time origin is the wall time at that start, which
// keeps timeOrigin + now() equal to Date.now() as the clock moves.
function ensureFrozenTimeGlobals() {
  Date.now = frozenDateNow;
  const FrozenDate = new Proxy(Date, {
    __proto__: null,
    construct(target, args, newTarget) {
      return ReflectConstruct(target, args.length === 0 ? [frozenDateNow()] : args, newTarget);
    },
    apply() {
      return DatePrototypeToString(new Date(frozenDateNow()));
    },
  });
  ObjectDefineProperty(Date.prototype, "constructor", { __proto__: null, value: FrozenDate });
  define("Date", FrozenDate);

  if (globalThis.performance === undefined) {
    define("performance", performance);
  }
  globalThis.performance.now = frozenPerformanceNow;
  ObjectDefineProperty(globalThis.performance, "timeOrigin", {
    __proto__: null,
    get: () => frozenDateNow() - frozenPerfMs,
    enumerable: true,
    configurable: true,
  });
}

// Moves the frozen clock to the host's, as op_time_now reads it at
// an I/O boundary. The execute-worker bundle syncs through these too.
function applyTimeBoundary(boundary) {
  setFrozenTime(boundary.now_ms, boundary.perf_ms);
}

function advanceFrozenTimeBoundary() {
  applyTimeBoundary(op_time_now());
}

function syncFrozenTimeBoundary() {
  if (frozenClockPending) pullFrozenClock();
  else advanceFrozenTimeBoundary();
}

function ensureTimerGlobals() {
  let nextTimerId = 1;
  const timers = new SafeMap();

  const clampDelay = (value) => {
    // At least 1 ms, as in Node: a 0 delay would run the callback as a
    // microtask, ahead of work already queued, and setInterval(fn, 0) would
    // never let the event loop turn.
    const parsed = Number(value);
    if (!NumberIsFinite(parsed) || parsed < 1) {
      return 1;
    }
    return MathFloor(parsed);
  };

  const runCallback = (callback, args) => {
    try {
      ReflectApply(callback, undefined, args);
    } catch (error) {
      PromisePrototypeThen(PromiseResolve(), () => {
        throw error;
      });
    }
  };

  const sleepWithBoundarySync = async (delayMs) => {
    let remaining = delayMs;
    while (remaining > 0) {
      const step = MathMin(remaining, 0x7fffffff);
      await op_time_sleep(step);
      await advanceFrozenTimeBoundary();
      remaining -= step;
    }
  };

  const schedule = (callback, delay, args, repeat) => {
    if (initProbeActive) initProbeTainted = true;
    if (typeof callback !== "function") {
      throw new TypeError("Timer callback must be a function");
    }
    const id = nextTimerId++;
    const state = new TimerState(clampDelay(delay), Boolean(repeat));
    timers.set(id, state);

    (async () => {
      while (!state.canceled) {
        await sleepWithBoundarySync(state.delay);
        if (state.canceled) {
          break;
        }
        runCallback(callback, args);
        if (!state.repeat) {
          timers.delete(id);
          break;
        }
      }
    })();

    return id;
  };

  const cancel = (id) => {
    const key = Number(id);
    const state = timers.get(key);
    if (!state) {
      return;
    }
    state.canceled = true;
    timers.delete(key);
  };

  define("setTimeout", (callback, delay = 0, ...args) => schedule(callback, delay, args, false));
  define("clearTimeout", (id) => cancel(id));
  define(
    "setInterval",
    (callback, delay = 0, ...args) => schedule(callback, delay, args, true),
  );
  define("clearInterval", (id) => cancel(id));
  // The runtime's own timeouts, on the same clock as the worker's.
  dd.setTimeout = (callback, delay) => schedule(callback, delay, [], false);
  dd.clearTimeout = cancel;
}

function ensureEncodingGlobals() {
  define("TextEncoder", TextEncoder);
  define("TextDecoder", TextDecoder);
  define("TextEncoderStream", TextEncoderStream);
  define("TextDecoderStream", TextDecoderStream);

  // HTML's forgiving base64 (the encoding ops implement it). Both throw an
  // InvalidCharacterError DOMException for input they cannot take.
  const { DOMString } = core.loadExtScript("ext:web/idl.js").converters;
  define("btoa", function btoa(data) {
    if (arguments.length === 0) {
      throw new TypeError("btoa requires 1 argument");
    }
    return op_base64_btoa(DOMString(data));
  });
  define("atob", function atob(data) {
    if (arguments.length === 0) {
      throw new TypeError("atob requires 1 argument");
    }
    return op_base64_atob(DOMString(data));
  });
}

function ensureStructuredCloneGlobal() {
  define("structuredClone", structuredClone);
}

// The request a continuation belongs to, and the stores of AsyncLocalStorage
// instances, ride V8's continuation-preserved data. Workers get only the
// AsyncLocalStorage half, as __dd_async_context, which dd-vite's
// node:async_hooks shim builds on; the request half is the runtime's.
function ensureAsyncContextGlobal() {
  const asyncContextFrame = Symbol("dd.asyncContextFrame");
  const getAsyncContext = core.asyncContextAccessor ?? core.getAsyncContext;
  const writeAsyncContext = core.asyncContextAccessor ?? core.setAsyncContext;
  const setAsyncContext = (value) => writeAsyncContext(value ?? null);
  // A frame's map is never changed once the frame is current: each change
  // goes into a copy, in a new frame, so frames that only swap the request
  // store share their parent's map.
  const AsyncContextFrame = record(function AsyncContextFrame(requestStore, asyncLocalStores) {
    this[asyncContextFrame] = true;
    this.requestStore = requestStore;
    this.asyncLocalStores = asyncLocalStores;
  });
  const noAsyncLocalStores = new SafeMap();
  const emptyFrame = new AsyncContextFrame(null, noAsyncLocalStores);
  const frameFor = (context) => {
    if (context == null) return emptyFrame;
    return context[asyncContextFrame] === true
      ? context
      : new AsyncContextFrame(context, noAsyncLocalStores);
  };
  const derivedFrame = (context) => {
    const frame = frameFor(context);
    const asyncLocalStores = new SafeMap();
    MapPrototypeForEach(frame.asyncLocalStores, (store, storage) => {
      asyncLocalStores.set(storage, store);
    });
    return new AsyncContextFrame(frame.requestStore, asyncLocalStores);
  };
  const withRequestStore = (context, store) =>
    new AsyncContextFrame(store ?? null, frameFor(context).asyncLocalStores);
  const enterRequest = (store) => {
    const previous = getAsyncContext() ?? null;
    setAsyncContext(withRequestStore(previous, store));
    return previous;
  };

  const asyncContext = {
    __proto__: null,
    getStore() {
      const current = getAsyncContext();
      if (current == null) return null;
      return current[asyncContextFrame] === true ? current.requestStore : current;
    },
    enterWith(store) {
      setAsyncContext(withRequestStore(getAsyncContext(), store));
      return store ?? null;
    },
    // Only the worker entry supplies its own private, null-prototype request
    // record. A dispatch with no inherited frame has no async-local stores.
    enterWorkerRequest(store) {
      const previous = getAsyncContext() ?? null;
      writeAsyncContext(previous === null ? store : withRequestStore(previous, store));
      return previous;
    },
    // enterWorkerRequest always supplies a non-nullish store or explicit null.
    restoreRequest: writeAsyncContext,
    run(store, callback, ...args) {
      if (typeof callback !== "function") {
        throw new TypeError("asyncContext.run(store, callback) requires a function");
      }
      const previous = enterRequest(store);
      try {
        return ReflectApply(callback, undefined, args);
      } finally {
        setAsyncContext(previous);
      }
    },
    getAsyncLocalStore(storage) {
      const current = getAsyncContext();
      return current != null && current[asyncContextFrame] === true
        ? current.asyncLocalStores.get(storage)
        : undefined;
    },
    enterWithAsyncLocalStore(storage, store) {
      const frame = derivedFrame(getAsyncContext());
      frame.asyncLocalStores.set(storage, store);
      setAsyncContext(frame);
    },
    runWithAsyncLocalStore(storage, store, callback, ...args) {
      if (typeof callback !== "function") {
        throw new TypeError("AsyncLocalStorage.run(store, callback) requires a function");
      }
      const previous = getAsyncContext() ?? null;
      const frame = derivedFrame(previous);
      frame.asyncLocalStores.set(storage, store);
      setAsyncContext(frame);
      try {
        return ReflectApply(callback, undefined, args);
      } finally {
        setAsyncContext(previous);
      }
    },
    disableAsyncLocalStore(storage) {
      const frame = derivedFrame(getAsyncContext());
      frame.asyncLocalStores.delete(storage);
      setAsyncContext(frame);
    },
  };
  dd.asyncContext = asyncContext;
  define("__dd_async_context", ObjectFreeze({
    getAsyncLocalStore: asyncContext.getAsyncLocalStore,
    enterWithAsyncLocalStore: asyncContext.enterWithAsyncLocalStore,
    runWithAsyncLocalStore: asyncContext.runWithAsyncLocalStore,
    disableAsyncLocalStore: asyncContext.disableAsyncLocalStore,
  }));
}

// The guest inspects console arguments and Rust formats them as one line,
// tagged with the request it ran under (dd.runtimeRequestId, which the
// execute-worker bundle installs); console.time reads the same frozen
// clock as performance.now. Each method is op_call_console bound to V8's
// method of the same name and dd's: while a DevTools session is attached it
// hands the call to V8's console too, so DevTools shows inspectable values
// at the caller's location (the native op adds no stack frame). The runtime
// logs its own warnings through the console as created, whatever worker code
// does to the global.
function ensureConsoleGlobal() {
  const { createConsole } = core.loadExtScript("ext:web/console.js");
  const console = createConsole(
    (level, message, indent) => op_console_write(level, message, indent, dd.runtimeRequestId()),
    frozenPerformanceNow,
    (table, indent) => op_console_table(table, indent, dd.runtimeRequestId()),
  );
  if (inspectorConsole !== null && typeof inspectorConsole === "object") {
    const names = ObjectKeys(console);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      const inspectorMethod = inspectorConsole[name];
      if (typeof inspectorMethod !== "function") {
        continue;
      }
      const method = FunctionPrototypeBind(
        op_call_console,
        console,
        inspectorMethod,
        console[name],
      );
      ObjectDefineProperty(method, "name", { __proto__: null, value: name, configurable: true });
      console[name] = method;
    }
  }
  define("console", console);
  dd.consoleWarn = console.warn;
}

function ensureCryptoGlobals() {
  defineLazy("Crypto", () => dd.web.Crypto);
  defineLazy("CryptoKey", () => dd.web.CryptoKey);
  defineLazy("SubtleCrypto", () => dd.web.SubtleCrypto);
  ObjectDefineProperty(globalThis, "crypto", {
    __proto__: null,
    get() {
      return dd.web.crypto;
    },
    enumerable: false,
    configurable: true,
  });
}

const toRequest = (request) => ObjectPrototypeIsPrototypeOf(RequestPrototype, request)
  ? request
  : new RuntimeRequest(request);

// The status, header pairs and body handle of what cache.put was given: a
// Response (forwarding untouched native streams straight into Rust), or an
// object shaped like one, read through its own methods.
async function cachedResponseParts(response) {
  if (ObjectPrototypeIsPrototypeOf(ResponsePrototype, response)) {
    const status = ResponsePrototypeGetStatus(response);
    const headers = headerPairs(ResponsePrototypeGetHeaders(response));
    const staticBody = tryTakeStaticResponseBody(response);
    if (staticBody !== undefined) {
      const bodyHandle = staticBody === null
        ? 0
        : typeof staticBody === "string"
        ? op_http_body_store_text(staticBody)
        : op_http_body_store(staticBody);
      return new CachedResponseParts(bodyHandle, headers, status);
    }
    const body = ResponsePrototypeGetBody(response);
    const claim = body !== null
      ? claimNativeStream(
        body,
        (source) =>
          source.prepared > 0
          || source.blob !== undefined
          || source.response > 0
          || source.incoming > 0,
      )
      : null;
    if (claim) {
      const source = claim.source;
      try {
        let bodyHandle;
        if (source.prepared > 0) {
          bodyHandle = source.take();
        } else if (source.blob !== undefined) {
          bodyHandle = await op_http_body_from_native({ __proto__: null, blob: source.blob });
        } else if (source.response > 0) {
          if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) {
            throw AbortSignalPrototypeGetReason(source.signal);
          }
          bodyHandle = await op_http_body_from_native({ __proto__: null, response: source.response });
        } else {
          bodyHandle = await op_http_body_from_native({ __proto__: null, incoming: source.incoming });
        }
        claim.finish();
        return new CachedResponseParts(bodyHandle, headers, status);
      } catch (error) {
        if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) {
          error = AbortSignalPrototypeGetReason(source.signal);
        }
        claim.finish(error);
        throw error;
      } finally {
        if (typeof source.finish === "function") source.finish();
        if (source.incoming > 0) op_request_body_close(source.incoming);
      }
    }
    return new CachedResponseParts(
      op_http_body_store(new Uint8Array(await ResponsePrototypeArrayBuffer(response))),
      headers,
      status,
    );
  }
  if (typeof response?.arrayBuffer !== "function") {
    throw new TypeError("cache.put expects a Response");
  }
  const status = Number(response.status ?? 200);
  const rawHeaders = response.headers;
  const headers = ObjectPrototypeIsPrototypeOf(HeadersPrototype, rawHeaders)
    ? headerPairs(rawHeaders)
    : headerPairs(new RuntimeHeaders(ArrayFrom(rawHeaders.entries())));
  const bytes = new Uint8Array(await response.arrayBuffer());
  return new CachedResponseParts(op_http_body_store(bytes), headers, status);
}

function buildHotCacheResponse(encoded, cacheName, method, url, requestHeaders) {
  const colon = StringPrototypeIndexOf(encoded, ":", 1);
  const c1 = StringPrototypeIndexOf(encoded, ",", 1);
  const c2 = StringPrototypeIndexOf(encoded, ",", c1 + 1);
  const c3 = StringPrototypeIndexOf(encoded, ",", c2 + 1);
  const c4 = StringPrototypeIndexOf(encoded, ",", c3 + 1);
  const status = Number(StringPrototypeSlice(encoded, 1, c1));
  const bodyHandle = Number(StringPrototypeSlice(encoded, c1 + 1, c2));
  const shouldRevalidate = StringPrototypeSlice(encoded, c2 + 1, c3) === "1";
  const nowMs = Number(StringPrototypeSlice(encoded, c3 + 1, c4));
  const perfMs = Number(StringPrototypeSlice(encoded, c4 + 1, colon));
  setFrozenTime(nowMs, perfMs);
  if (shouldRevalidate) {
    let handle = 0;
    try {
      handle = requestHeaders && requestHeaders.length > 0 ? op_http_headers_store(requestHeaders) : 0;
      op_cache_revalidate(cacheName, method, url, handle);
      advanceFrozenTimeBoundary();
    } catch (error) {
      if (handle) op_http_headers_take(handle);
      if (bodyHandle > 0) op_http_body_drop(bodyHandle);
      throw error;
    }
  }
  const flatHeaders = StringPrototypeSlice(encoded, colon + 1);
  return cachedPreparedResponse(status, flatHeaders, bodyHandle, method === "HEAD");
}

const matchHotCache = op_cache_match_hot.fast;

class Cache {
  constructor(name = "default") {
    this.name = String(name || "default");
  }

  match(request, _options = undefined) {
    const bypass = dd.cacheBypassStale() ? 1 : 0;
    const isString = typeof request === "string";
    const peek = isString ? undefined : tryPeekFastCacheRequest(request);
    if (isString || peek !== undefined) {
      const method = isString ? "GET" : peek.method;
      const url = isString ? request : peek.url;
      try {
        const handle = matchHotCache(this.name, method, url, 0, bypass);
        if (handle > 0) {
          markFrozenClockPending();
          return PromiseResolve(cacheHitResponse(handle));
        }
      } catch (error) {
        return PromiseReject(error);
      }
    }
    return this.#matchSlow(request, bypass);
  }

  async #matchSlow(request, bypass) {
    const normalizedRequest = toRequest(request);
    const method = RequestPrototypeGetMethod(normalizedRequest);
    const url = RequestPrototypeGetUrl(normalizedRequest);
    const requestHeaders = headerPairs(RequestPrototypeGetHeaders(normalizedRequest));
    const inputHandle = requestHeaders.length > 0 ? op_http_headers_store(requestHeaders) : 0;
    const hot = op_cache_match_hot(this.name, method, url, inputHandle, bypass);
    if (hot.length > 0) {
      if (hot[0] === "N") {
        const comma = StringPrototypeIndexOf(hot, ",", 1);
        setFrozenTime(
          Number(StringPrototypeSlice(hot, 1, comma)),
          Number(StringPrototypeSlice(hot, comma + 1)),
        );
        return undefined;
      }
      if (hot[0] === "H") {
        return buildHotCacheResponse(hot, this.name, method, url, requestHeaders);
      }
    }
    let result;
    try {
      result = await op_cache_match(this.name, method, url, inputHandle, bypass);
    } catch (error) {
      if (inputHandle) op_http_headers_take(inputHandle);
      throw error;
    } finally {
      advanceFrozenTimeBoundary();
    }

    if (result === null) {
      return undefined;
    }

    if (result.should_revalidate === true) {
      let handle = 0;
      try {
        handle = requestHeaders.length > 0 ? op_http_headers_store(requestHeaders) : 0;
        op_cache_revalidate(this.name, method, url, handle);
        advanceFrozenTimeBoundary();
      } catch (error) {
        if (handle) op_http_headers_take(handle);
        op_http_headers_take(result.headers_handle);
        op_http_body_drop(result.body_handle);
        throw error;
      }
    }

    const headers = op_http_headers_take(Number(result.headers_handle ?? 0));
    return preparedBodyResponse(
      Number(result.status ?? 200),
      headers,
      Number(result.body_handle ?? 0),
      method === "HEAD",
    );
  }

  async put(request, response) {
    const normalizedRequest = toRequest(request);
    const parts = await cachedResponseParts(response);
    const bodyHandle = parts.bodyHandle;
    let requestHeadersHandle = 0;
    let responseHeadersHandle = 0;
    try {
      requestHeadersHandle = op_http_headers_store(
        headerPairs(RequestPrototypeGetHeaders(normalizedRequest)),
      );
      responseHeadersHandle = op_http_headers_store(parts.headers);
      await op_cache_put(
        this.name,
        RequestPrototypeGetMethod(normalizedRequest),
        RequestPrototypeGetUrl(normalizedRequest),
        requestHeadersHandle,
        Number(parts.status ?? 200),
        responseHeadersHandle,
        bodyHandle,
      );
    } catch (error) {
      if (bodyHandle) op_http_body_drop(bodyHandle);
      if (requestHeadersHandle) op_http_headers_take(requestHeadersHandle);
      if (responseHeadersHandle) op_http_headers_take(responseHeadersHandle);
      throw error;
    } finally {
      advanceFrozenTimeBoundary();
    }
  }

  async delete(request, _options = undefined) {
    const normalizedRequest = toRequest(request);
    const inputHandle = op_http_headers_store(headerPairs(RequestPrototypeGetHeaders(normalizedRequest)));
    try {
      return await op_cache_delete(
        this.name,
        RequestPrototypeGetMethod(normalizedRequest),
        RequestPrototypeGetUrl(normalizedRequest),
        inputHandle,
      );
    } catch (error) {
      if (inputHandle) op_http_headers_take(inputHandle);
      throw error;
    } finally {
      advanceFrozenTimeBoundary();
    }
  }
}

class CacheStorage {
  #named = new SafeMap();

  constructor() {
    this.default = new Cache("default");
    this.#named.set("default", this.default);
  }

  async open(name) {
    const normalized = StringPrototypeTrim(String(name ?? ""));
    if (!normalized) {
      throw new TypeError("caches.open(name) requires a non-empty cache name");
    }
    const existing = this.#named.get(normalized);
    if (existing) {
      return existing;
    }
    const cache = new Cache(normalized);
    this.#named.set(normalized, cache);
    return cache;
  }
}

// The global scope names itself `self`, as a service worker's and a
// Cloudflare Worker's does.
define("self", globalThis);
ensureAbortGlobals();
ensureFrozenTimeGlobals();
ensureTimerGlobals();
ensureEncodingGlobals();
ensureStructuredCloneGlobal();
ensureAsyncContextGlobal();
ensureCryptoGlobals();
ensureConsoleGlobal();
define("DOMException", DOMException);
define("Event", Event);
define("EventTarget", EventTarget);
define("CustomEvent", CustomEvent);
define("ErrorEvent", ErrorEvent);
define("MessageEvent", MessageEvent);
define("ProgressEvent", ProgressEvent);
define("PromiseRejectionEvent", PromiseRejectionEvent);
define("CloseEvent", CloseEvent);
define("reportError", reportError);
define("Headers", RuntimeHeaders);
define("Request", RuntimeRequest);
define("Response", RuntimeResponse);
define("URL", RuntimeURL);
define("URLSearchParams", RuntimeURLSearchParams);
defineLazy("URLPattern", () => dd.web.URLPattern);
define("Blob", RuntimeBlob);
define("File", RuntimeFile);
define("FormData", RuntimeFormData);
define("WritableStream", RuntimeWritableStream);
define("TransformStream", RuntimeTransformStream);
define("Cache", Cache);
define("CacheStorage", CacheStorage);
define("ReadableStream", RuntimeReadableStream);
define("ReadableStreamDefaultReader", ReadableStreamDefaultReader);
define("ReadableStreamBYOBReader", ReadableStreamBYOBReader);
define("ReadableStreamBYOBRequest", ReadableStreamBYOBRequest);
define("ReadableStreamDefaultController", ReadableStreamDefaultController);
define("ReadableByteStreamController", ReadableByteStreamController);
define("WritableStreamDefaultWriter", WritableStreamDefaultWriter);
define("WritableStreamDefaultController", WritableStreamDefaultController);
define("TransformStreamDefaultController", TransformStreamDefaultController);
define("ByteLengthQueuingStrategy", ByteLengthQueuingStrategy);
define("CountQueuingStrategy", CountQueuingStrategy);
define("fetch", fetch);
define("caches", new CacheStorage());
const mathObj = globalThis.Math;
const origMathRandom = mathObj.random;
const probedMathRandom = function random() {
  initProbeTainted = true;
  return ReflectApply(origMathRandom, this, []);
};
dd.beginInitProbe = () => {
  initProbeTainted = false;
  initProbeActive = true;
  if (mathObj.random === origMathRandom) {
    mathObj.random = probedMathRandom;
  }
};
dd.endInitProbe = () => {
  initProbeActive = false;
  if (mathObj.random === probedMathRandom) {
    mathObj.random = origMathRandom;
  }
  const tainted = initProbeTainted;
  initProbeTainted = false;
  return tainted ? "1" : "0";
};
dd.setTime = setFrozenTime;
dd.setRequestStartTime = setRequestStartTime;
dd.frozenPerfNow = frozenPerformanceNow;
dd.markFrozenClockPending = markFrozenClockPending;
dd.syncTimeBoundary = advanceFrozenTimeBoundary;
dd.syncTimeBoundaryNow = syncFrozenTimeBoundary;
dd.RECORD = RECORD;
dd.record = record;
dd.ResponseInit = ResponseInit;
