// The execute-worker bundle: the units in units.txt, concatenated by
// build.rs. It runs once while the bootstrap snapshot is built, as the body
// of a function whose parameter `__bootstrap` is the runtime's bootstrap
// object, and leaves its entrypoints on `__bootstrap.dd`, which only the
// host reaches.
//
// Each unit defines its helpers once, at the top level of the bundle; a unit
// may use what the units before it define, and any unit's helpers once a
// request runs. Per-request state lives in the request's RequestContext,
// which asyncContext carries through everything the request does, so
// helpers read it from there (currentRequestContext) or take what they need
// as arguments. dd.executeWorkerHandle (bindings.js) is the only per-request
// entrypoint: it builds the request's context and runs the worker under it.
//
// Worker code runs in this same context, so the bundle reads nothing worker
// code can change after startup. Built-ins come from primordials, web
// classes from dd.web and their methods from dd.webPrimordials, ops from
// core.ops, and the clock, timers, console and record constructors from what
// bootstrap.js left on dd, all captured below while the snapshot is built
// (an op function survives into every runtime restored from the snapshot);
// scripts/check-worker-js.mjs rejects any global the bundle names. Index
// loops and SafeArrayIterator stand in for spread, for...of and array
// destructuring; header lists go into Requests and Responses through
// appendHeaderPairs; the records and option dictionaries the bundle builds
// never reach Object.prototype (see RECORD in bootstrap.js). Promises are
// awaited, never returned from an async function or a `then` callback,
// since resolving one promise with another looks up the replaceable
// Promise.prototype.then.
//
// What stays open, by the nature of sharing a context with worker code:
// - Species. `then` and `await` on a native promise read its `constructor`;
//   a worker that replaces Promise.prototype.constructor (or
//   Promise[Symbol.species]) along with Promise.prototype.then has them call
//   its code. The array and typed array methods that copy (map, filter,
//   slice, subarray), which the web layer uses, consult species the same way.
// - Properties added to Object.prototype and Array.prototype. A `then` there
//   makes op results, which are ordinary host-made objects, thenable when an
//   async op settles with them; an index accessor on Array.prototype sees
//   pushes into arrays; a field an op result leaves out reads through to
//   Object.prototype.
// - The web layer keeps some internals as symbol-keyed prototype members
//   that worker code can find and replace (AbortSignal's abort steps; the
//   runtime took Headers' entries getter at startup).
// - Values the worker hands over run its code when read: getters and proxy
//   traps on its objects, the thenables it returns or passes to waitUntil,
//   and the iterables and init dictionaries it passes to fetch.
"use strict";
const { core, dd, primordials } = __bootstrap;
const {
  ArrayBufferIsView,
  ArrayFrom,
  ArrayIsArray,
  ArrayPrototypePush,
  ArrayPrototypeSort,
  DataViewPrototypeGetBuffer,
  DataViewPrototypeGetByteLength,
  DataViewPrototypeGetByteOffset,
  Error,
  ErrorPrototype,
  FunctionPrototypeToString,
  JSONStringify,
  Map,
  MapPrototypeGet,
  MapPrototypeSet,
  MathMax,
  MathMin,
  MathTrunc,
  Number,
  NumberIsFinite,
  NumberIsInteger,
  ObjectCreate,
  ObjectDefineProperty,
  ObjectEntries,
  ObjectFreeze,
  ObjectGetPrototypeOf,
  ObjectHasOwn,
  ObjectKeys,
  ObjectPrototype,
  ObjectPrototypeIsPrototypeOf,
  Promise,
  PromisePrototypeCatch,
  PromisePrototypeThen,
  PromiseReject,
  PromiseResolve,
  ReflectApply,
  SafeArrayIterator,
  SafeMap,
  SafeMapIterator,
  SafePromiseAllSettled,
  SafeSet,
  SafeSetIterator,
  SafeWeakMap,
  SafeWeakSet,
  Set,
  SetPrototypeAdd,
  String,
  StringPrototypeCharCodeAt,
  StringPrototypeIndexOf,
  StringPrototypeLocaleCompare,
  StringPrototypeSlice,
  StringPrototypeToLowerCase,
  StringPrototypeStartsWith,
  StringPrototypeToUpperCase,
  StringPrototypeToWellFormed,
  StringPrototypeTrim,
  Symbol,
  TypeError,
  TypedArrayPrototypeGetBuffer,
  TypedArrayPrototypeGetByteLength,
  TypedArrayPrototypeGetByteOffset,
  TypedArrayPrototypeGetLength,
  TypedArrayPrototypeGetSymbolToStringTag,
  TypedArrayPrototypeSet,
  Uint8Array,
  globalThis,
} = primordials;
const { AbortController, Headers, ReadableStream, Request, Response, URL } = dd.web;
const {
  AbortControllerPrototypeAbort,
  AbortControllerPrototypeGetSignal,
  AbortSignalAny,
  AbortSignalPrototypeAddEventListener,
  AbortSignalPrototypeGetAborted,
  AbortSignalPrototypeGetReason,
  AbortSignalPrototypeRemoveEventListener,
  HeadersPrototype,
  HeadersPrototypeGet,
  HeadersPrototypeSet,
  ReadableStreamDefaultControllerPrototypeClose,
  ReadableStreamDefaultControllerPrototypeEnqueue,
  ReadableStreamDefaultReaderPrototypeCancel,
  ReadableStreamDefaultReaderPrototypeRead,
  ReadableStreamDefaultReaderPrototypeReleaseLock,
  ReadableStreamPrototypeCancel,
  ReadableStreamPrototypeGetReader,
  RequestPrototype,
  RequestPrototypeArrayBuffer,
  RequestPrototypeClone,
  RequestPrototypeGetBody,
  RequestPrototypeGetHeaders,
  RequestPrototypeGetMethod,
  RequestPrototypeGetRedirect,
  RequestPrototypeGetSignal,
  RequestPrototypeGetUrl,
  ResponsePrototype,
  ResponsePrototypeArrayBuffer,
  ResponsePrototypeClone,
  ResponsePrototypeGetBody,
  ResponsePrototypeGetHeaders,
  ResponsePrototypeGetStatus,
  ResponsePrototypeGetStatusText,
  URLPrototypeGetHref,

} = dd.webPrimordials;
const {
  RECORD,
  ResponseInit,
  STREAM_PULL_ON_READ,
  appendHeaderPairs,
  asyncContext,
  consoleWarn,
  defaultHtmlResponseHeader,
  defaultJsonResponseHeader,
  defaultTextResponseHeader,
  fromHostRequest,
  peekRequestProjection,
  fromBlobRef,
  takeStaticRequest,
  getDefaultJsonResponseHeaderPairs,
  getDefaultTextResponseHeaderPairs,
  getLastDefaultResponseFlatHeaders,
  getLastDefaultResponseKind,
  getLastDefaultResponseStatus,
  getResponseHeaderPairs,
  getResponseStatus,
  headerPairs,
  hostFetchResponse,
  consumeCachedPreparedResponse,
  createManagedPreparedInnerBody,
  preparedBodyResponse,
  claimNativeStream,
  tryTakePreparedNativeStream,
  nativeStream,
  blobFetchResponse,
  record,
  setTime,
  setRequestStartTime,
  markFrozenClockPending,
  syncTimeBoundary: syncFrozenTime,
  syncTimeBoundaryNow: syncFrozenTimeNow,
  tryPeekCachedPreparedResponse,
  tryTakeDefaultResponseText,
  tryTakeStaticResponseBody,
} = dd;
const {
  op_http_body_store,
  op_http_body_drop,
  op_upload_store,
  op_upload_begin,
  op_upload_append,
  op_upload_finish,
  op_upload_incoming,
  op_upload_response,
  op_blob_take_http_body,
  op_http_body_take,
  op_take_pending_request_body,
  op_http_fetch,
  op_http_headers_store,
  op_http_headers_take,
  op_http_prepare,
  op_http_response_close,
  op_response_forward,
  op_http_redirect,
  op_http_fetch_close,
  op_is_promise,
  op_kv_delete,
  op_kv_get,
  op_kv_get_cached,
  op_kv_list,
  op_kv_put,
  op_kv_put_bytes,
  op_memory_atomic_begin,
  op_memory_atomic_begin_cached,
  op_memory_batch_accept,
  op_memory_batch_apply,
  op_memory_batch_apply_and_close,
  op_memory_batch_begin,
  op_memory_batch_close,
  op_memory_batch_command_result_set,
  op_memory_batch_emit,
  op_memory_batch_finish_readonly_sync,
  op_memory_batch_get,
  op_memory_batch_get_fast,
  op_memory_batch_list,
  op_memory_batch_write,
  op_memory_batch_write_utf8,
  op_memory_bytes_take,
  op_memory_command_begin,
  op_memory_command_close,
  op_memory_lease_acquire,
  op_memory_read_begin,
  op_memory_read_begin_cached,
  op_memory_read_close,
  op_memory_read_get,
  op_memory_read_get_fast,
  op_memory_read_list,
  op_memory_request_scope_close,
  op_memory_socket_close,
  op_memory_socket_list,
  op_register_error_builder,
  op_request_body_close,
  op_request_body_read,
  op_request_context_cancel,
  op_request_context_close,
  op_request_invocation_take,
  op_request_wait_until_finish,
  op_request_wait_until_register,
  op_response_complete,
  op_response_complete_inline,
  op_try_response_complete_stream_inline,
  op_try_response_complete_prepared_inline,
  op_try_response_complete_cache_hit_done,
  op_response_complete_inline_bytes,
  op_response_fail,
  op_response_start,
  op_response_write,
  op_service_binding_abort,
  op_service_binding_fetch,
  op_time_sleep,
  op_worker_deployment_take,
} = core.ops;

const noop = () => undefined;
const ignoreRejection = (promise) => {
  PromisePrototypeCatch(promise, noop);
};
const ONCE = ObjectFreeze({ __proto__: null, once: true });
const FOR_STORAGE = ObjectFreeze({ __proto__: null, forStorage: true });
const EMPTY_BYTES = new Uint8Array(0);
const EMPTY_HEADERS = ObjectFreeze([]);
const DIRECT_METHODS = ObjectFreeze(["GET", "POST", "HEAD", "PUT", "DELETE", "PATCH", "OPTIONS"]);

const isFastCanonicalHttpUrl = (s) => {
  let i;
  if (StringPrototypeStartsWith(s, "https://")) {
    i = 8;
  } else if (StringPrototypeStartsWith(s, "http://")) {
    i = 7;
  } else {
    return false;
  }
  const len = s.length;
  let slash = -1;
  let colon = -1;
  for (; i < len; i++) {
    const ch = StringPrototypeCharCodeAt(s, i);
    if (ch === 47) { // '/'
      slash = i;
      break;
    }
    if (ch === 58) { // ':'
      if (colon >= 0) return false;
      colon = i;
      continue;
    }
    if (colon >= 0) {
      if (ch < 48 || ch > 57) return false;
      continue;
    }
    if (
      (ch >= 97 && ch <= 122) ||
      (ch >= 48 && ch <= 57) ||
      ch === 45 ||
      ch === 46
    ) {
      continue;
    }
    return false;
  }
  if (slash <= (StringPrototypeStartsWith(s, "https://") ? 8 : 7)) return false;
  if (colon >= 0 && colon + 1 === slash) return false;
  for (let j = slash; j < len; j++) {
    const ch = StringPrototypeCharCodeAt(s, j);
    if (ch <= 32 || ch === 35 || ch === 92 || ch >= 127) return false;
    if (ch === 46 && j > slash && StringPrototypeCharCodeAt(s, j - 1) === 47) {
      const next = j + 1 < len ? StringPrototypeCharCodeAt(s, j + 1) : -1;
      if (next === -1 || next === 47 || next === 63) return false;
      if (next === 46) {
        const after = j + 2 < len ? StringPrototypeCharCodeAt(s, j + 2) : -1;
        if (after === -1 || after === 47 || after === 63) return false;
      }
    }
  }
  return true;
};

/** A handle number from an op result or descriptor: a non-negative integer. */
const toHandle = (value) => MathMax(0, MathTrunc(Number(value ?? 0) || 0));

// The records and option dictionaries built per request, from `record` (see
// RECORD in bootstrap.js), so that every request shares one constructor, and
// so one shape, per kind of record.

// The store asyncContext carries for a request. memory.js runs each memory
// call under a copy with its own memory scope. The request's handles here
// are also what dd.abortWorkerRequestHandle releases.
const RequestContext = record(function RequestContext(
  requestId,
  controller,
  requestContextHandle,
  completionHandle,
  memoryRequestScopeHandle,
  requestBodyStreamHandle,
  maxRequestBodyBytes,
  cacheBypassStale,
  method,
  maxResponseBodyBytes,
  streamResponse,
) {
  this.requestId = requestId;
  this.controller = controller;
  this.aborted = false;
  this.abortReason = undefined;
  this.rootContext = this;
  this.waitUntilPromises = null;
  this.inflight = false;
  this.requestContextHandle = requestContextHandle;
  this.completionHandle = completionHandle;
  this.memoryRequestScopeHandle = memoryRequestScopeHandle;
  this.requestBodyStreamHandle = requestBodyStreamHandle;
  this.packedBodyHandle = 0;
  this.maxRequestBodyBytes = maxRequestBodyBytes;
  this.memoryEntry = null;
  this.memoryTxnScope = null;
  this.socketRuntimeProvider = null;
  this.cacheBypassStale = cacheBypassStale;
  this.method = method;
  this.maxResponseBodyBytes = maxResponseBodyBytes;
  this.streamResponse = streamResponse;
});
const requestController = (context) => {
  const root = context.rootContext;
  let controller = root.controller;
  if (controller === null) {
    controller = new AbortController();
    if (root.aborted) {
      AbortControllerPrototypeAbort(controller, root.abortReason);
    }
    root.controller = controller;
  }
  return controller;
};
const requestSignalOf = (context) => AbortControllerPrototypeGetSignal(requestController(context));
const isRequestAborted = (context) => {
  const root = context.rootContext;
  return root.aborted || (
    root.controller !== null
    && AbortSignalPrototypeGetAborted(AbortControllerPrototypeGetSignal(root.controller))
  );
};
const copyRequestContext = (context) => {
  const copy = new RequestContext(
    context.requestId,
    context.controller,
    context.requestContextHandle,
    context.completionHandle,
    context.memoryRequestScopeHandle,
    context.requestBodyStreamHandle,
    context.maxRequestBodyBytes,
    context.cacheBypassStale,
  );
  copy.rootContext = context.rootContext;
  copy.memoryEntry = context.memoryEntry;
  copy.memoryTxnScope = context.memoryTxnScope;
  copy.socketRuntimeProvider = context.socketRuntimeProvider;
  return copy;
};
// What the request's fetch handler settled with, as stored host handles.
const WorkerResult = record(function WorkerResult(status, headersHandle, bodyHandle) {
  this.status = status;
  this.headersHandle = headersHandle;
  this.bodyHandle = bodyHandle;
});
// Init dictionaries for the Requests the runtime makes. An undefined member
// reads as absent.
const RequestInit = record(function RequestInit(method, body, signal) {
  this.method = method;
  this.body = body;
  this.signal = signal;
});
// A worker's fetch, normalized and with its body read.
const NormalizedFetch = record(function NormalizedFetch(method, url, headers, body, signal, redirect) {
  this.method = method;
  this.url = url;
  this.headers = headers;
  this.body = body;
  this.signal = signal;
  this.redirect = redirect;
});
// A memory key's state for the request; storageState is made on first use.
const MemoryEntry = record(function MemoryEntry(binding, memoryKey) {
  this.binding = binding;
  this.memoryKey = memoryKey;
  this.storageState = null;
});
const MemoryStorageState = record(function MemoryStorageState() {
  this.failedError = null;
  this.outputGate = PromiseResolve();
});
const MemoryTxn = record(function MemoryTxn(entry, batchHandle) {
  this.entry = entry;
  this.batchHandle = batchHandle;
  this.callbackActive = false;
  this.mutated = false;
});
const MemoryTxnScope = record(function MemoryTxnScope(binding, memoryKey, state) {
  this.binding = binding;
  this.memoryKey = memoryKey;
  this.state = state;
});
const MemoryCommand = record(function MemoryCommand(handle, hit, value) {
  this.handle = handle;
  this.hit = hit;
  this.value = value;
});
// A stored value as an encoding name and its bytes: "utf8" for strings,
// "v8sc" for structured clones.
const EncodedValue = record(function EncodedValue(encoding, value) {
  this.encoding = encoding;
  this.value = value;
});
const SocketPayload = record(function SocketPayload(kind, value) {
  this.kind = kind;
  this.value = value;
});
const DataProperty = record(function DataProperty(value) {
  this.value = value;
  this.enumerable = true;
  this.writable = true;
  this.configurable = true;
});

/** The current request's context, or null (an error when `required`) outside one. */
const currentRequestContext = (required = true) => {
  const current = asyncContext.getStore();
  if (!current && required) {
    throw new Error("request scope is unavailable");
  }
  return current;
};

const activeRequestContextHandle = (context = currentRequestContext()) => {
  const raw = context.requestContextHandle;
  if (typeof raw === "number" && raw > 0) {
    return raw;
  }
  const handle = toHandle(raw);
  if (handle <= 0) {
    throw new Error("request context handle is unavailable");
  }
  return handle;
};

// What bootstrap.js reads of the current request: the id console lines are
// tagged with and whether the cache should bypass stale entries. Both read
// as empty outside a request.
dd.runtimeRequestId = () => currentRequestContext(false)?.requestId ?? "";
dd.runtimeRequestContextHandle = () => activeRequestContextHandle();
dd.cacheBypassStale = () => currentRequestContext(false)?.cacheBypassStale === true;

const memoryScopedScopeHandle = (entry) => {
  const current = currentRequestContext(false);
  if (current?.memoryEntry === entry) {
    return toHandle(current.memoryRequestScopeHandle);
  }
  return 0;
};

const withMemoryTxnScope = (scope, callback) => {
  const current = currentRequestContext();
  const previousScope = current.memoryTxnScope;
  current.memoryTxnScope = scope;
  try {
    return callback();
  } finally {
    current.memoryTxnScope = previousScope;
  }
};

const currentLocalSocketRuntime = (binding, memoryKey) => {
  const current = currentRequestContext(false);
  if (!current?.memoryEntry) {
    return null;
  }
  if (
    current.memoryEntry.binding !== binding
    || current.memoryEntry.memoryKey !== memoryKey
  ) {
    return null;
  }
  const provider = current.socketRuntimeProvider;
  if (typeof provider !== "function") {
    throw new Error(`memory same-lane socket runtime is unavailable`);
  }
  const runtime = provider();
  if (!runtime || typeof runtime.listOpenHandles !== "function") {
    throw new Error(`memory same-lane socket runtime is unavailable`);
  }
  return runtime;
};

const isUint8Array = (value) => TypedArrayPrototypeGetSymbolToStringTag(value) === "Uint8Array";

/** The bytes an ArrayBuffer view covers, as a Uint8Array over the same memory. */
const viewBytes = (view) => core.isDataView(view)
  ? new Uint8Array(
    DataViewPrototypeGetBuffer(view),
    DataViewPrototypeGetByteOffset(view),
    DataViewPrototypeGetByteLength(view),
  )
  : new Uint8Array(
    TypedArrayPrototypeGetBuffer(view),
    TypedArrayPrototypeGetByteOffset(view),
    TypedArrayPrototypeGetByteLength(view),
  );

/**
 * `value` as bytes: a Uint8Array as is, other buffers and views copied,
 * anything else as its string's UTF-8.
 */
const toBytes = (value) => {
  if (value == null) {
    return new Uint8Array();
  }
  if (isUint8Array(value)) {
    return value;
  }
  if (core.isArrayBuffer(value)) {
    return new Uint8Array(value);
  }
  if (ArrayBufferIsView(value)) {
    return new Uint8Array(viewBytes(value));
  }
  return core.encode(String(value));
};

const byteLength = (bytes) => TypedArrayPrototypeGetByteLength(bytes);

const concatByteChunks = (chunks, totalLength) => {
  if (!ArrayIsArray(chunks) || chunks.length === 0 || totalLength <= 0) {
    return new Uint8Array();
  }
  if (chunks.length === 1 && byteLength(chunks[0]) === totalLength) {
    return chunks[0];
  }
  const output = new Uint8Array(totalLength);
  let offset = 0;
  for (let i = 0; i < chunks.length; i++) {
    TypedArrayPrototypeSet(output, chunks[i], offset);
    offset += byteLength(chunks[i]);
  }
  return output;
};

const isBinaryLike = (value) => core.isArrayBuffer(value) || ArrayBufferIsView(value);

const decodeStoredValue = (encoding, valueHandle, context) => {
  const bytes = op_http_body_take(toHandle(valueHandle));
  if (encoding === "utf8") {
    return core.decode(bytes);
  }
  if (encoding === "v8sc") {
    try {
      return core.deserialize(bytes, FOR_STORAGE);
    } catch (error) {
      throw new Error(`${context} deserialize failed: ${String(error?.message ?? error)}`);
    }
  }
  throw new Error(`${context} unsupported encoding: ${encoding}`);
};

// Each call syncs the frozen clock once its op settles, whether the op
// succeeded or threw (the KV ops name the call and key in their errors). The
// op starts before the `try`, so a call that throws before its op runs, on a
// value that cannot be serialized, leaves the clock alone.
const kvGetSlow = async (bindingName, normalizedKey) => {
  const pending = op_kv_get(bindingName, normalizedKey);
  let value;
  try {
    value = await pending;
  } finally {
    syncFrozenTime();
  }
  return value === null
    ? null
    : value.text !== undefined
      ? value.text
      : decodeStoredValue(value.encoding, value.value_handle, "kv get");
};

const getCachedKvFast = op_kv_get_cached.fast;

const createKvBinding = (bindingName) => ObjectFreeze({
  get(key) {
    let normalizedKey;
    try {
      normalizedKey = typeof key === "string" ? key : String(key);
    } catch (error) {
      return PromiseReject(error);
    }
    let cached;
    try {
      const fast = getCachedKvFast(bindingName, normalizedKey);
      if (fast === undefined) return kvGetSlow(bindingName, normalizedKey);
      if (fast !== false) {
        markFrozenClockPending();
        return PromiseResolve(fast);
      }
      cached = op_kv_get_cached(bindingName, normalizedKey);
    } catch (error) {
      return PromiseReject(error);
    }
    if (cached.length > 0) {
      const tag = cached[0];
      if (tag === "T") {
        const comma = StringPrototypeIndexOf(cached, ",", 1);
        const colon = StringPrototypeIndexOf(cached, ":", comma + 1);
        setTime(
          Number(StringPrototypeSlice(cached, 1, comma)),
          Number(StringPrototypeSlice(cached, comma + 1, colon)),
        );
        return PromiseResolve(StringPrototypeSlice(cached, colon + 1));
      }
      if (tag === "N") {
        const comma = StringPrototypeIndexOf(cached, ",", 1);
        setTime(
          Number(StringPrototypeSlice(cached, 1, comma)),
          Number(StringPrototypeSlice(cached, comma + 1)),
        );
        return PromiseResolve(null);
      }
      if (tag === "H") {
        const comma = StringPrototypeIndexOf(cached, ",", 1);
        const colon1 = StringPrototypeIndexOf(cached, ":", comma + 1);
        const colon2 = StringPrototypeIndexOf(cached, ":", colon1 + 1);
        setTime(
          Number(StringPrototypeSlice(cached, 1, comma)),
          Number(StringPrototypeSlice(cached, comma + 1, colon1)),
        );
        const valueHandle = Number(StringPrototypeSlice(cached, colon1 + 1, colon2));
        const encoding = StringPrototypeSlice(cached, colon2 + 1);
        try {
          return PromiseResolve(decodeStoredValue(encoding, valueHandle, "kv get"));
        } catch (error) {
          return PromiseReject(error);
        }
      }
    }
    return kvGetSlow(bindingName, normalizedKey);
  },
  async put(key, value) {
    const normalizedKey = String(key);
    const pending = typeof value === "string"
      ? op_kv_put(bindingName, normalizedKey, value)
      : op_kv_put_bytes(bindingName, normalizedKey,
        "v8sc", new Uint8Array(core.serialize(value, FOR_STORAGE)));
    try {
      await pending;
    } finally {
      syncFrozenTime();
    }
  },
  async delete(key) {
    const pending = op_kv_delete(bindingName, String(key));
    try {
      await pending;
    } finally {
      syncFrozenTime();
    }
  },
  async list(options = {}) {
    const prefix = String(options.prefix ?? "");
    const limit = options.limit ?? 100;
    if (!NumberIsInteger(limit) || limit < 1 || limit > 1000) {
      throw new Error(`kv list limit must be an integer between 1 and 1000: ${limit}`);
    }
    const pending = op_kv_list(bindingName, prefix, limit);
    let entries;
    try {
      entries = await pending;
    } finally {
      syncFrozenTime();
    }
    const list = [];
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      ArrayPrototypePush(list, {
        key: entry.key,
        value: decodeStoredValue(entry.encoding, entry.value_handle, "kv list"),
      });
    }
    return list;
  },
});

// The worker's request body, read from the host stream `handle` as the
// worker reads it.
const createRequestBodyStream = (handle) => nativeStream({ __proto__: null, incoming: handle }, () => new ReadableStream({
  __proto__: null,
  async pull(controller) {
    let chunk;
    try {
      chunk = await op_request_body_read(handle);
    } finally {
      await syncFrozenTime();
    }
    if (chunk === null) {
      ReadableStreamDefaultControllerPrototypeClose(controller);
      return;
    }
    ReadableStreamDefaultControllerPrototypeEnqueue(controller, chunk);
  },
  async cancel() {
    await op_request_body_close(handle);
    await syncFrozenTime();
  },
}, STREAM_PULL_ON_READ));
