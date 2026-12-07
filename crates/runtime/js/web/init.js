// The web platform layer as the runtime's scripts see it. Runs once while
// the bootstrap snapshot is built, with the bootstrap object as
// `__bootstrap`, and leaves its classes in `__bootstrap.dd.web`; bootstrap.js
// decides which of them become globals.
//
// Like the rest of the runtime's own JavaScript it runs on primordials and
// on the web classes' methods as captured below, never on what worker code
// can reach and replace later.
const { core, dd, primordials } = __bootstrap;
const {
  ArrayIsArray,
  ArrayPrototypePush,
  ObjectDefineProperty,
  ObjectFreeze,
  ObjectPrototypeIsPrototypeOf,
  ReflectApply,
  ReflectGetOwnPropertyDescriptor,
  ReflectOwnKeys,
  StringPrototypeIndexOf,
  StringPrototypeSlice,
  StringPrototypeToLowerCase,
  StringPrototypeToUpperCase,
  TypeError,
  Uint8Array,
  uncurryThis,
} = primordials;
let loadedCryptoRuntime = null;
function loadCryptoRuntime() {
  if (loadedCryptoRuntime === null) {
    loadedCryptoRuntime = core.loadExtScript("ext:web/crypto.js");
  }
  return loadedCryptoRuntime;
}
let loadedUrlPattern = null;
function loadUrlPattern() {
  if (loadedUrlPattern === null) {
    loadedUrlPattern = core.loadExtScript("ext:web/url_pattern.js").URLPattern;
  }
  return loadedUrlPattern;
}
let loadedStructuredClone = null;
function loadStructuredClone() {
  if (loadedStructuredClone === null) {
    loadedStructuredClone = core.loadExtScript("ext:web/structured_clone.js").structuredClone;
  }
  return loadedStructuredClone;
}
let loadedBlobRuntime = null;
function loadBlobRuntime() {
  if (loadedBlobRuntime === null) {
    loadedBlobRuntime = core.loadExtScript("ext:web/blob.js");
  }
  return loadedBlobRuntime;
}
let loadedFormDataRuntime = null;
function loadFormDataRuntime() {
  if (loadedFormDataRuntime === null) {
    loadedFormDataRuntime = core.loadExtScript("ext:web/form_data.js");
  }
  return loadedFormDataRuntime;
}
let loadedStreamsRuntime = null;
let loadedStreamPrimordials = null;
function loadStreamsRuntime() {
  if (loadedStreamsRuntime === null) {
    const streams = core.loadExtScript("ext:web/streams.js");
    const sp = { __proto__: null };
    copyWebPrototypeInto(sp, "ReadableStream", streams.ReadableStream.prototype);
    copyWebPrototypeInto(sp, "ReadableByteStreamController", streams.ReadableByteStreamController.prototype);
    copyWebPrototypeInto(sp, "ReadableStreamBYOBRequest", streams.ReadableStreamBYOBRequest.prototype);
    copyWebPrototypeInto(sp, "ReadableStreamDefaultController", streams.ReadableStreamDefaultController.prototype);
    copyWebPrototypeInto(sp, "ReadableStreamDefaultReader", streams.ReadableStreamDefaultReader.prototype);
    ObjectFreeze(sp);
    loadedStreamPrimordials = sp;
    loadedStreamsRuntime = streams;
  }
  return loadedStreamsRuntime;
}
function loadStreamPrimordials() {
  if (loadedStreamPrimordials === null) {
    loadStreamsRuntime();
  }
  return loadedStreamPrimordials;
}
const {
  CloseEvent,
  CustomEvent,
  ErrorEvent,
  Event,
  EventTarget,
  MessageEvent,
  ProgressEvent,
  PromiseRejectionEvent,
  reportError,
} = core.loadExtScript("ext:web/events.js");
const { AbortController, AbortSignal } = core.loadExtScript("ext:web/abort.js");
const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
// Ops fail with these classes (WebCrypto above all); throw them as the
// DOMExceptions they name.
const domExceptionErrors = ["DataError", "NotSupportedError", "OperationError", "QuotaExceededError", "SyntaxError", "InvalidAccessError", "InvalidCharacterError"];
for (let i = 0; i < domExceptionErrors.length; i++) {
  const name = domExceptionErrors[i];
  core.ops.op_register_error_builder(
    `DOMException${name}`,
    (message) => new DOMException(message, name),
  );
}
const { URL, URLSearchParams } = core.loadExtScript("ext:web/url.js");
ObjectDefineProperty(URL, "createObjectURL", {
  __proto__: null,
  value: function createObjectURL(blob) {
    loadBlobRuntime();
    return ReflectApply(URL.createObjectURL, this, arguments);
  },
  writable: true,
  enumerable: true,
  configurable: true,
});
ObjectDefineProperty(URL, "revokeObjectURL", {
  __proto__: null,
  value: function revokeObjectURL(url) {
    loadBlobRuntime();
    return ReflectApply(URL.revokeObjectURL, this, arguments);
  },
  writable: true,
  enumerable: true,
  configurable: true,
});
const {
  TextDecoder,
  TextDecoderStream,
  TextEncoder,
  TextEncoderStream,
} = core.loadExtScript("ext:web/encoding.js");
const { performance } = core.loadExtScript("ext:web/performance.js");
const { Headers, iterableHeaders } = core.loadExtScript("ext:web/headers.js");
const { fromHostRequest, peekRequestProjection, requestBlob, Request, takeStaticRequest, tryPeekFastCacheRequest } = core.loadExtScript("ext:web/request.js");
const {
  createCachedPreparedResponse,
  createInlineTextResponse,
  defaultHtmlResponseHeader,
  defaultJsonResponseHeader,
  defaultTextResponseHeader,
  fromInnerResponse,
  getDefaultJsonResponseHeaderPairs,
  getDefaultTextResponseHeaderPairs,
  getLastDefaultResponseFlatHeaders,
  getLastDefaultResponseKind,
  getLastDefaultResponseStatus,
  getResponseHeaderPairs,
  getResponseStatus,
  newInnerResponse,
  nullBodyStatus,
  peekCachedPreparedPayload,
  Response,
  tryPeekCachedPreparedResponse,
  tryTakeDefaultResponseText,
  tryTakeStaticResponseBody,
} = core.loadExtScript("ext:web/response.js");
const { InnerBody, fromUtf8String } = core.loadExtScript("ext:web/body.js");
const {
  op_cache_hit_drop,
  op_cache_hit_materialize,
  op_http_body_drop,
  op_http_body_take_async,
  op_http_fetch_unscoped,
  op_http_response_close,
  op_http_response_read,
} = core.ops;

// Uncurried copies of the web classes' prototype methods and accessors,
// named the way primordials are (ResponsePrototypeGetHeaders,
// ReadableStreamDefaultReaderPrototypeRead, ...), with each prototype as
// `${name}Prototype`. They are taken before any worker code runs, so the
// runtime's own use of web objects ignores what worker code later does to
// those prototypes.
const webPrimordials = { __proto__: null };
function copyWebPrototypeInto(target, name, prototype) {
  target[`${name}Prototype`] = prototype;
  const keys = ReflectOwnKeys(prototype);
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    if (typeof key !== "string" || key === "constructor") {
      continue;
    }
    const suffix = `${StringPrototypeToUpperCase(key[0])}${StringPrototypeSlice(key, 1)}`;
    const descriptor = ReflectGetOwnPropertyDescriptor(prototype, key);
    if (descriptor.get !== undefined) {
      target[`${name}PrototypeGet${suffix}`] = uncurryThis(descriptor.get);
    }
    if (descriptor.set !== undefined) {
      target[`${name}PrototypeSet${suffix}`] = uncurryThis(descriptor.set);
    }
    if (typeof descriptor.value === "function") {
      target[`${name}Prototype${suffix}`] = uncurryThis(descriptor.value);
    }
  }
}
function copyWebPrototype(name, prototype) {
  copyWebPrototypeInto(webPrimordials, name, prototype);
}
copyWebPrototype("AbortController", AbortController.prototype);
// AbortSignal's own addEventListener keeps a dependent signal (one from
// AbortSignal.any) reachable from its sources while it has abort listeners;
// EventTarget's would let it be collected before the abort arrives.
copyWebPrototype("AbortSignal", AbortSignal.prototype);
copyWebPrototype("Headers", Headers.prototype);
copyWebPrototype("Request", Request.prototype);
copyWebPrototype("Response", Response.prototype);
copyWebPrototype("URL", URL.prototype);
webPrimordials.AbortSignalAny = AbortSignal.any;

webPrimordials.HeadersPrototypeGetIterableHeaders = iterableHeaders;
ObjectFreeze(webPrimordials);

const {
  HeadersPrototypeAppend,
  HeadersPrototypeGet,
  HeadersPrototypeGetIterableHeaders,
  RequestPrototypeArrayBuffer,
  RequestPrototypeGetBody,
  RequestPrototypeGetHeaders,
  RequestPrototypeGetMethod,
  RequestPrototypeGetUrl,
  ResponsePrototype,
  ResponsePrototypeGetBody,
  ResponsePrototypeGetHeaders,
  ResponsePrototypeGetOk,
  ResponsePrototypeGetStatus,
  ResponsePrototypeGetUrl,
} = webPrimordials;

/** `headers`' combined, sorted [name, value] pairs, as new arrays. */
function headerPairs(headers) {
  const entries = HeadersPrototypeGetIterableHeaders(headers);
  const pairs = [];
  for (let i = 0; i < entries.length; i++) {
    ArrayPrototypePush(pairs, [entries[i][0], entries[i][1]]);
  }
  return pairs;
}

/**
 * Appends each [name, value] pair to `headers`. Header lists go into a new
 * Request or Response this way rather than as its init's `headers`, which
 * the web layer would iterate through the worker-reachable
 * Array.prototype[Symbol.iterator].
 */
function appendHeaderPairs(headers, pairs) {
  for (let i = 0; i < pairs.length; i++) {
    HeadersPrototypeAppend(headers, pairs[i][0], pairs[i][1]);
  }
  return headers;
}

// The queuing strategy of the streams the runtime fills from the host: each
// pull reads one chunk when the reader asks for it, so nothing is read ahead.
const STREAM_PULL_ON_READ = ObjectFreeze({ __proto__: null, highWaterMark: 0 });

function closeFetchBody(lease) {
  if (lease.signal) webPrimordials.AbortSignalPrototypeRemoveEventListener(lease.signal, "abort", lease.abort);
  op_http_response_close(lease.id);
}
const fetchBodies = new primordials.SafeFinalizationRegistry(closeFetchBody);
function fetchLease(id, signal) {
  const abort = () => op_http_response_close(id);
  if (signal) {
    webPrimordials.AbortSignalPrototypeAddEventListener(signal, "abort", abort, { __proto__: null, once: true });
    if (webPrimordials.AbortSignalPrototypeGetAborted(signal)) abort();
  }
  return { __proto__: null, signal, abort, id };
}

// A Response for a host fetch result, its body read from Rust as it arrives.
function hostFetchResponse(fetched, url, method, firstUrl = undefined, signal = undefined) {
  const inner = newInnerResponse(fetched.status, fetched.status_text);
  inner.headerList = fetched.headers;
  inner.urlList = firstUrl === undefined ? [url] : [firstUrl, url];
  const bodyHandle = fetched.body_handle;
  if (bodyHandle > 0) {
    if (nullBodyStatus(fetched.status) || method === "HEAD") {
      op_http_response_close(bodyHandle);
    } else {
      const lease = fetchLease(bodyHandle, signal);
      const source = {
        __proto__: null,
        response: bodyHandle,
        signal,
        throwIfAborted() {
          if (signal) webPrimordials.AbortSignalPrototypeThrowIfAborted(signal);
        },
        finish() {
          fetchBodies.unregister(source);
          closeFetchBody(lease);
        },
      };
      fetchBodies.register(source, lease, source);
      const makeStream = () => {
        const S = loadStreamsRuntime();
        const {
          ReadableStreamDefaultControllerPrototypeClose,
          ReadableStreamDefaultControllerPrototypeEnqueue,
        } = loadStreamPrimordials();
        return S.nativeStream(source, () => new S.ReadableStream({
          __proto__: null,
          async pull(controller) {
            try {
              if (signal) webPrimordials.AbortSignalPrototypeThrowIfAborted(signal);
              const chunk = await op_http_response_read(bodyHandle);
              if (signal) webPrimordials.AbortSignalPrototypeThrowIfAborted(signal);
              if (chunk === null) {
                source.finish();
                ReadableStreamDefaultControllerPrototypeClose(controller);
              } else {
                ReadableStreamDefaultControllerPrototypeEnqueue(controller, chunk);
              }
            } catch (error) {
              source.finish();
              if (signal) webPrimordials.AbortSignalPrototypeThrowIfAborted(signal);
              throw error;
            }
          },
          cancel: source.finish,
        }, STREAM_PULL_ON_READ));
      };
      inner.body = new InnerBody({
        __proto__: null,
        hostFetch: true,
        consumed: false,
        source,
        makeStream,
      });
    }
  }
  return fromInnerResponse(inner, "immutable");
}

const preparedBodies = new primordials.SafeFinalizationRegistry((id) => op_http_body_drop(id));

function createPreparedBodyFromSource(source) {
  const makeStream = () => {
    const S = loadStreamsRuntime();
    const {
      ReadableStreamDefaultControllerPrototypeClose,
      ReadableStreamDefaultControllerPrototypeEnqueue,
    } = loadStreamPrimordials();
    return S.nativeStream(source, () => {
      let read = false;
      let canceled = false;
      return new S.ReadableStream({
        __proto__: null,
        async pull(controller) {
          if (!read) {
            read = true;
            const id = source.take();
            if (id > 0) {
              const bytes = await op_http_body_take_async(id);
              if (canceled) return;
              if (bytes !== null && primordials.TypedArrayPrototypeGetByteLength(bytes) > 0) {
                ReadableStreamDefaultControllerPrototypeEnqueue(controller, bytes);
              }
            }
          }
          ReadableStreamDefaultControllerPrototypeClose(controller);
        },
        cancel() {
          canceled = true;
          source.finish();
        },
      }, STREAM_PULL_ON_READ);
    });
  };
  return new InnerBody({
    __proto__: null,
    prepared: true,
    consumed: false,
    source,
    makeStream,
  });
}

function createPreparedInnerBody(handle) {
  let alive = true;
  const source = {
    __proto__: null,
    prepared: handle,
    take() {
      if (!alive) return 0;
      alive = false;
      preparedBodies.unregister(source);
      return handle;
    },
    finish() {
      if (!alive) return;
      alive = false;
      preparedBodies.unregister(source);
      op_http_body_drop(handle);
    },
  };
  preparedBodies.register(source, handle, source);
  return createPreparedBodyFromSource(source);
}

function createManagedPreparedInnerBody(requestContext) {
  const source = {
    __proto__: null,
    prepared: requestContext.packedBodyHandle,
    take() {
      const id = requestContext.packedBodyHandle;
      requestContext.packedBodyHandle = 0;
      return id;
    },
    finish() {
      const id = requestContext.packedBodyHandle;
      if (id > 0) {
        requestContext.packedBodyHandle = 0;
        op_http_body_drop(id);
      }
    },
  };
  return createPreparedBodyFromSource(source);
}

function decodeFlatHeaders(flat) {
  if (!flat || flat.length === 0) return [];
  const pairs = [];
  let pos = 0;
  let idx = 0;
  const len = flat.length;
  while (pos <= len) {
    const sep1 = StringPrototypeIndexOf(flat, "\0", pos);
    if (sep1 < 0) break;
    const name = StringPrototypeSlice(flat, pos, sep1);
    const sep2 = StringPrototypeIndexOf(flat, "\0", sep1 + 1);
    if (sep2 < 0) {
      pairs[idx++] = [name, StringPrototypeSlice(flat, sep1 + 1)];
      break;
    }
    pairs[idx++] = [name, StringPrototypeSlice(flat, sep1 + 1, sep2)];
    pos = sep2 + 1;
  }
  return pairs;
}

function materializeCachedPrepared(cached) {
  const inner = newInnerResponse(cached.status, "");
  inner.headerList = decodeFlatHeaders(cached.flatHeaders);
  const handle = cached.bodyHandle;
  if (handle > 0) {
    cached.bodyHandle = 0;
    preparedBodies.unregister(cached);
  }
  if (cached.nullBody || nullBodyStatus(cached.status)) {
    if (handle > 0) op_http_body_drop(handle);
  } else if (cached.consumed) {
    if (handle > 0) op_http_body_drop(handle);
    inner.body = new InnerBody({ body: new Uint8Array(), consumed: true });
  } else if (handle > 0) {
    inner.body = createPreparedInnerBody(handle);
  } else {
    inner.body = new InnerBody();
  }
  return inner;
}

// A lazy Response backed by pre-flattened headers and an HttpPreparedBodies
// handle. Returning it directly skips Headers and ReadableStream creation
// completely; touching .headers, .body, or .clone() materializes lazily.
function cachedPreparedResponse(status, flatHeaders, bodyHandle, nullBody = false) {
  let handle = bodyHandle > 0 ? bodyHandle : 0;
  if (nullBody || nullBodyStatus(status)) {
    if (handle > 0) {
      op_http_body_drop(handle);
      handle = 0;
    }
  }
  const response = createCachedPreparedResponse(
    status,
    flatHeaders,
    handle,
    nullBody,
    materializeCachedPrepared,
  );
  if (handle > 0) {
    const payload = peekCachedPreparedPayload(response);
    preparedBodies.register(payload, handle, payload);
  }
  return response;
}

// Keep the handle as long as a worker can observe this Response, even
// when it saves the Response across requests. Rust transfers the table
// with OpState during hibernation.
const dropCacheHitFast = op_cache_hit_drop.fast;
const preparedCacheHits = new primordials.SafeFinalizationRegistry((id) => {
  if (dropCacheHitFast(id) < 0) op_cache_hit_drop(id);
});

function materializeCacheHit(cached) {
  const hit = op_cache_hit_materialize(cached.cacheHitHandle);
  preparedCacheHits.unregister(cached);
  const inner = newInnerResponse(hit.status, "");
  inner.headerList = decodeFlatHeaders(hit.flat_headers);
  if (!hit.head && !nullBodyStatus(hit.status)) {
    if (hit.consumed) {
      inner.body = new InnerBody({ body: new Uint8Array(), consumed: true });
    } else {
      inner.body = hit.body_handle > 0 ? createPreparedInnerBody(hit.body_handle) : new InnerBody();
    }
  }
  return inner;
}

function cacheHitResponse(handle) {
  const response = createCachedPreparedResponse(200, "", 0, false, materializeCacheHit, handle);
  const payload = peekCachedPreparedPayload(response);
  preparedCacheHits.register(payload, handle, payload);
  return response;
}

function consumeCachedPreparedResponse(payload) {
  if (payload.bodyHandle > 0) {
    payload.bodyHandle = 0;
    preparedBodies.unregister(payload);
  }
  payload.consumed = true;
}

// A Response backed by an HttpPreparedBodies handle in Rust. Bytes stay in
// Rust until JS reads the stream, or forward zero-copy into responses,
// cache.put, and outbound fetch/service calls.
function preparedBodyResponse(status, headers, bodyHandle, nullBody = false, inlineText = undefined) {
  const handle = bodyHandle > 0 ? bodyHandle : 0;
  if (
    !nullBody
    && !nullBodyStatus(status)
    && typeof inlineText === "string"
    && (headers === null || typeof headers === "string")
  ) {
    if (handle > 0) op_http_body_drop(handle);
    return createInlineTextResponse(status, headers, inlineText);
  }
  const inner = newInnerResponse(status, "");
  inner.headerList = ArrayIsArray(headers) ? headers : [];
  if (nullBody || nullBodyStatus(status)) {
    if (handle > 0) op_http_body_drop(handle);
  } else if (typeof inlineText === "string") {
    if (handle > 0) op_http_body_drop(handle);
    inner.body = fromUtf8String(inlineText);
  } else if (handle > 0) {
    inner.body = createPreparedInnerBody(handle);
  } else {
    inner.body = new InnerBody();
  }
  return fromInnerResponse(inner, "response");
}

// Only the Request that resolved an object URL (or its clone) holds this
// reference. Revocation prevents future resolutions while open reads finish.
function blobFetchResponse(request, signal) {
  const ref = requestBlob(request);
  if (ref === undefined) return null;
  const { AbortSignalPrototypeThrowIfAborted } = webPrimordials;
  const { ReadableStream } = loadStreamsRuntime();
  const {
    ReadableByteStreamControllerPrototypeClose,
    ReadableByteStreamControllerPrototypeEnqueue,
    ReadableByteStreamControllerPrototypeGetByobRequest,
    ReadableStreamBYOBRequestPrototypeRespond,
  } = loadStreamPrimordials();
  AbortSignalPrototypeThrowIfAborted(signal);
  if (!ref || RequestPrototypeGetMethod(request) !== "GET") throw new TypeError("Cannot fetch blob URL");
  const range = HeadersPrototypeGet(RequestPrototypeGetHeaders(request), "range");
  const bounds = range === null ? [0, ref.size] : core.ops.op_blob_byte_range(range, ref.size);
  let offset = bounds[0];
  const end = bounds[1];
  const inner = newInnerResponse(range === null ? 200 : 206, range === null ? "OK" : "Partial Content");
  inner.type = "basic";
  inner.urlList = [RequestPrototypeGetUrl(request)];
  inner.headerList = [["content-type", ref.mime], ["content-length", primordials.String(end - offset)]];
  if (range !== null) ArrayPrototypePush(inner.headerList, ["content-range", `bytes ${offset}-${end - 1}/${ref.size}`]);
  inner.body = new InnerBody(new ReadableStream({
    __proto__: null,
    type: "bytes",
    pull(controller) {
      AbortSignalPrototypeThrowIfAborted(signal);
      if (offset < end) {
        const n = primordials.MathMin(65536, end - offset);
        const bytes = core.ops.op_blob_read_reference(ref.id, offset, n);
        offset += n;
        ReadableByteStreamControllerPrototypeEnqueue(controller, bytes);
      }
      if (offset === end) {
        ReadableByteStreamControllerPrototypeClose(controller);
        const byob = ReadableByteStreamControllerPrototypeGetByobRequest(controller);
        if (byob) ReadableStreamBYOBRequestPrototypeRespond(byob, 0);
      }
    },
  }));
  return fromInnerResponse(inner, "immutable");
}

// fetch with no request scope or egress rule. The op refuses it outside the
// development runtime, which exposes it as __dd_raw_host_fetch for dd-vite,
// and rejects with a TypeError when the fetch gets no response.
async function unscopedFetch(input, init = undefined) {
  const request = new Request(input, init);
  const local = blobFetchResponse(request, webPrimordials.RequestPrototypeGetSignal(request));
  if (local !== null) return local;
  const method = RequestPrototypeGetMethod(request);
  const url = RequestPrototypeGetUrl(request);
  const body = RequestPrototypeGetBody(request) === null
    ? new Uint8Array()
    : new Uint8Array(await RequestPrototypeArrayBuffer(request));
  const fetched = await op_http_fetch_unscoped(
    method,
    url,
    headerPairs(RequestPrototypeGetHeaders(request)),
    body,
  );
  return hostFetchResponse(fetched, url, method);
}

// WebAssembly.compileStreaming and instantiateStreaming hand their Response
// here; its body goes to V8's streaming compiler chunk by chunk.
const {
  op_set_wasm_streaming_handler,
  op_wasm_streaming_abort,
  op_wasm_streaming_feed,
  op_wasm_streaming_finish,
  op_wasm_streaming_set_url,
} = core.ops;
op_set_wasm_streaming_handler(async (source, id) => {
  try {
    const response = await source;
    if (!ObjectPrototypeIsPrototypeOf(ResponsePrototype, response)) {
      throw new TypeError(
        "Failed to execute 'WebAssembly.compileStreaming': Argument 1 is not a Response",
      );
    }
    const contentType = HeadersPrototypeGet(ResponsePrototypeGetHeaders(response), "Content-Type");
    if (
      typeof contentType !== "string"
      || StringPrototypeToLowerCase(contentType) !== "application/wasm"
    ) {
      throw new TypeError("Invalid WebAssembly content type");
    }
    if (!ResponsePrototypeGetOk(response)) {
      throw new TypeError(
        `Failed to receive WebAssembly content: HTTP status code ${ResponsePrototypeGetStatus(response)}`,
      );
    }
    op_wasm_streaming_set_url(id, ResponsePrototypeGetUrl(response));
    const body = ResponsePrototypeGetBody(response);
    if (body !== null) {
      const {
        ReadableStreamPrototypeGetReader,
        ReadableStreamDefaultReaderPrototypeRead,
      } = loadStreamPrimordials();
      const reader = ReadableStreamPrototypeGetReader(body);
      for (;;) {
        const { value, done } = await ReadableStreamDefaultReaderPrototypeRead(reader);
        if (done) {
          break;
        }
        op_wasm_streaming_feed(id, value);
      }
    }
    op_wasm_streaming_finish(id);
  } catch (error) {
    op_wasm_streaming_abort(id, error);
  }
});

// dd's host fetch (execute_worker/fetch.js), which the execute-worker bundle
// installs after this script runs. It enforces the worker's egress rules and
// rejects a fetch made outside a request.
function fetch(input, init = undefined) {
  return dd.hostFetch(input, init);
}

const ddRuntime = {
  AbortController,
  AbortSignal,
  CloseEvent,
  CustomEvent,
  DOMException,
  ErrorEvent,
  Event,
  EventTarget,
  Headers,
  MessageEvent,
  ProgressEvent,
  PromiseRejectionEvent,
  Request,
  Response,
  TextDecoder,
  TextDecoderStream,
  TextEncoder,
  TextEncoderStream,
  URL,
  URLSearchParams,
  fetch,
  performance,
  reportError,
};

const defineLazyWeb = (name, load) => {
  ObjectDefineProperty(ddRuntime, name, {
    __proto__: null,
    get: load,
    enumerable: true,
  });
};

defineLazyWeb("Crypto", () => loadCryptoRuntime().Crypto);
defineLazyWeb("CryptoKey", () => loadCryptoRuntime().CryptoKey);
defineLazyWeb("SubtleCrypto", () => loadCryptoRuntime().SubtleCrypto);
defineLazyWeb("crypto", () => loadCryptoRuntime().crypto);
defineLazyWeb("URLPattern", () => loadUrlPattern());
defineLazyWeb("structuredClone", () => loadStructuredClone());
defineLazyWeb("Blob", () => loadBlobRuntime().Blob);
defineLazyWeb("File", () => loadBlobRuntime().File);
defineLazyWeb("FormData", () => loadFormDataRuntime().FormData);
defineLazyWeb("ByteLengthQueuingStrategy", () => loadStreamsRuntime().ByteLengthQueuingStrategy);
defineLazyWeb("CountQueuingStrategy", () => loadStreamsRuntime().CountQueuingStrategy);
defineLazyWeb("ReadableByteStreamController", () => loadStreamsRuntime().ReadableByteStreamController);
defineLazyWeb("ReadableStream", () => loadStreamsRuntime().ReadableStream);
defineLazyWeb("ReadableStreamBYOBReader", () => loadStreamsRuntime().ReadableStreamBYOBReader);
defineLazyWeb("ReadableStreamBYOBRequest", () => loadStreamsRuntime().ReadableStreamBYOBRequest);
defineLazyWeb("ReadableStreamDefaultController", () => loadStreamsRuntime().ReadableStreamDefaultController);
defineLazyWeb("ReadableStreamDefaultReader", () => loadStreamsRuntime().ReadableStreamDefaultReader);
defineLazyWeb("TransformStream", () => loadStreamsRuntime().TransformStream);
defineLazyWeb("TransformStreamDefaultController", () => loadStreamsRuntime().TransformStreamDefaultController);
defineLazyWeb("WritableStream", () => loadStreamsRuntime().WritableStream);
defineLazyWeb("WritableStreamDefaultController", () => loadStreamsRuntime().WritableStreamDefaultController);
defineLazyWeb("WritableStreamDefaultWriter", () => loadStreamsRuntime().WritableStreamDefaultWriter);

dd.web = ddRuntime;
dd.webPrimordials = webPrimordials;
dd.streamPrimordials = loadStreamPrimordials;
dd.nativeStream = (source, make) => loadStreamsRuntime().nativeStream(source, make);
dd.claimNativeStream = (stream, predicate) =>
  loadedStreamsRuntime === null ? null : loadedStreamsRuntime.claimNativeStream(stream, predicate);
dd.tryTakePreparedNativeStream = (stream, fn) =>
  loadedStreamsRuntime === null ? false : loadedStreamsRuntime.tryTakePreparedNativeStream(stream, fn);
dd.fromBlobRef = (ref, type) => loadBlobRuntime().fromBlobRef(ref, type);
dd.takeStaticRequest = takeStaticRequest;
dd.fromHostRequest = fromHostRequest;
dd.tryPeekFastCacheRequest = tryPeekFastCacheRequest;
dd.peekRequestProjection = peekRequestProjection;
dd.defaultTextResponseHeader = defaultTextResponseHeader;
dd.defaultJsonResponseHeader = defaultJsonResponseHeader;
dd.defaultHtmlResponseHeader = defaultHtmlResponseHeader;
dd.getDefaultTextResponseHeaderPairs = getDefaultTextResponseHeaderPairs;
dd.getDefaultJsonResponseHeaderPairs = getDefaultJsonResponseHeaderPairs;
dd.getLastDefaultResponseFlatHeaders = getLastDefaultResponseFlatHeaders;
dd.getLastDefaultResponseKind = getLastDefaultResponseKind;
dd.getLastDefaultResponseStatus = getLastDefaultResponseStatus;
dd.getResponseHeaderPairs = getResponseHeaderPairs;
dd.getResponseStatus = getResponseStatus;
dd.tryPeekCachedPreparedResponse = tryPeekCachedPreparedResponse;
dd.tryTakeDefaultResponseText = tryTakeDefaultResponseText;
dd.tryTakeStaticResponseBody = tryTakeStaticResponseBody;
dd.headerPairs = headerPairs;
dd.appendHeaderPairs = appendHeaderPairs;
dd.blobFetchResponse = blobFetchResponse;
dd.hostFetchResponse = hostFetchResponse;
dd.cachedPreparedResponse = cachedPreparedResponse;
dd.cacheHitResponse = cacheHitResponse;
dd.consumeCachedPreparedResponse = consumeCachedPreparedResponse;
dd.createManagedPreparedInnerBody = createManagedPreparedInnerBody;
dd.preparedBodyResponse = preparedBodyResponse;
dd.unscopedFetch = unscopedFetch;
dd.STREAM_PULL_ON_READ = STREAM_PULL_ON_READ;
