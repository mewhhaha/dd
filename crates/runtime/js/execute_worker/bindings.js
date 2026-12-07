const SERVICE_KNOWN_CONTENT_TYPES = [
  null,
  "text/plain;charset=UTF-8",
  "application/json",
  "text/html;charset=UTF-8",
];

let nextServiceFetchId = 0;
const activeServiceFetchIds = new SafeSet();

const releaseLateServiceReply = (late) => {
  if (typeof late !== "string") return;
  const c1 = StringPrototypeIndexOf(late, ",");
  if (c1 < 0) return;
  const c2 = StringPrototypeIndexOf(late, ",", c1 + 1);
  const c3 = StringPrototypeIndexOf(late, ",", c2 + 1);
  const c4 = StringPrototypeIndexOf(late, ",", c3 + 1);
  if (c2 < 0 || c3 < 0 || c4 < 0) return;
  const h = toHandle(Number(StringPrototypeSlice(late, c1 + 1, c2)));
  const b = toHandle(Number(StringPrototypeSlice(late, c3 + 1, c4)));
  if (h > 0) op_http_headers_take(h);
  if (b > 0) op_http_body_drop(b);
};

const parseServiceFetchReply = (raw, method) => {
  const first = StringPrototypeCharCodeAt(raw, 0);
  if (first <= 3) {
    markFrozenClockPending();
    const knownCt = SERVICE_KNOWN_CONTENT_TYPES[first] ?? null;
    if (method === "HEAD") {
      return preparedBodyResponse(200, knownCt !== null ? [["content-type", knownCt]] : [], 0, true, undefined);
    }
    return preparedBodyResponse(200, knownCt, 0, false, StringPrototypeSlice(raw, 1));
  }
  const sep = StringPrototypeIndexOf(raw, "\0");
  const end = sep >= 0 ? sep : raw.length;
  const c1 = StringPrototypeIndexOf(raw, ",");
  const c2 = StringPrototypeIndexOf(raw, ",", c1 + 1);
  const c3 = StringPrototypeIndexOf(raw, ",", c2 + 1);
  const c4 = StringPrototypeIndexOf(raw, ",", c3 + 1);
  const c5 = StringPrototypeIndexOf(raw, ",", c4 + 1);
  const status = Number(StringPrototypeSlice(raw, 0, c1));
  const responseHeadersHandle = toHandle(Number(StringPrototypeSlice(raw, c1 + 1, c2)));
  const knownContentType = Number(StringPrototypeSlice(raw, c2 + 1, c3));
  const bodyHandle = toHandle(Number(StringPrototypeSlice(raw, c3 + 1, c4)));
  const boundaryNowMs = Number(StringPrototypeSlice(raw, c4 + 1, c5));
  const boundaryPerfMs = Number(StringPrototypeSlice(raw, c5 + 1, end));
  const inlineText = sep >= 0 ? StringPrototypeSlice(raw, sep + 1) : undefined;
  setTime(boundaryNowMs, boundaryPerfMs);
  const nullBody = method === "HEAD" || status === 101 || status === 204 || status === 205 || status === 304;
  const knownCt = SERVICE_KNOWN_CONTENT_TYPES[knownContentType] ?? null;
  if (responseHeadersHandle === 0 && typeof inlineText === "string" && !nullBody) {
    return preparedBodyResponse(status, knownCt, bodyHandle, false, inlineText);
  }
  const headers = responseHeadersHandle > 0
    ? op_http_headers_take(responseHeadersHandle)
    : (knownCt !== null ? [["content-type", knownCt]] : []);
  return preparedBodyResponse(
    status,
    headers,
    bodyHandle,
    nullBody,
    inlineText,
  );
};

const parseServiceFetchReplyGet = (raw) => {
  const first = StringPrototypeCharCodeAt(raw, 0);
  if (first <= 3) {
    markFrozenClockPending();
    return preparedBodyResponse(
      200,
      SERVICE_KNOWN_CONTENT_TYPES[first] ?? null,
      0,
      false,
      StringPrototypeSlice(raw, 1),
    );
  }
  return parseServiceFetchReply(raw, "GET");
};
const parseServiceFetchReplyHead = (raw) => parseServiceFetchReply(raw, "HEAD");
const handleServiceFetchReject = (error, currentContext) => {
  syncFrozenTime();
  if (currentContext !== null && currentContext.aborted) {
    throw currentContext.abortReason;
  }
  throw error;
};
const startMappedServiceFetch = op_service_binding_fetch.startMapped;
const registerMappedServiceFetch = op_service_binding_fetch.registerMapped;
const localStartServiceFetch = op_service_binding_fetch_local_start.fast;

const invokeServiceBindingFetchWithSignal = async (
  bindingName,
  method,
  url,
  requestHeaders,
  requestBodyHandle,
  requestContextHandle,
  signal,
  currentContext = null,
) => {
  if (signal && AbortSignalPrototypeGetAborted(signal)) {
    throw abortErrorForSignal(signal);
  }
  let callId = 0;
  if (signal) {
    do {
      nextServiceFetchId = (nextServiceFetchId % 0x7fffffff) + 1;
    } while (activeServiceFetchIds.has(nextServiceFetchId));
    callId = nextServiceFetchId;
    activeServiceFetchIds.add(callId);
  }
  let headersHandle = 0;
  let pending;
  try {
    headersHandle = ArrayIsArray(requestHeaders) && requestHeaders.length > 0
      ? storeResponseHeaders(requestHeaders)
      : 0;
    pending = op_service_binding_fetch(
      bindingName,
      method,
      url,
      requestContextHandle,
      headersHandle,
      requestBodyHandle,
      callId,
    );
  } catch (error) {
    if (callId > 0) activeServiceFetchIds.delete(callId);
    if (headersHandle > 0) op_http_headers_take(headersHandle);
    throw error;
  }
  const onAbort = callId > 0 ? () => op_service_binding_abort(callId) : null;
  if (signal) AbortSignalPrototypeAddEventListener(signal, "abort", onAbort, ONCE);
  let raw;
  try {
    raw = signal ? await raceAbortSignal(pending, signal) : await pending;
  } catch (error) {
    if (signal) {
      PromisePrototypeThen(pending, releaseLateServiceReply, noop);
    }
    if (headersHandle) op_http_headers_take(headersHandle);
    syncFrozenTime();
    if (!signal && currentContext !== null && currentContext.aborted) {
      throw currentContext.abortReason;
    }
    throw error;
  } finally {
    if (callId > 0) activeServiceFetchIds.delete(callId);
    if (signal) AbortSignalPrototypeRemoveEventListener(signal, "abort", onAbort);
  }
  return parseServiceFetchReply(raw, method);
};

const invokeServiceBindingFetch = (
  bindingName,
  method,
  url,
  requestHeaders,
  requestBodyHandle,
  requestContextHandle,
  signal,
  currentContext = null,
) => {
  if (signal || (ArrayIsArray(requestHeaders) && requestHeaders.length > 0)) {
    return invokeServiceBindingFetchWithSignal(
      bindingName,
      method,
      url,
      requestHeaders,
      requestBodyHandle,
      requestContextHandle,
      signal,
      currentContext,
    );
  }
  if (
    requestBodyHandle === 0
    && localStartServiceFetch !== undefined
    && registerMappedServiceFetch !== undefined
  ) {
    const localId = localStartServiceFetch(
      bindingName,
      method,
      url,
      requestContextHandle,
      0,
    );
    if (localId > 0) {
      const onResolve = method === "GET"
        ? parseServiceFetchReplyGet
        : method === "HEAD"
          ? parseServiceFetchReplyHead
          : (raw) => parseServiceFetchReply(raw, method);
      return registerMappedServiceFetch(
        localId,
        onResolve,
        handleServiceFetchReject,
        currentContext,
      );
    }
  }
  if (startMappedServiceFetch !== undefined) {
    const onResolve = method === "GET"
      ? parseServiceFetchReplyGet
      : method === "HEAD"
        ? parseServiceFetchReplyHead
        : (raw) => parseServiceFetchReply(raw, method);
    return startMappedServiceFetch(
      onResolve,
      handleServiceFetchReject,
      currentContext,
      bindingName,
      method,
      url,
      requestContextHandle,
      0,
      requestBodyHandle,
      0,
    );
  }
  let pending;
  try {
    pending = op_service_binding_fetch(
      bindingName,
      method,
      url,
      requestContextHandle,
      0,
      requestBodyHandle,
      0,
    );
  } catch (error) {
    return PromiseReject(error);
  }
  return PromisePrototypeThen(
    pending,
    (raw) => parseServiceFetchReply(raw, method),
    (error) => handleServiceFetchReject(error, currentContext),
  );
};

const invokeServiceBindingFetchNormalized = async (bindingName, inputValue, initValue) => {
  const input = ObjectPrototypeIsPrototypeOf(RequestPrototype, inputValue)
    ? inputValue : URLPrototypeGetHref(new URL(String(inputValue ?? "/"), "http://worker"));
  const request = await normalizeFetchInput(new Request(input, initValue));
  try {
    return await invokeServiceBindingFetch(
      bindingName,
      request.method,
      request.url,
      request.headers,
      request.body,
      activeRequestContextHandle(),
      request.signal,
    );
  } finally {
    if (request.body > 0) op_http_body_drop(request.body);
  }
};

const createServiceBinding = (bindingName, targetWorker) => {
  let lastFastUrl = "";
  return ObjectFreeze({
    worker: targetWorker,
    fetch(inputValue, initValue = undefined) {
      if (typeof inputValue === "string" && initValue === undefined) {
        let url;
        if (inputValue === lastFastUrl && lastFastUrl.length > 0) {
          url = inputValue;
        } else {
          try {
            url = isFastCanonicalHttpUrl(inputValue)
              ? inputValue
              : URLPrototypeGetHref(new URL(inputValue, "http://worker"));
          } catch (error) {
            return PromiseReject(error);
          }
          if (!StringPrototypeStartsWith(url, "http:") && !StringPrototypeStartsWith(url, "https:")) {
            return PromiseReject(new TypeError("fetch requires an http(s) URL in this runtime"));
          }
          if (url === inputValue && url.length <= 256) {
            lastFastUrl = url;
          }
        }
        let current;
        try {
          current = currentRequestContext();
        } catch (error) {
          return PromiseReject(error);
        }
        if (current.aborted) {
          return PromiseReject(current.abortReason);
        }
        return invokeServiceBindingFetch(
          bindingName,
          "GET",
          url,
          EMPTY_HEADERS,
          0,
          activeRequestContextHandle(current),
          null,
          current,
        );
      }
      return invokeServiceBindingFetchNormalized(bindingName, inputValue, initValue);
    },
  });
};

const defineLazyValue = (target, propertyName, factory) => {
  let initialized = false;
  let cachedValue;
  ObjectDefineProperty(target, propertyName, {
    __proto__: null,
    enumerable: true,
    configurable: true,
    get() {
      if (!initialized) {
        cachedValue = factory();
        initialized = true;
      }
      return cachedValue;
    },
  });
};

// Each worker's env, built from the deployment's bindings on the worker's
// first request; a binding is made the first time the worker reads it.
const workerEnvs = new SafeWeakMap();
let installedWorker;
let installedWorkerEnv = null;
let workerFetchProjection = null;
let requestProjectionEnabled = true;

dd.disableRequestProjection = () => {
  requestProjectionEnabled = false;
  workerFetchProjection = null;
};

const workerEnv = (worker, deployment) => {
  const cached = workerEnvs.get(worker);
  if (cached) {
    return cached;
  }
  const env = {};
  const kvBindings = deployment.kv_bindings;
  for (let i = 0; i < kvBindings.length; i++) {
    const bindingName = kvBindings[i];
    defineLazyValue(env, bindingName, () => createKvBinding(bindingName));
  }

  const serviceBindings = deployment.service_bindings;
  for (let i = 0; i < serviceBindings.length; i++) {
    const envName = serviceBindings[i][0];
    const targetWorker = serviceBindings[i][1];
    defineLazyValue(
      env,
      envName,
      () => createServiceBinding(envName, targetWorker),
    );
  }

  const memoryBindings = deployment.memory_bindings;
  for (let i = 0; i < memoryBindings.length; i++) {
    const bindingName = memoryBindings[i];
    defineLazyValue(env, bindingName, () => createMemoryNamespace(bindingName));
  }

  ObjectFreeze(env);
  workerEnvs.set(worker, env);
  return env;
};

const runMemoryTxnWithBatch = async (
  entry,
  callback,
  commandHandle,
  batchHandle,
  closeLeaseHandle,
) => {
  const txn = new MemoryTxn(entry, batchHandle);
  const current = currentRequestContext();
  const previousMemoryEntry = current.memoryEntry;
  const previousSocketRuntimeProvider = current.socketRuntimeProvider;
  try {
    let socketRuntime = null;
    const ensureSocketRuntime = () => {
      if (socketRuntime === null) {
        socketRuntime = createMemorySocketRuntime(entry, true, undefined);
      }
      return socketRuntime;
    };
    const scopedState = createMemoryAtomicState(entry, txn, ensureSocketRuntime);
    current.memoryEntry = entry;
    current.socketRuntimeProvider = ensureSocketRuntime;
    txn.callbackActive = true;
    let value;
    try {
      value = withMemoryTxnScope(
        new MemoryTxnScope(entry.binding, entry.memoryKey, scopedState),
        () => callback(scopedState),
      );
    } finally {
      txn.callbackActive = false;
    }
    if (value != null && (typeof value === "object" || typeof value === "function") && typeof value.then === "function") {
      throw new Error("stub.atomic callback must be synchronous");
    }
    if (commandHandle > 0) {
      setMemoryBatchCommandResult(txn, await encodeMemoryCommandResult(value));
    }
    const handle = txn.batchHandle;
    txn.batchHandle = 0;
    let applyRes;
    try {
      applyRes = closeLeaseHandle > 0
        ? await op_memory_batch_apply_and_close(handle, closeLeaseHandle)
        : await op_memory_batch_apply(handle);
    } catch (error) {
      if (closeLeaseHandle > 0 && current.memoryRequestScopeHandle === closeLeaseHandle) {
        current.memoryRequestScopeHandle = 0;
      }
      syncFrozenTime();
      throw error;
    }
    if (closeLeaseHandle > 0 && current.memoryRequestScopeHandle === closeLeaseHandle) {
      current.memoryRequestScopeHandle = 0;
    }
    setTime(applyRes[3], applyRes[4]);
    if (applyRes[0] === true && applyRes[2] === true) {
      await gateMemoryOutput(entry, async () => undefined);
    }
    return value;
  } finally {
    closeMemoryTxnBatch(txn);
    current.memoryEntry = previousMemoryEntry;
    current.socketRuntimeProvider = previousSocketRuntimeProvider;
  }
};

const executeMemoryTransaction = async (
  entry,
  callback,
  commandHandle,
) => {
  const beginPending = op_memory_batch_begin(
    activeRequestContextHandle(),
    memoryScopedScopeHandle(entry),
    entry.binding,
    entry.memoryKey,
    commandHandle,
  );
  let beginRes;
  try {
    beginRes = await beginPending;
  } catch (error) {
    syncFrozenTime();
    if (isMemoryStorageFailure(error)) {
      return await failMemoryEntry(entry, error);
    }
    throw error;
  }
  setTime(beginRes[1], beginRes[2]);
  return await runMemoryTxnWithBatch(entry, callback, commandHandle, beginRes[0], 0);
};

const buildWakeEvent = (memoryCall, stub) => {
  const kind = StringPrototypeTrim(String(memoryCall.kind ?? ""));
  const event = {
    type: kind,
    binding: String(memoryCall.binding ?? ""),
    key: String(memoryCall.key ?? ""),
  };
  ObjectDefineProperty(event, "stub", {
    __proto__: null,
    value: stub,
    enumerable: false,
    configurable: true,
    writable: false,
  });
  if (ObjectHasOwn(memoryCall, "handle")) {
    event.handle = String(memoryCall.handle ?? "");
  }
  if (kind === "message") {
    const raw = toArrayBytes(memoryCall.data);
    event.data = memoryCall.is_text === true ? core.decode(raw) : raw;
    event.isText = memoryCall.is_text === true;
    event.type = "socketmessage";
  } else if (kind === "close") {
    event.code = Number(memoryCall.code ?? 1000);
    event.reason = String(memoryCall.reason ?? "");
    event.type = "socketclose";
  }
  return event;
};

// Delivers a memory call (a socket message or close) to the worker's wake.
const invokeMemoryCall = async (memoryCall, env, worker) => {
  if (!memoryCall || typeof memoryCall !== "object") {
    throw new Error("memory invoke config is missing");
  }
  const binding = StringPrototypeTrim(String(memoryCall.binding ?? ""));
  const memoryKey = StringPrototypeTrim(String(memoryCall.key ?? ""));
  if (!binding || !memoryKey) {
    throw new Error("memory invoke requires binding and key");
  }
  if (!ObjectHasOwn(env, binding)) {
    throw new Error(`memory binding not declared for worker: ${binding}`);
  }
  const entry = ensureMemoryEntry(binding, memoryKey);
  const kind = String(memoryCall.kind ?? "");
  const socketRuntime = createMemorySocketRuntime(
    entry,
    false,
    // The host leaves the list out when it is empty.
    ObjectHasOwn(memoryCall, "socket_handles") ? memoryCall.socket_handles : undefined,
  );
  const current = currentRequestContext();
  const previousMemoryEntry = current.memoryEntry;
  const previousSocketRuntimeProvider = current.socketRuntimeProvider;
  current.socketRuntimeProvider = () => socketRuntime;
  current.memoryEntry = entry;
  try {
    if (
      kind === "message"
      || kind === "close"
    ) {
      const wakeMethod = worker?.wake;
      if (typeof wakeMethod !== "function") {
        throw new Error("worker does not define wake(event, env)");
      }
      const event = buildWakeEvent(memoryCall, createMemoryStub(binding, memoryKey));
      await ReflectApply(wakeMethod, worker, [event, env]);
      await gateMemoryOutput(entry, async () => undefined);
      return new Response(null, new ResponseInit(204, undefined));
    }
    throw new Error(`unsupported memory invoke kind: ${kind}`);
  } finally {
    current.memoryEntry = previousMemoryEntry;
    current.socketRuntimeProvider = previousSocketRuntimeProvider;
  }
};

const emitWaitUntilDone = (requestContext) => {
  syncFrozenTimeNow();
  const emitted = op_request_wait_until_finish(
    requestContext.completionHandle,
  );
  if (emitted === false) {
    return;
  }
  if (requestContext.memoryRequestScopeHandle > 0) {
    op_memory_request_scope_close(requestContext.memoryRequestScopeHandle);
    requestContext.memoryRequestScopeHandle = 0;
  }
  if (requestContext.requestContextHandle > 0) {
    op_request_context_close(requestContext.requestContextHandle);
    requestContext.requestContextHandle = 0;
  }
};

const storeResponseHeaders = (headers) => toHandle(op_http_headers_store(
  ArrayIsArray(headers) ? headers : [],
));

const emitResponseStart = (requestContext, status, headersHandle, staticChunk) => {
  syncFrozenTimeNow();
  return op_response_start(
    requestContext.completionHandle,
    status,
    headersHandle,
    staticChunk,
  );
};

const emitResponseChunk = async (requestContext, chunk) => {
  syncFrozenTimeNow();
  const bytes = toBytes(chunk);
  await op_response_write(requestContext.completionHandle, bytes);
  return bytes;
};

const waitForWaitUntils = async (requestContext) => {
  // The scheduler enforces the deadline from another thread, including while
  // JavaScript is stuck in a CPU loop. Include work registered by earlier work.
  const promises = requestContext.rootContext.waitUntilPromises;
  let completed = 0;
  while (completed < promises.length) {
    const batch = [];
    for (let i = completed; i < promises.length; i++) {
      ArrayPrototypePush(batch, promises[i]);
    }
    completed += batch.length;
    await SafePromiseAllSettled(batch);
  }
};

const errorText = (error) => String((error && (error.stack || error.message)) || error);

const trackWaitUntil = (requestContext, promise) => {
  op_request_wait_until_register(requestContext.completionHandle);
  const tracked = (async () => {
    let value;
    try {
      value = await promise;
    } catch (error) {
      await syncFrozenTime();
      try {
        consoleWarn("waitUntil promise rejected", errorText(error));
      } catch {
        // Ignore logging failures in isolate userland.
      }
      return { ok: false, error: errorText(error) };
    }
    await syncFrozenTime();
    return { ok: true, value };
  })();
  const root = requestContext.rootContext;
  ArrayPrototypePush(root.waitUntilPromises ??= [], tracked);
  return tracked;
};

// ctx.sleep, the same for every request.
async function sleep(millis) {
  await op_time_sleep(Number(millis) || 0);
  await syncFrozenTime();
}

// The deployment the host installed: the worker's bindings.
// Pre-initialized to an empty frozen binding set so binding-less workers can
// skip `installWorkerDeploymentHandle` on every cold start.
let workerDeployment = ObjectFreeze({
  __proto__: null,
  kv_bindings: EMPTY_HEADERS,
  memory_bindings: EMPTY_HEADERS,
  service_bindings: EMPTY_HEADERS,
});

// The requests still running, by request context handle, for
// dd.abortWorkerRequestHandle.
let inflightRequest;
const inflightRequests = new SafeMap();
let pendingWaitUntilCount = 0;
let activeCacheBypassStaleCount = 0;

dd.cacheBypassStale = () => (activeCacheBypassStaleCount > 0 || pendingWaitUntilCount > 0)
  && currentRequestContext(false)?.cacheBypassStale === true;

const setStartTimeForRequest = (nowMs, perfMs) => {
  if (inflightRequest === undefined && inflightRequests.size === 0 && pendingWaitUntilCount === 0) {
    setRequestStartTime(nowMs, perfMs);
  } else {
    setTime(nowMs, perfMs);
  }
};

// Abort commands run on this isolate after the current guest call returns.
const trackInflightRequest = (requestContext) => {
  if (!requestContext.inflight && requestContext.requestContextHandle > 0) {
    if (inflightRequest === undefined) inflightRequest = requestContext;
    else inflightRequests.set(requestContext.requestContextHandle, requestContext);
    requestContext.inflight = true;
  }
};

const cleanupRequestResources = (requestContext) => {
  if (requestContext.requestBodyStreamHandle > 0) {
    const streamHandle = requestContext.requestBodyStreamHandle;
    requestContext.requestBodyStreamHandle = 0;
    try {
      op_request_body_close(streamHandle);
    } catch {
    }
  }
  if (requestContext.packedBodyHandle > 0) {
    const packedHandle = requestContext.packedBodyHandle;
    requestContext.packedBodyHandle = 0;
    try {
      op_http_body_drop(packedHandle);
    } catch {
    }
  }
  if (requestContext.bypassTracked) {
    requestContext.bypassTracked = false;
    activeCacheBypassStaleCount -= 1;
  }
  if (requestContext.inflight) {
    if (inflightRequest === requestContext) inflightRequest = undefined;
    else inflightRequests.delete(requestContext.requestContextHandle);
    requestContext.inflight = false;
  }
};

const finishWaitUntilWork = (requestContext) => {
  if (requestContext.rootContext.waitUntilPromises === null) {
    emitWaitUntilDone(requestContext);
    return;
  }
  pendingWaitUntilCount += 1;
  const done = () => {
    pendingWaitUntilCount -= 1;
    emitWaitUntilDone(requestContext);
  };
  PromisePrototypeThen(waitForWaitUntils(requestContext), done, done);
};

const failRequestOutcome = (requestContext, error) => {
  cleanupRequestResources(requestContext);
  op_response_fail(
    requestContext.completionHandle,
    errorText(error),
  );
  finishWaitUntilWork(requestContext);
};

// Consumes a streamed or ReadableStream response body and completes the request.
const completeStreamOrAsyncResponse = async (
  requestContext,
  response,
  isWebSocketAcceptResponse,
  status,
  headers,
  staticBody,
) => {
  try {
    const streamResponse = requestContext.streamResponse;
    const maxResponseBodyBytes = requestContext.maxResponseBodyBytes;
    const bodyChunks = streamResponse ? null : [];
    let bodyLength = 0;
    let forwarded;
    const hasStaticBody = staticBody !== undefined && staticBody !== null && requestContext.method !== "HEAD";
    const aborted = hasStaticBody && isRequestAborted(requestContext);
    const staticChunk = hasStaticBody && !aborted ? toBytes(staticBody) : null;
    // Keep larger bodies on the chunked path without sending them across the bridge twice.
    const canAdmit = staticChunk !== null && byteLength(staticChunk) <= 64 * 1024;
    const staticAdmitted = streamResponse && emitResponseStart(
      requestContext, status, storeResponseHeaders(headers), canAdmit ? staticChunk : null,
    );
    if (staticBody !== undefined) {
      if (aborted) {
        throw AbortSignalPrototypeGetReason(requestSignalOf(requestContext));
      }
      if (staticChunk !== null && !staticAdmitted) {
        const chunk = staticChunk;
        const chunkLength = byteLength(chunk);
        if (chunkLength > 0) {
          if (streamResponse) {
            await emitResponseChunk(requestContext, chunk);
          } else {
            if (chunkLength > maxResponseBodyBytes) {
              throw new Error(`response body exceeded max_response_body_bytes (${maxResponseBodyBytes} bytes)`);
            }
            ArrayPrototypePush(bodyChunks, chunk);
            bodyLength = chunkLength;
          }
        }
      }
    } else {
      const responseBody = isWebSocketAcceptResponse ? null : ResponsePrototypeGetBody(response);
      const claim = responseBody !== null && requestContext.method !== "HEAD"
        ? claimNativeStream(
          responseBody,
          (source) =>
            source.response > 0
            || source.prepared > 0
            || source.incoming > 0
            || source.blob !== undefined,
        )
        : null;
      if (claim) {
        const source = claim.source;
        let preparedHandle = 0;
        try {
          let forwardSource;
          if (source.response > 0) {
            if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) {
              throw abortErrorForSignal(source.signal);
            }
            forwardSource = { __proto__: null, response: source.response };
          } else if (source.prepared > 0) {
            preparedHandle = source.take();
            forwardSource = { __proto__: null, prepared: preparedHandle };
          } else if (source.incoming > 0) {
            forwardSource = { __proto__: null, incoming: source.incoming };
          } else {
            forwardSource = { __proto__: null, blob: source.blob };
          }
          forwarded = await op_response_forward(
            requestContext.completionHandle,
            forwardSource,
            streamResponse,
            maxResponseBodyBytes,
          );
        } catch (error) {
          if (preparedHandle) op_http_body_drop(preparedHandle);
          if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) error = abortErrorForSignal(source.signal);
          claim.finish(error);
          throw error;
        } finally {
          if (source.incoming > 0) op_request_body_close(source.incoming);
          if (typeof source.finish === "function") source.finish();
        }
        claim.finish();
      } else if (responseBody !== null && requestContext.method === "HEAD") {
        // A HEAD reply exposes the same headers but must not consume a producer.
        ignoreRejection(streamPrimordials().ReadableStreamPrototypeCancel(responseBody));
      } else if (responseBody !== null) {
        const {
          ReadableStreamPrototypeGetReader,
          ReadableStreamDefaultReaderPrototypeCancel,
          ReadableStreamDefaultReaderPrototypeRead,
          ReadableStreamDefaultReaderPrototypeReleaseLock,
        } = streamPrimordials();
        const reader = ReadableStreamPrototypeGetReader(responseBody);
        // An aborted request stops reading its body, so a producer waiting
        // for more data cannot keep it, or its isolate, alive.
        const signal = requestSignalOf(requestContext);
        const cancelOnAbort = () => {
          ignoreRejection(ReadableStreamDefaultReaderPrototypeCancel(
            reader,
            AbortSignalPrototypeGetReason(signal),
          ));
        };
        AbortSignalPrototypeAddEventListener(signal, "abort", cancelOnAbort, ONCE);
        try {
          if (AbortSignalPrototypeGetAborted(signal)) {
            throw AbortSignalPrototypeGetReason(signal);
          }
          while (true) {
            const { done, value } = await ReadableStreamDefaultReaderPrototypeRead(reader);
            if (done) {
              break;
            }
            const chunk = toBytes(value);
            const chunkLength = byteLength(chunk);
            if (chunkLength === 0) {
              continue;
            }
            if (streamResponse) {
              await emitResponseChunk(requestContext, chunk);
            } else {
              if (bodyLength + chunkLength > maxResponseBodyBytes) {
                throw new Error(`response body exceeded max_response_body_bytes (${maxResponseBodyBytes} bytes)`);
              }
              ArrayPrototypePush(bodyChunks, chunk);
              bodyLength += chunkLength;
            }
          }
        } catch (error) {
          // Start cancellation without letting an uncooperative cancel callback
          // delay the size-limit failure delivered to the caller.
          ignoreRejection(ReadableStreamDefaultReaderPrototypeCancel(reader, error));
          throw error;
        } finally {
          AbortSignalPrototypeRemoveEventListener(signal, "abort", cancelOnAbort);
          ReadableStreamDefaultReaderPrototypeReleaseLock(reader);
        }
      }
    }

    const result = new WorkerResult(
      status,
      streamResponse ? 0 : storeResponseHeaders(headers),
      0,
    );
    if (!streamResponse) {
      result.bodyHandle = forwarded ?? op_http_body_store(
        concatByteChunks(bodyChunks, bodyLength),
      );
    }
    cleanupRequestResources(requestContext);
    op_response_complete(
      requestContext.completionHandle,
      Number(result.status ?? 200),
      toHandle(result.headersHandle),
      toHandle(result.bodyHandle),
    );
    finishWaitUntilWork(requestContext);
  } catch (error) {
    failRequestOutcome(requestContext, error);
  }
};

const tryCompleteFlatText = op_try_response_complete_stream_inline.tryFlatText;
const tryCompleteFlatTextDone = op_try_response_complete_stream_inline.tryFlatTextDone;
const tryCompleteCacheHit = op_try_response_complete_cache_hit_done.fast;
const tryCompleteKnownDone = op_try_response_complete_stream_inline.tryKnownDone;

// Completes a settled worker response, using the zero-stream inline path for
// buffered static responses and falling back to the async reader otherwise.
// The private compiled continuation may supply a proved default text/json body.
const flattenResponseHeaders = (headers) => {
  if (typeof headers === "string") {
    return headers;
  }
  if (!ArrayIsArray(headers) || headers.length === 0) {
    return "";
  }
  let out = "";
  for (let i = 0; i < headers.length; i++) {
    const pair = headers[i];
    if (!ArrayIsArray(pair) || pair.length < 2) {
      return null;
    }
    const name = String(pair[0]);
    const value = String(pair[1]);
    if (StringPrototypeIndexOf(name, "\0", 0) >= 0 || StringPrototypeIndexOf(value, "\0", 0) >= 0) {
      return null;
    }
    if (i > 0) {
      out += "\0";
    }
    out += name + "\0" + value;
  }
  return out;
};

const completeSettledResponse = (
  requestContext,
  response,
  provenDefaultText,
  provenKind = 0,
  provenStatus = 200,
  provenFlatHeaders = null,
) => {
  try {
    let staticBody = provenDefaultText;
    let headers = provenKind === 1
      ? defaultJsonResponseHeader
      : provenKind === 2
        ? defaultHtmlResponseHeader
        : provenKind === 3
          ? ""
          : provenKind === -1
            ? provenFlatHeaders
            : defaultTextResponseHeader;
    let status = provenStatus;
    let isWebSocketAcceptResponse = false;
    if (provenDefaultText === undefined) {
      if (requestContext.streamResponse) {
        staticBody = tryTakeDefaultResponseText(response);
        if (staticBody !== undefined) {
          const kind = getLastDefaultResponseKind();
          status = getLastDefaultResponseStatus();
          headers = kind === 1
            ? defaultJsonResponseHeader
            : kind === 2
              ? defaultHtmlResponseHeader
              : kind === 3
                ? ""
                : kind === -1
                  ? getLastDefaultResponseFlatHeaders()
                  : defaultTextResponseHeader;
        } else if (
          requestContext.requestBodyStreamHandle === 0
          && requestContext.method !== "HEAD"
          && !isRequestAborted(requestContext)
        ) {
          const cached = tryPeekCachedPreparedResponse(response);
          if (cached !== undefined) {
            const finish = requestContext.rootContext.waitUntilPromises === null;
            const hitHandle = cached.cacheHitHandle;
            let time = null;
            let delivered;
            if (hitHandle > 0) {
              const fast = tryCompleteCacheHit(
                requestContext.completionHandle, requestContext.requestContextHandle,
                requestContext.memoryRequestScopeHandle, hitHandle, finish ? 1 : 0,
              );
              delivered = fast ?? op_try_response_complete_cache_hit_done(
                requestContext.completionHandle, requestContext.requestContextHandle,
                requestContext.memoryRequestScopeHandle, hitHandle, finish ? 1 : 0,
              );
              if (delivered && !finish) markFrozenClockPending();
            } else {
              time = op_try_response_complete_prepared_inline(
                requestContext.completionHandle, requestContext.requestContextHandle,
                requestContext.memoryRequestScopeHandle, cached.status, cached.bodyHandle,
                finish ? 1 : 0, cached.flatHeaders,
              );
              delivered = time !== null;
            }
            if (delivered) {
              consumeCachedPreparedResponse(cached);
              cleanupRequestResources(requestContext);
              if (time !== null) setTime(time[0], time[1]);
              if (finish) {
                requestContext.memoryRequestScopeHandle = 0;
                requestContext.requestContextHandle = 0;
              } else {
                finishWaitUntilWork(requestContext);
              }
              return;
            }
          }
        }
      }
    } else if (!requestContext.streamResponse) {
      headers = provenKind === 1
        ? getDefaultJsonResponseHeaderPairs()
        : getDefaultTextResponseHeaderPairs();
    }
    if (staticBody === undefined) {
      const parent = response !== null && (typeof response === "object" || typeof response === "function")
        ? ObjectGetPrototypeOf(response) : null;
      const isResponse = parent === ResponsePrototype
        || (parent !== null && ObjectPrototypeIsPrototypeOf(ResponsePrototype, parent));
      isWebSocketAcceptResponse = !isResponse
        && response !== null
        && typeof response === "object"
        && response.__dd_websocket_accept === true;
      if (!isResponse && !isWebSocketAcceptResponse) {
        throw new Error("Worker fetch() must return a Response");
      }

      if (!isWebSocketAcceptResponse) {
        headers = getResponseHeaderPairs(response, requestContext.streamResponse);
      } else if (ObjectPrototypeIsPrototypeOf(HeadersPrototype, response.headers)) {
        headers = headerPairs(response.headers);
      } else {
        headers = headerPairs(new Headers(response.headers ?? undefined));
      }
      status = isWebSocketAcceptResponse
        ? Number(response.status ?? 101)
        : getResponseStatus(response);
      staticBody = isWebSocketAcceptResponse
        ? null
        : tryTakeStaticResponseBody(response);
    }

    if (requestContext.streamResponse && requestContext.requestBodyStreamHandle === 0
        && staticBody !== undefined) {
      const body = staticBody === null || requestContext.method === "HEAD" ? "" : staticBody;
      const text = typeof body === "string";
      const length = text ? body.length : byteLength(body);
      if (length <= 64 * 1024 && (!length || !isRequestAborted(requestContext))) {
        const finish = requestContext.rootContext.waitUntilPromises === null;
        if (finish && text && typeof headers === "string") {
          const known = headers === defaultTextResponseHeader
            ? 0
            : headers === defaultJsonResponseHeader
              ? 1
              : headers === defaultHtmlResponseHeader
                ? 2
                : headers === ""
                  ? 3
                  : -1;
          const completedDone = known >= 0
            ? tryCompleteKnownDone(
                requestContext.completionHandle,
                requestContext.requestContextHandle,
                requestContext.memoryRequestScopeHandle,
                status,
                known,
                body,
              )
            : tryCompleteFlatTextDone(
                requestContext.completionHandle,
                requestContext.requestContextHandle,
                requestContext.memoryRequestScopeHandle,
                status,
                headers,
                body,
              );
          if (completedDone) {
            cleanupRequestResources(requestContext);
            requestContext.memoryRequestScopeHandle = 0;
            requestContext.requestContextHandle = 0;
            return;
          }
        }
        const complete = text && typeof headers === "string"
          ? tryCompleteFlatText : op_try_response_complete_stream_inline;
        const time = complete(
          requestContext.completionHandle,
          requestContext.requestContextHandle,
          requestContext.memoryRequestScopeHandle,
          status,
          headers,
          body,
          finish,
        );
        if (time !== null) {
          cleanupRequestResources(requestContext);
          setTime(time[0], time[1]);
          if (finish) {
            requestContext.memoryRequestScopeHandle = 0;
            requestContext.requestContextHandle = 0;
          } else {
            finishWaitUntilWork(requestContext);
          }
          return;
        }
      }
    }

    if (requestContext.streamResponse && requestContext.requestBodyStreamHandle === 0
        && !isWebSocketAcceptResponse && staticBody === undefined
        && requestContext.method !== "HEAD" && !isRequestAborted(requestContext)) {
      const responseBody = ResponsePrototypeGetBody(response);
      if (responseBody !== null) {
        const flatHeaders = flattenResponseHeaders(headers);
        if (flatHeaders !== null) {
          const finish = requestContext.rootContext.waitUntilPromises === null;
          let completedTime = null;
          const taken = tryTakePreparedNativeStream(responseBody, (source) => {
            const time = op_try_response_complete_prepared_inline(
              requestContext.completionHandle,
              requestContext.requestContextHandle,
              requestContext.memoryRequestScopeHandle,
              status,
              source.prepared,
              finish ? 1 : 0,
              flatHeaders,
            );
            if (time === null) {
              return false;
            }
            source.take();
            completedTime = time;
            return true;
          });
          if (taken) {
            cleanupRequestResources(requestContext);
            setTime(completedTime[0], completedTime[1]);
            if (finish) {
              requestContext.memoryRequestScopeHandle = 0;
              requestContext.requestContextHandle = 0;
            } else {
              finishWaitUntilWork(requestContext);
            }
            return;
          }
        }
      }
    }

    if (!requestContext.streamResponse && staticBody !== undefined) {
      const maxResponseBodyBytes = requestContext.maxResponseBodyBytes;
      const finishWaitUntil = requestContext.rootContext.waitUntilPromises === null;
      let bodyStr = null;
      let bodyBytes = null;
      if (staticBody === null || requestContext.method === "HEAD") {
        bodyStr = "";
      } else {
        if (isRequestAborted(requestContext)) {
          throw AbortSignalPrototypeGetReason(requestSignalOf(requestContext));
        }
        if (typeof staticBody === "string") {
          if (staticBody.length * 3 <= maxResponseBodyBytes) {
            bodyStr = staticBody;
          } else {
            const encoded = core.encode(staticBody);
            if (byteLength(encoded) > maxResponseBodyBytes) {
              throw new Error(`response body exceeded max_response_body_bytes (${maxResponseBodyBytes} bytes)`);
            }
            bodyBytes = encoded;
          }
        } else {
          if (byteLength(staticBody) > maxResponseBodyBytes) {
            throw new Error(`response body exceeded max_response_body_bytes (${maxResponseBodyBytes} bytes)`);
          }
          bodyBytes = staticBody;
        }
      }

      cleanupRequestResources(requestContext);
      const time = bodyStr !== null
        ? op_response_complete_inline(
          requestContext.completionHandle,
          requestContext.requestContextHandle,
          requestContext.memoryRequestScopeHandle,
          status,
          headers,
          bodyStr,
          finishWaitUntil,
        )
        : op_response_complete_inline_bytes(
          requestContext.completionHandle,
          requestContext.requestContextHandle,
          requestContext.memoryRequestScopeHandle,
          status,
          headers,
          bodyBytes,
          finishWaitUntil,
        );
      setTime(time[0], time[1]);
      if (finishWaitUntil) {
        requestContext.memoryRequestScopeHandle = 0;
        requestContext.requestContextHandle = 0;
      } else {
        finishWaitUntilWork(requestContext);
      }
      return;
    }

    if (typeof headers === "string") {
      headers = provenDefaultText === undefined
        ? getResponseHeaderPairs(response)
        : (provenKind === 1 ? getDefaultJsonResponseHeaderPairs() : getDefaultTextResponseHeaderPairs());
    }
    if (!requestContext.streamResponse) syncFrozenTimeNow();
    trackInflightRequest(requestContext);
    completeStreamOrAsyncResponse(
      requestContext,
      response,
      isWebSocketAcceptResponse,
      status,
      headers,
      staticBody,
    );
  } catch (error) {
    failRequestOutcome(requestContext, error);
  }
};

class ExecutionContext {
  #requestContext;
  constructor(requestId, requestContext) {
    this.requestId = requestId;
    this.#requestContext = requestContext;
  }
  get signal() {
    return requestSignalOf(this.#requestContext);
  }
  waitUntil(promise) {
    const ctx = ObjectPrototypeIsPrototypeOf(ExecutionContextPrototype, this)
      ? this.#requestContext
      : currentRequestContext();
    return trackWaitUntil(ctx, promise);
  }
}
const ExecutionContextPrototype = ExecutionContext.prototype;
const executionContextParent = ObjectGetPrototypeOf(ExecutionContextPrototype);
ExecutionContextPrototype.sleep = sleep;

// One request: its context, the worker run under it, and the report of how
// it went.
const executeWorker = (
  requestContext, url, headers, inputRequestId, body, memoryCall, knownMethod, projectRequestUrl,
  proveDefaultText,
) => {
  const deployment = workerDeployment;
  if (deployment === null) {
    throw new Error("Worker deployment config is not installed");
  }
  const worker = dd.worker;
  if (worker === undefined) {
    throw new Error("Worker is not installed");
  }
  if (requestContext.cacheBypassStale) {
    activeCacheBypassStaleCount += 1;
    requestContext.bypassTracked = true;
  }
  const previous = asyncContext.enterWorkerRequest(requestContext);
  try {
    const env = worker === installedWorker
      ? installedWorkerEnv ??= workerEnv(worker, deployment)
      : workerEnv(worker, deployment);
    let outcome;
    if (memoryCall) {
      outcome = invokeMemoryCall(memoryCall, env, worker);
    } else {
      const streamHandle = requestContext.requestBodyStreamHandle;
      let requestBody;
      if (streamHandle > 0) {
        requestBody = () => createRequestBodyStream(streamHandle);
      } else if (typeof body === "string") {
        requestBody = body;
      } else if (typeof body === "number" && body > 0) {
        requestContext.packedBodyHandle = body;
        requestBody = createManagedPreparedInnerBody(requestContext);
      } else if (body) {
        requestBody = ArrayBufferIsView(body) ? body : () => body;
      } else {
        requestBody = undefined;
      }
      const method = requestContext.method || "GET";
      const liveFetch = projectRequestUrl && requestBody === undefined
        && worker === installedWorker && workerFetchProjection !== null
        ? peekRequestProjection(worker, ExecutionContextPrototype, executionContextParent)
        : undefined;
      let request, ctx;
      if (
        liveFetch !== undefined
        && workerFetchProjection.has(liveFetch)
        && globalThis.URL === URL
      ) {
        request = { url };
      } else {
        request = fromHostRequest(
          url,
          method,
          requestBody,
          headers,
          () => requestSignalOf(requestContext),
          knownMethod,
        );
        ctx = new ExecutionContext(inputRequestId, requestContext);
      }
      outcome = worker.fetch(request, env, ctx);
    }
    if (proveDefaultText && requestContext.streamResponse) {
      const text = tryTakeDefaultResponseText(outcome, true);
      if (text !== undefined) {
        const kind = getLastDefaultResponseKind();
        const status = getLastDefaultResponseStatus();
        const flatHeaders = kind === -1 ? getLastDefaultResponseFlatHeaders() : null;
        if (
          requestContext.rootContext.waitUntilPromises === null
          && requestContext.requestBodyStreamHandle === 0
          && !requestContext.inflight
          && requestContext.method !== "HEAD"
          && text.length <= 64 * 1024
          && (!text.length || !isRequestAborted(requestContext))
          && (kind >= 0
            ? tryCompleteKnownDone(
                requestContext.completionHandle,
                requestContext.requestContextHandle,
                0,
                status,
                kind,
                text,
              )
            : tryCompleteFlatTextDone(
                requestContext.completionHandle,
                requestContext.requestContextHandle,
                0,
                status,
                flatHeaders,
                text,
              ))
        ) {
          if (requestContext.packedBodyHandle > 0) {
            const packedHandle = requestContext.packedBodyHandle;
            requestContext.packedBodyHandle = 0;
            op_http_body_drop(packedHandle);
          }
          if (requestContext.bypassTracked) {
            requestContext.bypassTracked = false;
            activeCacheBypassStaleCount -= 1;
          }
          requestContext.requestContextHandle = 0;
          return;
        }
        completeSettledResponse(requestContext, undefined, text, kind, status, flatHeaders);
        return;
      }
    }
    if (
      outcome !== null
      && (typeof outcome === "object" || typeof outcome === "function")
      && typeof outcome.then === "function"
    ) {
      trackInflightRequest(requestContext);
      const promise = op_is_promise(outcome) ? outcome : PromiseResolve(outcome);
      PromisePrototypeThen(
        promise,
        (response) => completeSettledResponse(requestContext, response),
        (error) => failRequestOutcome(requestContext, error),
      );
    } else {
      completeSettledResponse(requestContext, outcome);
    }
  } catch (error) {
    failRequestOutcome(requestContext, error);
  } finally {
    asyncContext.restoreRequest(previous);
  }
};

// Takes the worker module's namespace once it has evaluated.
dd.installWorker = (workerModule, fetchProjectionSource) => {
  const worker = workerModule.default;
  if (worker === undefined) {
    throw new Error("Worker must export default");
  }
  if (typeof worker !== "object" || worker === null) {
    throw new Error("Default export must be an object");
  }
  const fetch = worker.fetch;
  if (typeof fetch !== "function") {
    throw new Error("Default export must define fetch(request, env, ctx)");
  }
  dd.worker = worker;
  installedWorker = worker;
  installedWorkerEnv = null;
  workerFetchProjection = null;
  if (requestProjectionEnabled && typeof fetchProjectionSource === "string") {
    try {
      // Capture the existing validation result without adding another Get or
      // keeping a replaced method alive. The hot path still checks live shape.
      if (FunctionPrototypeToString(fetch) === fetchProjectionSource) {
        const witness = new SafeWeakSet();
        witness.add(fetch);
        workerFetchProjection = witness;
      }
    } catch {
      // Projection is optional, including when allocating its witness fails.
    }
  }
};

dd.executeWorkerHandle = (requestHandle) => {
  const handle = Number(requestHandle);
  const descriptor = op_request_invocation_take(handle);
  if (descriptor === null || descriptor === undefined) {
    throw new Error(`Request handle ${requestHandle} is unavailable`);
  }
  setStartTimeForRequest(descriptor[14], descriptor[15]);
  const bodyHandle = descriptor[6];
  const body = bodyHandle > 0 ? fromBlobRef(op_blob_take_http_body(bodyHandle), "") : null;
  executeWorker(new RequestContext(
    descriptor[0], null, descriptor[1], descriptor[2], descriptor[3],
    descriptor[5], descriptor[10], descriptor[16],
    descriptor[11], descriptor[9], descriptor[8],
  ), descriptor[12], descriptor[7], descriptor[13], body, descriptor[4]);
};

dd.executeWorkerDirect = (
  requestId,
  requestContextHandle,
  completionHandle,
  memoryRequestScopeHandle,
  requestBodyStreamHandle,
  flags,
  maxResponseBodyBytes,
  maxRequestBodyBytes,
  nowMs,
  perfMs,
  methodCode,
  url,
  inputRequestId,
  method,
  headers,
) => {
  setStartTimeForRequest(nowMs, perfMs);
  const normalizedMethod = method ?? DIRECT_METHODS[methodCode];
  const bodyHandle = flags >>> 3;
  executeWorker(new RequestContext(
    requestId, null, requestContextHandle, completionHandle, memoryRequestScopeHandle,
    requestBodyStreamHandle, maxRequestBodyBytes, (flags & 2) !== 0,
    normalizedMethod, maxResponseBodyBytes, (flags & 1) !== 0,
  ), url, headers ?? EMPTY_HEADERS, inputRequestId ?? requestId, bodyHandle > 0 ? bodyHandle : null, null,
  method == null && normalizedMethod !== undefined, (flags & 4) !== 0,
  requestBodyStreamHandle === 0 && memoryRequestScopeHandle === 0 && packedDefaultTextEnabled);
};

let packedDefaultTextEnabled = true;
dd.configurePackedDefaultText = (enabled) => {
  packedDefaultTextEnabled = enabled === true;
};

const takePendingRequestBodyFast = op_take_pending_request_body.fast;

// DD calls this entry for a buffered or bodyless request with a known method
// and no memory scope. Body-capable methods read small UTF-8 bodies inline via
// the borrowed fast op or fall back to a staged prepared body handle.
dd.executeWorkerPacked = (
  requestId,
  requestContextHandle,
  completionHandle,
  flags,
  maxResponseBodyBytes,
  maxRequestBodyBytes,
  nowMs,
  perfMs,
  methodCode,
  url,
  inputRequestId,
  headers,
) => {
  setStartTimeForRequest(nowMs, perfMs);
  const method = DIRECT_METHODS[methodCode];
  let body = null;
  if (methodCode !== 0 && methodCode !== 2) {
    const fast = takePendingRequestBodyFast();
    if (typeof fast === "string") {
      body = fast;
    } else if (fast === undefined || fast === false) {
      const handle = op_take_pending_request_body();
      if (handle > 0) body = handle;
    }
  }
  executeWorker(new RequestContext(
    requestId, null, requestContextHandle, completionHandle, 0, 0,
    maxRequestBodyBytes, (flags & 2) !== 0, method, maxResponseBodyBytes, (flags & 1) !== 0,
  ), url, headers ?? EMPTY_HEADERS, inputRequestId ?? requestId, body, null,
  method !== undefined, (flags & 4) !== 0, packedDefaultTextEnabled);
};

const listOf = (input) => (ArrayIsArray(input) ? input : []);
const trimmed = (value) => StringPrototypeTrim(String(value ?? ""));

// The non-empty names in a deployment's list of bindings. A KV binding's
// env name is its binding name.
const bindingNames = (input) => {
  const entries = listOf(input);
  const names = [];
  for (let i = 0; i < entries.length; i++) {
    const name = trimmed(entries[i]);
    if (name.length > 0) {
      ArrayPrototypePush(names, name);
    }
  }
  return ObjectFreeze(names);
};

// A deployment's `{ binding, service }` service bindings as
// [env name, target worker] pairs.
const serviceBindingPairs = (input) => {
  const entries = listOf(input);
  const pairs = [];
  for (let i = 0; i < entries.length; i++) {
    const envName = trimmed(entries[i]?.binding);
    const targetWorker = trimmed(entries[i]?.service);
    if (envName.length > 0 && targetWorker.length > 0) {
      ArrayPrototypePush(pairs, ObjectFreeze([envName, targetWorker]));
    }
  }
  return ObjectFreeze(pairs);
};

dd.installWorkerDeploymentHandle = (deploymentHandle) => {
  const payload = op_worker_deployment_take(Number(deploymentHandle));
  if (payload === null || payload === undefined) {
    throw new Error(`Worker deployment handle ${deploymentHandle} is unavailable`);
  }
  workerDeployment = ObjectFreeze({
    __proto__: null,
    kv_bindings: bindingNames(payload.kv_bindings),
    memory_bindings: bindingNames(payload.memory_bindings),
    service_bindings: serviceBindingPairs(payload.service_bindings),
  });
  installedWorkerEnv = null;
};

dd.abortWorkerRequestHandle = (requestContextHandle) => {
  const handle = toHandle(requestContextHandle);
  if (handle === 0) {
    return false;
  }
  const inflight = inflightRequest?.requestContextHandle === handle
    ? inflightRequest : inflightRequests.get(handle);
  if (!inflight) {
    return false;
  }
  if (inflight.requestBodyStreamHandle > 0) {
    try {
      op_request_body_close(inflight.requestBodyStreamHandle);
    } catch {
    }
  }
  if (inflight.requestContextHandle > 0) {
    try {
      op_request_context_cancel(inflight.requestContextHandle);
    } catch {
    }
  }
  if (inflight.memoryRequestScopeHandle > 0) {
    try {
      op_memory_request_scope_close(inflight.memoryRequestScopeHandle);
    } catch {
    }
  }
  const abortReason = new Error("Request aborted by caller");
  inflight.aborted = true;
  inflight.abortReason = abortReason;
  if (inflight.controller !== null) {
    AbortControllerPrototypeAbort(inflight.controller, abortReason);
  }
  return true;
};
