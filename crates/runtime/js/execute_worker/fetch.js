const abortErrorForSignal = (signal) => AbortSignalPrototypeGetReason(signal);

const readFetchBody = async (request, signal, current) => {
  const maxBytes = current.maxRequestBodyBytes;
  if (AbortSignalPrototypeGetAborted(signal)) {
    const error = abortErrorForSignal(signal);
    const body = RequestPrototypeGetBody(request);
    if (body !== null) {
      ignoreRejection(streamPrimordials().ReadableStreamPrototypeCancel(body, error));
    }
    throw error;
  }
  const value = takeStaticRequest(request);
  if (value === null) return 0;
  if (value !== undefined) {
    return op_upload_store(typeof value === "string" ? { text: value } : { bytes: value }, maxBytes);
  }
  const body = RequestPrototypeGetBody(request);
  const claim = claimNativeStream(
    body,
    (source) =>
      source.blob !== undefined
      || source.incoming > 0
      || source.prepared > 0
      || source.response > 0,
  );
  if (claim) {
    const source = claim.source;
    const incomingId = source.incoming;
    const responseId = source.response;
    const stop = incomingId
      ? () => op_request_body_close(incomingId)
      : responseId
      ? () => source.finish()
      : null;
    try {
      if (stop) AbortSignalPrototypeAddEventListener(signal, "abort", stop, ONCE);
      let handle;
      if (incomingId) {
        handle = await op_upload_incoming(incomingId, maxBytes);
      } else if (responseId) {
        if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) {
          throw abortErrorForSignal(source.signal);
        }
        handle = await op_upload_response(responseId, maxBytes);
      } else if (source.prepared > 0) {
        const preparedId = source.take();
        try {
          handle = op_upload_store({ __proto__: null, prepared: preparedId }, maxBytes);
        } catch (error) {
          op_http_body_drop(preparedId);
          throw error;
        }
      } else {
        handle = op_upload_store({ __proto__: null, blob: source.blob }, maxBytes);
      }
      if (AbortSignalPrototypeGetAborted(signal)) {
        op_http_body_drop(handle);
        throw abortErrorForSignal(signal);
      }
      claim.finish();
      return handle;
    } catch (error) {
      if (source.signal && AbortSignalPrototypeGetAborted(source.signal)) error = abortErrorForSignal(source.signal);
      if (AbortSignalPrototypeGetAborted(signal)) error = abortErrorForSignal(signal);
      claim.finish(error);
      throw error;
    } finally {
      if (stop) {
        AbortSignalPrototypeRemoveEventListener(signal, "abort", stop);
        stop();
      } else if (typeof source.finish === "function") {
        source.finish();
      }
    }
  }
  const {
    ReadableStreamPrototypeGetReader,
    ReadableStreamDefaultReaderPrototypeCancel,
    ReadableStreamDefaultReaderPrototypeRead,
    ReadableStreamDefaultReaderPrototypeReleaseLock,
  } = streamPrimordials();
  const reader = ReadableStreamPrototypeGetReader(body);
  const cancel = (error) => {
    ignoreRejection(ReadableStreamDefaultReaderPrototypeCancel(reader, error));
  };
  const onAbort = () => cancel(abortErrorForSignal(signal));
  const upload = op_upload_begin(current.requestContextHandle, maxBytes);
  try {
    AbortSignalPrototypeAddEventListener(signal, "abort", onAbort, ONCE);
    if (AbortSignalPrototypeGetAborted(signal)) throw abortErrorForSignal(signal);
    for (;;) {
      const { value, done } = await raceAbortSignal(
        ReadableStreamDefaultReaderPrototypeRead(reader),
        signal,
      );
      if (done) break;
      const chunk = toBytes(value);
      op_upload_append(upload, chunk);
    }
    return op_upload_finish(upload, true);
  } catch (error) {
    op_upload_finish(upload, false);
    cancel(error);
    throw error;
  } finally {
    AbortSignalPrototypeRemoveEventListener(signal, "abort", onAbort);
    ReadableStreamDefaultReaderPrototypeReleaseLock(reader);
  }
};

const normalizeFetchInput = async (request) => {
  const url = RequestPrototypeGetUrl(request);
  if (!StringPrototypeStartsWith(url, "http:") && !StringPrototypeStartsWith(url, "https:")) {
    throw new TypeError("fetch requires an http(s) URL in this runtime");
  }
  const current = currentRequestContext();
  const signal = AbortSignalAny(new SafeArrayIterator([
    RequestPrototypeGetSignal(request),
    requestSignalOf(current),
  ]));
  const headers = headerPairs(RequestPrototypeGetHeaders(request));
  const body = await readFetchBody(request, signal, current);
  return new NormalizedFetch(
    RequestPrototypeGetMethod(request),
    url,
    headers,
    body,
    signal,
    RequestPrototypeGetRedirect(request),
  );
};

const HOST_FETCH_REDIRECT_STATUSES = new SafeSet([301, 302, 303, 307, 308]);
const HOST_FETCH_MAX_REDIRECTS = 10;

const raceAbortSignal = (promise, signal) => {
  if (!signal) {
    return promise;
  }
  if (AbortSignalPrototypeGetAborted(signal)) {
    ignoreRejection(promise);
    return PromiseReject(abortErrorForSignal(signal));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      cleanup();
      reject(abortErrorForSignal(signal));
    };
    const cleanup = () => {
      AbortSignalPrototypeRemoveEventListener(signal, "abort", onAbort);
    };
    AbortSignalPrototypeAddEventListener(signal, "abort", onAbort, ONCE);
    PromisePrototypeThen(
      promise,
      (value) => {
        cleanup();
        resolve(value);
      },
      (error) => {
        cleanup();
        reject(error);
      },
    );
  });
};

// A worker's fetch under the request context `current`, following
// redirects the way its redirect mode asks.
const scopedFetch = async (current, request) => {
  const normalized = await normalizeFetchInput(request);
  const ctx = current.requestContextHandle;
  let handle;
  try {
    try {
      handle = await op_http_prepare(ctx, normalized.method, normalized.url, normalized.headers, normalized.body);
    } finally {
      await syncFrozenTime();
    }
    let url = normalized.url;
    for (let hops = 0; ; hops++) {
      if (AbortSignalPrototypeGetAborted(normalized.signal)) throw abortErrorForSignal(normalized.signal);
      const sent = op_http_fetch(ctx, handle, undefined);
      let fetched;
      try {
        fetched = await raceAbortSignal(sent, normalized.signal);
      } catch (error) {
        PromisePrototypeThen(sent, (late) => op_http_response_close(late.body_handle), noop);
        throw error;
      }
      setTime(fetched.boundary_now_ms, fetched.boundary_perf_ms);
      const response = hostFetchResponse(fetched, url, normalized.method, hops > 0 ? normalized.url : undefined, normalized.signal);
      const status = fetched.status;
      if (normalized.redirect === "manual" || !HOST_FETCH_REDIRECT_STATUSES.has(status)) return response;
      const location = HeadersPrototypeGet(ResponsePrototypeGetHeaders(response), "location");
      if (!location) return response;
      const body = ResponsePrototypeGetBody(response);
      if (body !== null) await streamPrimordials().ReadableStreamPrototypeCancel(body);
      if (normalized.redirect === "error") throw new TypeError(`host fetch redirect blocked: ${status}`);
      if (hops >= HOST_FETCH_MAX_REDIRECTS) throw new TypeError("host fetch exceeded redirect limit");
      try {
        url = await raceAbortSignal(op_http_redirect(ctx, handle, status, location), normalized.signal);
      } finally {
        await syncFrozenTime();
      }
    }
  } finally {
    op_http_body_drop(normalized.body);
    if (handle) op_http_fetch_close(handle);
  }
};

// Fast direct GET fetch for plain canonical http(s) URL strings with no init
// options: fuses prepare + send into a single `op_http_fetch` call and skips
// Request/AbortSignal construction. Falls into the redirect loop seamlessly
// if the origin replies with a redirect status.
const scopedDirectGetFetch = async (current, initialUrl) => {
  if (current.aborted) {
    throw current.abortReason;
  }
  const ctx = current.requestContextHandle;
  let fetched;
  try {
    fetched = await op_http_fetch(ctx, 0, initialUrl);
  } catch (error) {
    syncFrozenTime();
    if (current.aborted) {
      throw current.abortReason;
    }
    throw error;
  }
  setTime(fetched.boundary_now_ms, fetched.boundary_perf_ms);
  const handle = fetched.prepared_handle ?? 0;
  if (handle === 0) {
    return hostFetchResponse(fetched, initialUrl, "GET", undefined, undefined);
  }
  try {
    let url = initialUrl;
    for (let hops = 0; ; hops++) {
      const response = hostFetchResponse(
        fetched,
        url,
        "GET",
        hops > 0 ? initialUrl : undefined,
        undefined,
      );
      const status = fetched.status;
      if (!HOST_FETCH_REDIRECT_STATUSES.has(status)) return response;
      const location = HeadersPrototypeGet(ResponsePrototypeGetHeaders(response), "location");
      if (!location) return response;
      const body = ResponsePrototypeGetBody(response);
      if (body !== null) await streamPrimordials().ReadableStreamPrototypeCancel(body);
      if (hops >= HOST_FETCH_MAX_REDIRECTS) {
        throw new TypeError("host fetch exceeded redirect limit");
      }
      try {
        url = await op_http_redirect(ctx, handle, status, location);
      } finally {
        await syncFrozenTime();
      }
      if (current.aborted) {
        throw current.abortReason;
      }
      try {
        fetched = await op_http_fetch(ctx, handle, undefined);
      } catch (error) {
        syncFrozenTime();
        if (current.aborted) {
          throw current.abortReason;
        }
        throw error;
      }
      setTime(fetched.boundary_now_ms, fetched.boundary_perf_ms);
    }
  } finally {
    op_http_fetch_close(handle);
  }
};

// The global fetch (web/init.js) calls dd.hostFetch. A fetch from a memory
// call goes out in order with the memory entry's other output.
dd.hostFetch = async (inputValue, initValue = undefined) => {
  if (
    typeof inputValue === "string"
    && initValue === undefined
    && isFastCanonicalHttpUrl(inputValue)
  ) {
    const current = currentRequestContext(false);
    if (!current) {
      throw new TypeError("fetch is only available while handling a request");
    }
    if (current.memoryEntry) {
      return await gateMemoryOutput(
        current.memoryEntry,
        () => scopedDirectGetFetch(current, inputValue),
      );
    }
    return await scopedDirectGetFetch(current, inputValue);
  }
  const request = new Request(inputValue, initValue);
  const current = currentRequestContext(false);
  if (StringPrototypeStartsWith(RequestPrototypeGetUrl(request), "blob:")) {
    const signal = RequestPrototypeGetSignal(request);
    return blobFetchResponse(request, current
      ? AbortSignalAny(new SafeArrayIterator([signal, requestSignalOf(current)]))
      : signal);
  }
  if (!current) {
    throw new TypeError("fetch is only available while handling a request");
  }
  if (current.memoryEntry) {
    return await gateMemoryOutput(
      current.memoryEntry,
      () => scopedFetch(current, request),
    );
  }
  return await scopedFetch(current, request);
};
