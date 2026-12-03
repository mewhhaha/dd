// A buffered response keeps its bytes or string until a worker actually asks
// for the body stream. The dispatcher can consume it directly.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const H = core.loadExtScript("ext:web/headers.js");
  const B = core.loadExtScript("ext:web/body.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const c = idl.converters;
  const brand = idl.brand;
  const body = p.Symbol("response body");
  const mime = p.Symbol("response MIME");
  const slot = p.Symbol("response state");
  const consumedText = p.Symbol("consumed response text");
  const jsonBody = p.Symbol("json response body");
  const empty = new p.Uint8Array();
  const RECORD = p.ObjectFreeze(p.ObjectCreate(null));
  const defaults = { __proto__: null, status: 200, statusText: "" };
  function CachedPreparedPayload(status, flatHeaders, bodyHandle, nullBody, materialize) {
    this.status = status;
    this.flatHeaders = flatHeaders;
    this.bodyHandle = bodyHandle;
    this.nullBody = nullBody;
    this.consumed = false;
    this.materialize = materialize;
  }
  CachedPreparedPayload.prototype = RECORD;
  function CachedPreparedState(status, flatHeaders, bodyHandle, nullBody, materialize) {
    this.inner = null;
    this.guard = "response";
    this.headers = null;
    this.text = null;
    this.contentType = null;
    this.cached = new CachedPreparedPayload(
      status,
      flatHeaders,
      bodyHandle,
      nullBody,
      materialize,
    );
  }
  CachedPreparedState.prototype = RECORD;
  const textType = "text/plain;charset=UTF-8";
  const jsonType = "application/json";
  const textHeader = "content-type\0text/plain;charset=UTF-8";
  const jsonHeader = "content-type\0application/json";
  const initOf = idl.createDictionaryConverter("ResponseInit", [
    { key: "headers", converter: c.HeadersInit },
    { key: "status", converter: c["unsigned short"], defaultValue: 200 },
    { key: "statusText", converter: c.ByteString, defaultValue: "" },
  ]);
  function nullBodyStatus(status) {
    return status === 101 || status === 204 || status === 205 || status === 304;
  }
  function newInnerResponse(status = 200, statusMessage = "") {
    return {
      __proto__: null,
      status,
      statusMessage,
      type: "default",
      urlList: [],
      headerList: [],
      body: null,
    };
  }
  function state(self) {
    idl.assertBranded(self, Response.prototype);
    return self[slot];
  }
  function wrap(self, inner, guard, text, contentType) {
    self[brand] = brand;
    self[slot] = { __proto__: null, inner, guard, headers: null, text, contentType };
    return self;
  }
  function fromInnerResponse(inner, guard) {
    return wrap(idl.createBranded(Response), inner, guard, null, null);
  }
  function createCachedPreparedResponse(status, flatHeaders, bodyHandle, nullBody, materialize) {
    const self = idl.createBranded(Response);
    self[slot] = new CachedPreparedState(status, flatHeaders, bodyHandle, nullBody, materialize);
    return self;
  }
  function peekCachedPreparedPayload(response) {
    return response[slot].cached;
  }
  // Buffered default text only needs its string and inferred content type
  // until a caller asks for mutable headers or an actual body.
  function materializeInner(s) {
    if (s.inner === null && s.cached !== undefined && s.cached !== null) {
      const cached = s.cached;
      s.cached = null;
      s.inner = cached.materialize(cached);
    }
    return (s.inner ??= newInnerResponse());
  }
  function content(s) {
    const inner = materializeInner(s);
    if (s.text !== null) {
      inner.body = s.text === consumedText
        ? new B.InnerBody({ body: empty, consumed: true })
        : B.extractBody(s.text).body;
      s.text = null;
    }
    return inner.body;
  }
  function headerList(s) {
    const list = materializeInner(s).headerList;
    if (s.contentType !== null) {
      H.appendHeader(list, ["content-type", s.contentType]);
      s.contentType = null;
    }
    return list;
  }
  function initialize(self, value, init, type) {
    const options = init == null ? defaults : initOf(init);
    const status = options.status;
    if (status !== 101 && (status < 200 || status > 599))
      throw new p.RangeError("Response status must be 101 or between 200 and 599");
    if (options.statusText !== "" && p.RegExpPrototypeTest(/[^\t\x20-\x7e\x80-\xff]/, options.statusText))
      throw new p.TypeError("Invalid response status text");
    const inner = newInnerResponse(status, options.statusText);
    wrap(self, inner, "response", null, null);
    if (options.headers !== undefined) H.appendConvertedHeaders(inner.headerList, options.headers);
    if (value !== null) {
      if (nullBodyStatus(status))
        throw new p.TypeError("Response with null body status cannot have body");
      if (typeof value === "string") {
        self[slot].text = value;
        type ??= textType;
      } else {
        const result = B.extractBody(value);
        inner.body = result.body;
        type ??= result.contentType;
      }
      if (options.headers === undefined && (type === textType || type === jsonType)) {
        self[slot].contentType = type;
      } else if (
        type !== null &&
        (!inner.headerList.length || H.getHeader(inner.headerList, "content-type") === null)
      )
        H.appendHeader(inner.headerList, ["content-type", type]);
    }
    return self;
  }
  class Response {
    constructor(value = null, init = undefined) {
      if (typeof value === "string" && (init == null || init === jsonBody)) {
        this[brand] = brand;
        this[slot] = {
          __proto__: null,
          inner: null,
          guard: "response",
          headers: null,
          text: value,
          contentType: init === jsonBody ? jsonType : textType,
        };
      } else {
        initialize(this, c["BodyInit_DOMString?"](value), init, null);
      }
    }
    static error() {
      const inner = newInnerResponse(0);
      inner.type = "error";
      return fromInnerResponse(inner, "immutable");
    }
    static redirect(url, status = 302) {
      idl.requiredArguments(arguments.length, 1, "Response.redirect");
      url = c.USVString(url);
      status = c["unsigned short"](status);
      url = core.ops.op_request_url(url);
      if (!(status === 301 || status === 302 || status === 303 || status === 307 || status === 308))
        throw new p.RangeError("Invalid redirect status code: " + status);
      const inner = newInnerResponse(status);
      H.appendHeader(inner.headerList, ["location", url]);
      return fromInnerResponse(inner, "immutable");
    }
    static json(data, init = undefined) {
      const text = p.JSONStringify(data);
      if (text === undefined) throw new p.TypeError("Value is not JSON serializable");
      if (init == null) return new Response(text, jsonBody);
      return initialize(idl.createBranded(Response), text, init, jsonType);
    }
    get [mime]() {
      const s = this[slot];
      const header = s.contentType ?? H.getHeader(materializeInner(s).headerList, "content-type");
      return header === null ? null : core.ops.op_body_mime(header);
    }
    get [body]() {
      return content(this[slot]);
    }
    get type() {
      return state(this).inner?.type ?? "default";
    }
    get url() {
      const urls = state(this).inner?.urlList;
      if (!urls?.length) return "";
      const url = core.ops.op_request_url(urls[urls.length - 1]);
      const index = p.StringPrototypeIndexOf(url, "#");
      return index < 0 ? url : p.StringPrototypeSlice(url, 0, index);
    }
    get redirected() {
      return (state(this).inner?.urlList.length ?? 0) > 1;
    }
    get status() {
      const s = state(this);
      return s.inner !== null ? s.inner.status : s.cached ? s.cached.status : 200;
    }
    get ok() {
      const s = state(this);
      const n = s.inner !== null ? s.inner.status : s.cached ? s.cached.status : 200;
      return n >= 200 && n < 300;
    }
    get statusText() {
      return state(this).inner?.statusMessage ?? "";
    }
    get headers() {
      const s = state(this);
      return (s.headers ??= H.headersFromHeaderList(headerList(s), s.guard));
    }
    clone() {
      const s = state(this);
      const original = s.cached ? materializeInner(s) : s.inner;
      if (s.text === consumedText || original?.body?.unusable()) throw new p.TypeError("Body is unusable");
      if (original === null) return wrap(idl.createBranded(Response), null, s.guard, s.text, s.contentType);
      const inner = newInnerResponse(original.status, original.statusMessage);
      inner.type = original.type;
      inner.headerList = p.ArrayPrototypeMap(original.headerList, (pair) => [pair[0], pair[1]]);
      inner.urlList = p.ArrayPrototypeSlice(original.urlList);
      inner.body = original.body?.clone() ?? null;
      const result = fromInnerResponse(inner, s.guard);
      result[slot].text = s.text;
      result[slot].contentType = s.contentType;
      return result;
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(Response.prototype, this),
          keys: [
            "body",
            "bodyUsed",
            "headers",
            "ok",
            "redirected",
            "status",
            "statusText",
            "type",
            "url",
          ],
        }),
        options,
      );
    }
  }
  idl.configureInterface(Response);
  B.mixinBody(Response.prototype, body, mime);
  c.Response = idl.createInterfaceConverter("Response", Response.prototype);
  const responsePrototype = Response.prototype;
  const borrowResponseState = core.ops.__asyncContextAccessor;
  const textStateWitness = typeof borrowResponseState === "function"
    ? new Response("")[slot] : undefined;
  const cachedStateWitness = typeof borrowResponseState === "function"
    ? new CachedPreparedState(200, "", 0, false, null) : undefined;
  let lastDefaultResponseKind = 0;
  function getLastDefaultResponseKind() {
    return lastDefaultResponseKind;
  }
  function tryPeekCachedPreparedResponse(response) {
    if (cachedStateWitness === undefined) return undefined;
    const s = borrowResponseState(
      4, response, responsePrototype, brand, slot, cachedStateWitness,
    );
    if (s === undefined || s.inner !== null) return undefined;
    const cached = s.cached;
    if (cached === null || cached.consumed || cached.nullBody || nullBodyStatus(cached.status)) {
      return undefined;
    }
    return cached;
  }
  function tryTakeDefaultResponseText(response, requirePlainOutcome = false) {
    if (textStateWitness === undefined) return undefined;
    // The native probe does not run hooks. The witness proves the slot and
    // the record's own data descriptors. Recheck all values before consuming.
    const s = borrowResponseState(
      requirePlainOutcome ? 6 : 4, response, responsePrototype, brand, slot, textStateWitness,
    );
    if (s === undefined || s.inner !== null) return undefined;
    const ct = s.contentType;
    let kind;
    if (ct === textType) kind = 0;
    else if (ct === jsonType) kind = 1;
    else return undefined;
    const text = s.text;
    if (typeof text !== "string") return undefined;
    s.text = consumedText;
    lastDefaultResponseKind = kind;
    return text;
  }
  function getResponseHeaderPairs(response, inline = false) {
    const s = response[slot];
    if (inline) {
      if (s.contentType === textType) return textHeader;
      if (s.contentType === jsonType) return jsonHeader;
      if (s.cached) return s.cached.flatHeaders;
    }
    // Capture the list at response settlement. The native HTTP sink sorts and
    // combines it as part of the existing response call.
    return p.ArrayPrototypeSlice(headerList(s));
  }
  function getDefaultTextResponseHeaderPairs() {
    // The usual array operations preserve prototype and species effects.
    return p.ArrayPrototypeSlice(headerList({ __proto__: null, inner: null, contentType: textType }));
  }
  function getDefaultJsonResponseHeaderPairs() {
    return p.ArrayPrototypeSlice(headerList({ __proto__: null, inner: null, contentType: jsonType }));
  }
  // Dispatch uses the same brand check as the captured public getter.
  function getResponseStatus(response) {
    const s = state(response);
    return s.inner !== null ? s.inner.status : s.cached ? s.cached.status : 200;
  }
  function tryTakeStaticResponseBody(response) {
    const s = response[slot];
    if (s.text === consumedText) return undefined;
    if (s.text !== null) {
      const text = s.text;
      s.text = consumedText;
      return text;
    }
    if (s.cached) {
      if (s.cached.nullBody || nullBodyStatus(s.cached.status)) return null;
      return undefined;
    }
    const inner = s.inner.body;
    if (inner === null) return null;
    return inner.takeStatic();
  }
  return {
    Response,
    createCachedPreparedResponse,
    defaultTextResponseHeader: textHeader,
    defaultJsonResponseHeader: jsonHeader,
    newInnerResponse,
    fromInnerResponse,
    getDefaultTextResponseHeaderPairs,
    getDefaultJsonResponseHeaderPairs,
    getLastDefaultResponseKind,
    getResponseHeaderPairs,
    getResponseStatus,
    peekCachedPreparedPayload,
    tryPeekCachedPreparedResponse,
    tryTakeDefaultResponseText,
    tryTakeStaticResponseBody,
    nullBodyStatus,
  };
})();
