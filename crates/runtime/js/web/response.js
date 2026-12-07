// A buffered response keeps its bytes or string until a worker actually asks
// for the body stream. The dispatcher can consume it directly.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const H = core.loadExtScript("ext:web/headers.js");
  const B = core.loadExtScript("ext:web/body.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const c = idl.converters;
  const isProxy = core.ops.op_is_proxy;
  const brand = idl.brand;
  const body = p.Symbol("response body");
  const mime = p.Symbol("response MIME");
  const slot = p.Symbol("response state");
  const consumedText = p.Symbol("consumed response text");
  const jsonBody = p.Symbol("json response body");
  const cachedInit = p.Symbol("cached response init");
  const empty = new p.Uint8Array();
  const RECORD = p.ObjectFreeze(p.ObjectCreate(null));
  const defaults = { __proto__: null, status: 200, statusText: "" };
  function ResponseState(
    inner,
    guard,
    text,
    contentType,
    status,
    statusText,
    flatHeaders,
    cleanUtf8 = false,
  ) {
    this.inner = inner;
    this.guard = guard;
    this.headers = null;
    this.text = text;
    this.contentType = contentType;
    this.status = status;
    this.statusText = statusText;
    this.flatHeaders = flatHeaders;
    this.cleanUtf8 = cleanUtf8;
  }
  ResponseState.prototype = RECORD;
  function CachedPreparedState(status, flatHeaders, bodyHandle, nullBody, materialize, cacheHitHandle = 0) {
    this.inner = null;
    this.guard = "response";
    this.headers = null;
    this.text = null;
    this.contentType = null;
    this.status = status;
    this.statusText = "";
    this.flatHeaders = flatHeaders;
    this.bodyHandle = bodyHandle;
    this.nullBody = nullBody;
    this.consumed = false;
    this.materialize = materialize;
    this.cacheHitHandle = cacheHitHandle;
  }
  CachedPreparedState.prototype = RECORD;
  const textType = "text/plain;charset=UTF-8";
  const jsonType = "application/json";
  const htmlType = "text/html; charset=utf-8";
  const textHeader = "content-type\0text/plain;charset=UTF-8";
  const jsonHeader = "content-type\0application/json";
  const htmlHeader = "content-type\0text/html; charset=utf-8";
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
    self[slot] = new ResponseState(
      inner,
      guard,
      text,
      contentType,
      inner !== null ? inner.status : 200,
      inner !== null ? inner.statusMessage : "",
      null,
    );
    return self;
  }
  function fromInnerResponse(inner, guard) {
    return wrap(idl.createBranded(Response), inner, guard, null, null);
  }
  function isCleanUtf8Fast(value) {
    const len = value.length;
    if (len === 0) return true;
    if (len > 16384) return false;
    if (p.StringPrototypeCharCodeAt(value, 0) === 0xfeff) return false;
    for (let i = 0; i < len; i++) {
      const c = p.StringPrototypeCharCodeAt(value, i);
      if (c >= 0xd800 && c <= 0xdfff) return false;
    }
    return true;
  }
  function createInlineTextResponse(status, contentType, text) {
    let ct = null;
    let flat = "";
    if (contentType === textType || contentType === jsonType || contentType === htmlType) {
      ct = contentType;
      flat = null;
    } else if (typeof contentType === "string" && contentType.length > 0) {
      flat = "content-type\0" + contentType;
    }
    return new Response(
      cachedInit,
      new ResponseState(null, "response", text, ct, status, "", flat, true),
    );
  }
  function createCachedPreparedResponse(status, flatHeaders, bodyHandle, nullBody, materialize, cacheHitHandle = 0) {
    return new Response(
      cachedInit,
      new CachedPreparedState(status, flatHeaders, bodyHandle, nullBody, materialize, cacheHitHandle),
    );
  }
  function peekCachedPreparedPayload(response) {
    return response[slot];
  }
  // Buffered default text only needs its string and inferred content type
  // until a caller asks for mutable headers or an actual body.
  function materializeInner(s) {
    if (s.inner === null) {
      if (s.materialize !== undefined && s.materialize !== null) {
        const materialize = s.materialize;
        s.materialize = null;
        s.inner = materialize(s);
        s.cacheHitHandle = 0;
        s.bodyHandle = 0;
      } else {
        const inner = newInnerResponse(s.status, s.statusText);
        if (s.flatHeaders) {
          H.appendFlatHeaders(inner.headerList, s.flatHeaders);
          s.flatHeaders = null;
        }
        s.inner = inner;
      }
    }
    return s.inner;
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
  function initializeWithFields(self, value, convertedHeaders, status, statusText, type) {
    if (status !== 101 && (status < 200 || status > 599))
      throw new p.RangeError("Response status must be 101 or between 200 and 599");
    if (statusText !== "" && !H.isAsciiStatusText(statusText))
      throw new p.TypeError("Invalid response status text");
    const inner = newInnerResponse(status, statusText);
    wrap(self, inner, "response", null, null);
    if (convertedHeaders !== undefined) H.appendConvertedHeaders(inner.headerList, convertedHeaders);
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
      if (convertedHeaders === undefined && (type === textType || type === jsonType)) {
        self[slot].contentType = type;
      } else if (
        type !== null &&
        (!inner.headerList.length || H.getHeader(inner.headerList, "content-type") === null)
      )
        H.appendHeader(inner.headerList, ["content-type", type]);
    }
    return self;
  }
  function initializePlainInit(self, value, init, defaultType) {
    const rawHeaders = init.headers;
    let flat = null;
    let hasCt = false;
    if (rawHeaders !== undefined) {
      if (
        typeof rawHeaders === "object"
        && rawHeaders !== null
        && rawHeaders[p.SymbolIterator] === undefined
        && !isProxy(rawHeaders)
      ) {
        flat = H.tryNormalizePlainHeadersRecord(rawHeaders);
        if (flat !== undefined) {
          hasCt = H.getLastFlatHadContentType();
        }
      } else {
        flat = undefined;
      }
      if (flat === undefined) {
        const convertedHeaders = c.HeadersInit(rawHeaders, undefined, "'headers' of 'ResponseInit'");
        const rawStatus = init.status;
        const status = rawStatus === undefined
          ? 200
          : c["unsigned short"](rawStatus, undefined, "'status' of 'ResponseInit'");
        const rawStatusText = init.statusText;
        const statusText = rawStatusText === undefined
          ? ""
          : c.ByteString(rawStatusText, undefined, "'statusText' of 'ResponseInit'");
        return initializeWithFields(self, value, convertedHeaders, status, statusText, defaultType);
      }
    }
    const rawStatus = init.status;
    const status = rawStatus === undefined
      ? 200
      : (typeof rawStatus === "number" && (rawStatus & 0xffff) === rawStatus
        ? rawStatus
        : c["unsigned short"](rawStatus, undefined, "'status' of 'ResponseInit'"));
    const rawStatusText = init.statusText;
    const statusText = rawStatusText === undefined
      ? ""
      : (typeof rawStatusText === "string" && H.isAsciiStatusText(rawStatusText)
        ? rawStatusText
        : c.ByteString(rawStatusText, undefined, "'statusText' of 'ResponseInit'"));
    if (status !== 101 && (status < 200 || status > 599))
      throw new p.RangeError("Response status must be 101 or between 200 and 599");
    if (statusText !== "" && !H.isAsciiStatusText(statusText))
      throw new p.TypeError("Invalid response status text");
    let ct = null;
    if (value !== null) {
      if (nullBodyStatus(status))
        throw new p.TypeError("Response with null body status cannot have body");
      const inferred = defaultType ?? textType;
      if (flat === null || flat === "") {
        ct = inferred;
        flat = null;
      } else if (flat === htmlHeader) {
        ct = htmlType;
        flat = null;
      } else if (flat === textHeader) {
        ct = textType;
        flat = null;
      } else if (flat === jsonHeader) {
        ct = jsonType;
        flat = null;
      } else if (!hasCt) {
        flat = flat + "\0" + (inferred === jsonType ? jsonHeader : textHeader);
      }
    } else if (flat === null) {
      flat = "";
    } else if (flat === htmlHeader) {
      ct = htmlType;
      flat = null;
    } else if (flat === textHeader) {
      ct = textType;
      flat = null;
    } else if (flat === jsonHeader) {
      ct = jsonType;
      flat = null;
    }
    self[brand] = brand;
    self[slot] = new ResponseState(null, "response", value, ct, status, statusText, flat);
    return self;
  }
  function initialize(self, value, init, type) {
    const options = init == null ? defaults : initOf(init);
    return initializeWithFields(self, value, options.headers, options.status, options.statusText, type);
  }
  class Response {
    constructor(value = null, init = undefined) {
      if (typeof value === "string") {
        if (init == null || init === jsonBody) {
          this[brand] = brand;
          this[slot] = new ResponseState(
            null,
            "response",
            value,
            init === jsonBody ? jsonType : textType,
            200,
            "",
            null,
          );
        } else if (typeof init === "object" && !isProxy(init)) {
          initializePlainInit(this, value, init, null);
        } else {
          initialize(this, value, init, null);
        }
      } else if (value === null) {
        if (init == null) {
          this[brand] = brand;
          this[slot] = new ResponseState(null, "response", null, null, 200, "", "");
        } else if (typeof init === "object" && !isProxy(init)) {
          initializePlainInit(this, null, init, null);
        } else {
          initialize(this, null, init, null);
        }
      } else if (value === cachedInit) {
        this[brand] = brand;
        this[slot] = init;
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
      if (typeof init === "object" && !isProxy(init)) {
        return initializePlainInit(idl.createBranded(Response), text, init, jsonType);
      }
      return initialize(idl.createBranded(Response), text, init, jsonType);
    }
    get [mime]() {
      const s = this[slot];
      const header = s.contentType ?? H.getHeader(headerList(s), "content-type");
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
      if (s.cacheHitHandle > 0) return materializeInner(s).status;
      return s.inner !== null ? s.inner.status : s.status;
    }
    get ok() {
      const s = state(this);
      if (s.cacheHitHandle > 0) materializeInner(s);
      const n = s.inner !== null ? s.inner.status : s.status;
      return n >= 200 && n < 300;
    }
    get statusText() {
      const s = state(this);
      return s.inner !== null ? s.inner.statusMessage : s.statusText;
    }
    get headers() {
      const s = state(this);
      return (s.headers ??= H.headersFromHeaderList(headerList(s), s.guard));
    }
    clone() {
      const s = state(this);
      const original = s.materialize ? materializeInner(s) : s.inner;
      if (s.text === consumedText || original?.body?.unusable()) throw new p.TypeError("Body is unusable");
      if (original === null) {
        return new Response(
          cachedInit,
          new ResponseState(
            null,
            s.guard,
            s.text,
            s.contentType,
            s.status,
            s.statusText,
            s.flatHeaders,
            s.cleanUtf8,
          ),
        );
      }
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
  const mixinBodyText = Response.prototype.text;
  const mixinBodyJson = Response.prototype.json;
  p.ObjectDefineProperties(
    Response.prototype,
    p.ObjectGetOwnPropertyDescriptors({
      text() {
        try {
          const s = state(this);
          if (s.inner === null && s.materialize === undefined) {
            const raw = s.text;
            if (raw === consumedText) {
              return p.PromiseReject(new p.TypeError("Body already used"));
            }
            if (typeof raw === "string") {
              if (s.cleanUtf8 || isCleanUtf8Fast(raw)) {
                s.text = consumedText;
                return p.PromiseResolve(raw);
              }
            } else if (raw === null) {
              return p.PromiseResolve("");
            }
          }
        } catch (error) {
          return p.PromiseReject(error);
        }
        return p.ReflectApply(mixinBodyText, this, []);
      },
      json() {
        try {
          const s = state(this);
          if (s.inner === null && s.materialize === undefined) {
            const raw = s.text;
            if (raw === consumedText) {
              return p.PromiseReject(new p.TypeError("Body already used"));
            }
            if (typeof raw === "string") {
              if (s.cleanUtf8 || isCleanUtf8Fast(raw)) {
                s.text = consumedText;
                return p.PromiseResolve(p.JSONParse(raw));
              }
            } else if (raw === null) {
              return p.PromiseReject(new p.SyntaxError("Unexpected end of JSON input"));
            }
          }
        } catch (error) {
          return p.PromiseReject(error);
        }
        return p.ReflectApply(mixinBodyJson, this, []);
      },
    }),
  );
  c.Response = idl.createInterfaceConverter("Response", Response.prototype);
  const responsePrototype = Response.prototype;
  const borrowResponseState = core.ops.__asyncContextAccessor;
  const textStateWitness = typeof borrowResponseState === "function"
    ? new Response("")[slot] : undefined;
  const cachedStateWitness = typeof borrowResponseState === "function"
    ? new CachedPreparedState(200, "", 0, false, null) : undefined;
  let lastDefaultResponseKind = 0;
  let lastDefaultResponseStatus = 200;
  let lastDefaultResponseFlatHeaders = null;
  function getLastDefaultResponseKind() {
    return lastDefaultResponseKind;
  }
  function getLastDefaultResponseStatus() {
    return lastDefaultResponseStatus;
  }
  function getLastDefaultResponseFlatHeaders() {
    return lastDefaultResponseFlatHeaders;
  }
  function tryPeekCachedPreparedResponse(response) {
    if (cachedStateWitness === undefined) return undefined;
    const s = borrowResponseState(
      4, response, responsePrototype, brand, slot, cachedStateWitness,
    );
    if (s === undefined || s.inner !== null || s.materialize === null || s.consumed || s.nullBody || nullBodyStatus(s.status)) {
      return undefined;
    }
    return s;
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
    const flat = s.flatHeaders;
    let kind;
    if (ct === textType) kind = 0;
    else if (ct === jsonType) kind = 1;
    else if (ct === htmlType) kind = 2;
    else if (ct === null && flat === "") kind = 3;
    else if (ct === null && typeof flat === "string") kind = -1;
    else return undefined;
    const raw = s.text;
    let text;
    if (typeof raw === "string") {
      text = raw;
      s.text = consumedText;
    } else if (raw === null) {
      text = "";
    } else {
      return undefined;
    }
    lastDefaultResponseKind = kind;
    lastDefaultResponseStatus = s.status;
    lastDefaultResponseFlatHeaders = flat;
    return text;
  }
  function getResponseHeaderPairs(response, inline = false) {
    const s = response[slot];
    if (inline && s.inner === null) {
      if (s.contentType === textType) return textHeader;
      if (s.contentType === jsonType) return jsonHeader;
      if (s.contentType === htmlType) return htmlHeader;
      if (s.flatHeaders !== null && !(s.cacheHitHandle > 0)) return s.flatHeaders;
    }
    // Capture the list at response settlement. The native HTTP sink sorts and
    // combines it as part of the existing response call.
    return p.ArrayPrototypeSlice(headerList(s));
  }
  function getDefaultTextResponseHeaderPairs() {
    // The usual array operations preserve prototype and species effects.
    return p.ArrayPrototypeSlice(headerList(new ResponseState(null, "response", null, textType, 200, "", null)));
  }
  function getDefaultJsonResponseHeaderPairs() {
    return p.ArrayPrototypeSlice(headerList(new ResponseState(null, "response", null, jsonType, 200, "", null)));
  }
  // Dispatch uses the same brand check as the captured public getter.
  function getResponseStatus(response) {
    const s = state(response);
    if (s.cacheHitHandle > 0) return materializeInner(s).status;
    return s.inner !== null ? s.inner.status : s.status;
  }
  function tryTakeStaticResponseBody(response) {
    const s = response[slot];
    if (s.text === consumedText) return undefined;
    if (s.text !== null) {
      const text = s.text;
      s.text = consumedText;
      return text;
    }
    if (s.cacheHitHandle > 0) materializeInner(s);
    if (s.materialize) {
      if (s.nullBody || nullBodyStatus(s.status)) return null;
      return undefined;
    }
    if (s.inner === null) return null;
    const inner = s.inner.body;
    if (inner === null) return null;
    return inner.takeStatic();
  }
  return {
    Response,
    createCachedPreparedResponse,
    createInlineTextResponse,
    defaultTextResponseHeader: textHeader,
    defaultJsonResponseHeader: jsonHeader,
    defaultHtmlResponseHeader: htmlHeader,
    newInnerResponse,
    fromInnerResponse,
    getDefaultTextResponseHeaderPairs,
    getDefaultJsonResponseHeaderPairs,
    getLastDefaultResponseFlatHeaders,
    getLastDefaultResponseKind,
    getLastDefaultResponseStatus,
    getResponseHeaderPairs,
    getResponseStatus,
    peekCachedPreparedPayload,
    tryPeekCachedPreparedResponse,
    tryTakeDefaultResponseText,
    tryTakeStaticResponseBody,
    nullBodyStatus,
  };
})();
