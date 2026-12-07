// Fetch request metadata belongs to the guest, including lazy sources which
// may outlive a fetch suspension. The native URL parser owns canonicalization.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const H = core.loadExtScript("ext:web/headers.js");
  const B = core.loadExtScript("ext:web/body.js");
  const A = core.loadExtScript("ext:web/abort.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const resolveObjectURL = (url) => core.loadExtScript("ext:web/blob.js").resolveObjectURL(url);
  const c = idl.converters;
  const brand = idl.brand;
  const slot = p.Symbol("request state");
  const body = p.Symbol("request body");
  const mime = p.Symbol("request MIME");
  const consumedBodyMarker = p.Symbol("consumed request body");
  const modes = {
    cache: ["default", "no-store", "reload", "no-cache", "force-cache", "only-if-cached"],
    credentials: ["omit", "same-origin", "include"],
    mode: ["navigate", "same-origin", "no-cors", "cors"],
    redirect: ["follow", "error", "manual"],
    priority: ["high", "low", "auto"],
    referrerPolicy: [
      "",
      "no-referrer",
      "no-referrer-when-downgrade",
      "same-origin",
      "origin",
      "strict-origin",
      "origin-when-cross-origin",
      "strict-origin-when-cross-origin",
      "unsafe-url",
    ],
  };
  const members = p.ArrayPrototypeMap(p.ObjectKeys(modes), (key) => ({
    key,
    converter: idl.createEnumConverter(key, modes[key]),
  }));
  const asInit = idl.createDictionaryConverter("RequestInit", members, [
    { key: "method", converter: c.ByteString },
    { key: "headers", converter: c.HeadersInit },
    { key: "body", converter: c["BodyInit_DOMString?"] },
    { key: "referrer", converter: c.USVString },
    { key: "integrity", converter: c.DOMString },
    { key: "keepalive", converter: c.boolean },
    { key: "signal", converter: idl.createNullableConverter(c.AbortSignal) },
  ]);
  const parseURL = core.ops.op_request_url;
  const sharedHeaderSources = new p.SafeWeakMap();
  const copyHeaderList = (list) => p.ArrayPrototypeMap(list, (pair) => [pair[0], pair[1]]);

  function headerList(s) {
    if (s.encodedHeaders !== null) {
      s.list = p.JSONParse(s.encodedHeaders);
      s.encodedHeaders = null;
    } else if (s.list === null) {
      const source = sharedHeaderSources.get(s);
      if (source.list === null) {
        source.list = p.JSONParse(source.encoded);
        source.encoded = null;
      }
      s.list = copyHeaderList(source.list);
      sharedHeaderSources.delete(s);
    }
    return s.list;
  }
  const common = {
    __proto__: null,
    GET: "GET",
    HEAD: "HEAD",
    DELETE: "DELETE",
    PUT: "PUT",
    POST: "POST",
    OPTIONS: "OPTIONS",
    PATCH: "PATCH",
  };
  const methodOf = (m) => common[m] ?? core.ops.op_request_method(m);
  // The Fetch defaults live in the public getters. Only explicit overrides are
  // stored in a request's private record and copied by new Request or clone.
  function defaults(url, method, list = [], makeBody = null, makeSignal = null) {
    return {
      __proto__: null,
      url,
      method,
      blob: p.StringPrototypeStartsWith(url, "blob:") ? resolveObjectURL(url) : undefined,
      list: typeof list === "string" ? null : list,
      encodedHeaders: typeof list === "string" ? list : null,
      body: null,
      makeBody,
      signal: null,
      makeSignal,
    };
  }
  function copyState(old) {
    const s = { __proto__: null, ...old };
    s.headers = s.body = s.makeBody = s.signal = s.makeSignal = null;
    if (old.list !== null) {
      s.list = copyHeaderList(old.list);
    } else {
      let source = sharedHeaderSources.get(old);
      if (source === undefined) {
        source = { __proto__: null, encoded: old.encodedHeaders, list: null };
        old.encodedHeaders = null;
        sharedHeaderSources.set(old, source);
      }
      s.encodedHeaders = null;
      sharedHeaderSources.set(s, source);
    }
    return s;
  }
  function dependent(signal) {
    return A.createDependentAbortSignal(new p.SafeArrayIterator([signal]), "Request");
  }
  function signalOf(s) {
    if (s.signal === null) {
      s.signal = s.makeSignal ? dependent(s.makeSignal()) : A.newSignal();
      s.makeSignal = null;
    }
    return s.signal;
  }
  function bodyOf(s) {
    if (s.makeBody) {
      const raw = s.makeBody;
      s.makeBody = null;
      s.body = raw === consumedBodyMarker
        ? new B.InnerBody({ body: new p.Uint8Array(), consumed: true })
        : typeof raw === "string"
          ? B.fromUtf8String(raw)
          : typeof raw === "function"
            ? B.extractBody(raw()).body
            : p.ObjectPrototypeIsPrototypeOf(B.InnerBody.prototype, raw)
              ? raw
              : B.fromOwnedBytes(raw);
    }
    return s.body;
  }
  function state(self) {
    idl.assertBranded(self, Request.prototype);
    return self[slot];
  }
  function wrap(s) {
    const request = p.ObjectCreate(Request.prototype);
    request[brand] = brand;
    request[slot] = s;
    return request;
  }
  class Request {
    constructor(input, init = undefined) {
      idl.requiredArguments(arguments.length, 1, "Request");
      const original = p.ObjectPrototypeIsPrototypeOf(Request.prototype, input)
        ? state(input)
        : null;
      const url = original === null ? c.USVString(input) : null;
      const opts = asInit(init);
      const s = original === null ? defaults(parseURL(url), "GET") : copyState(original);
      if (opts.method !== undefined) s.method = methodOf(opts.method);
      for (const key of new p.SafeArrayIterator([
        "redirect",
        "cache",
        "mode",
        "credentials",
        "referrerPolicy",
        "integrity",
        "keepalive",
      ])) {
        if (opts[key] !== undefined) s[key] = opts[key];
      }
      if (s.mode === "navigate") throw new p.TypeError("Request mode 'navigate' is not allowed");
      if (s.cache === "only-if-cached" && s.mode !== "same-origin")
        throw new p.TypeError("only-if-cached requires same-origin mode");
      if (opts.referrer !== undefined)
        s.referrer = opts.referrer === "" ? "" : parseURL(opts.referrer);
      if (opts.headers !== undefined) {
        if (s.list === null) sharedHeaderSources.delete(s);
        s.encodedHeaders = null;
        s.list = [];
        s.headers = H.headersFromHeaderList(s.list, "request");
        H.fillHeaders(s.headers, opts.headers);
      }
      if (opts.signal) s.signal = dependent(opts.signal);
      else if (opts.signal === undefined && original !== null)
        s.signal = dependent(signalOf(original));
      const hasInput = original !== null && (original.body !== null || original.makeBody !== null);
      if ((s.method === "GET" || s.method === "HEAD") && (opts.body != null || hasInput))
        throw new p.TypeError("Request with GET/HEAD method cannot have body");
      if (opts.body != null) {
        const extracted = B.extractBody(opts.body);
        s.body = extracted.body;
        if (extracted.contentType !== null) {
          const list = headerList(s);
          if (H.getHeader(list, "content-type") === null)
            H.appendHeader(list, ["content-type", extracted.contentType]);
        }
      } else if (hasInput) {
        const inherited = bodyOf(original);
        if (inherited.unusable()) throw new p.TypeError("Input request's body is unusable");
        s.body = inherited.createProxy();
      }
      this[slot] = s;
      this[brand] = brand;
    }
    get [body]() {
      return bodyOf(this[slot]);
    }
    get [mime]() {
      const header = H.getHeader(headerList(this[slot]), "content-type");
      return header === null ? null : core.ops.op_body_mime(header);
    }
    get method() {
      return state(this).method;
    }
    get url() {
      const s = urlStateWitness === undefined
        ? undefined : borrowUrlState(4, this, requestPrototype, brand, slot, urlStateWitness);
      return (s === undefined ? state(this) : s).url;
    }
    get headers() {
      const s = state(this);
      return (s.headers ??= H.headersFromHeaderList(headerList(s), "request"));
    }
    get redirect() {
      return state(this).redirect ?? "follow";
    }
    get cache() {
      return state(this).cache ?? "default";
    }
    get credentials() {
      return state(this).credentials ?? "same-origin";
    }
    get integrity() {
      return state(this).integrity ?? "";
    }
    get keepalive() {
      return state(this).keepalive ?? false;
    }
    get mode() {
      return state(this).mode ?? "cors";
    }
    get referrer() {
      return state(this).referrer ?? "about:client";
    }
    get referrerPolicy() {
      return state(this).referrerPolicy ?? "";
    }
    get signal() {
      return signalOf(state(this));
    }
    clone() {
      const old = state(this);
      const content = bodyOf(old);
      if (content?.unusable()) throw new p.TypeError("Body is unusable");
      const s = copyState(old);
      s.body = content?.clone() ?? null;
      s.signal = dependent(signalOf(old));
      return wrap(s);
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(Request.prototype, this),
          keys: ["bodyUsed", "headers", "method", "redirect", "url"],
        }),
        options,
      );
    }
  }
  idl.configureInterface(Request);
  B.mixinBody(Request.prototype, body, mime);
  c.Request = idl.createInterfaceConverter("Request", Request.prototype);
  // The probe checks the live own brand, state slot, and record shape.
  // Receivers with observable property hooks still go through state().
  const requestPrototype = Request.prototype;
  const borrowUrlState = core.ops.__asyncContextAccessor;
  const urlStateWitness = typeof borrowUrlState === "function" ? defaults("", "GET") : undefined;
  const requestParent = p.ObjectGetPrototypeOf(requestPrototype);
  const requestUrlGetter = p.ObjectGetOwnPropertyDescriptor(requestPrototype, "url").get;
  if (urlStateWitness !== undefined) {
    const baseJson = requestPrototype.json;
    const baseText = requestPrototype.text;
    const baseBodyUsed = p.ObjectGetOwnPropertyDescriptor(requestPrototype, "bodyUsed").get;
    const fastBodyMethods = {
      json() {
        const s = borrowUrlState(4, this, requestPrototype, brand, slot, urlStateWitness);
        if (s !== undefined && s.body === null && typeof s.makeBody === "string") {
          const raw = s.makeBody;
          s.makeBody = consumedBodyMarker;
          try {
            return p.PromiseResolve(p.JSONParse(raw));
          } catch (error) {
            return p.PromiseReject(error);
          }
        }
        return p.ReflectApply(baseJson, this, arguments);
      },
      text() {
        const s = borrowUrlState(4, this, requestPrototype, brand, slot, urlStateWitness);
        if (s !== undefined && s.body === null && typeof s.makeBody === "string") {
          const raw = s.makeBody;
          s.makeBody = consumedBodyMarker;
          return p.PromiseResolve(raw);
        }
        return p.ReflectApply(baseText, this, arguments);
      },
      get bodyUsed() {
        const s = borrowUrlState(4, this, requestPrototype, brand, slot, urlStateWitness);
        if (s !== undefined && s.body === null) {
          return s.makeBody === consumedBodyMarker;
        }
        return p.ReflectApply(baseBodyUsed, this, []);
      },
    };
    p.ObjectDefineProperties(requestPrototype, p.ObjectGetOwnPropertyDescriptors(fastBodyMethods));
  }

  // The host-side proof admits a normal, bodyless HTTP(S) request. This probe
  // checks that replacing the Request with its URL has no intervening effects
  // and returns the live own data method, leaving unknown layouts to dispatch.
  function peekRequestProjection(worker, contextPrototype, contextParent) {
    if (urlStateWitness === undefined) return undefined;
    return borrowUrlState(
      5, worker, requestPrototype, requestParent, requestUrlGetter,
      brand, slot, contextPrototype, contextParent,
    );
  }
  function fromHostRequest(url, method, makeBody, headers, makeSignal, knownMethod) {
    const normalized = knownMethod ? method : methodOf(method);
    if (makeBody != null && (normalized === "GET" || normalized === "HEAD"))
      throw new p.TypeError("Request with GET/HEAD method cannot have body");
    // The host gives HTTP routes a serialized header list. Keep the same
    // exposed record and property order as defaults().
    if (typeof headers === "string" && headers.length !== 0
        && typeof url === "string" && url.length !== 0 && url[0] === "h") {
      return wrap({
        __proto__: null,
        url,
        method: normalized,
        blob: undefined,
        list: null,
        encodedHeaders: headers,
        body: null,
        makeBody: makeBody ?? null,
        signal: null,
        makeSignal,
      });
    }
    return wrap(defaults(url, normalized, headers?.length ? headers : undefined, makeBody, makeSignal));
  }
  function tryPeekFastCacheRequest(request) {
    if (urlStateWitness === undefined) return undefined;
    const s = borrowUrlState(4, request, requestPrototype, brand, slot, urlStateWitness);
    if (s === undefined || (s.method !== "GET" && s.method !== "HEAD")) return undefined;
    if (s.encodedHeaders !== null && s.headers == null) {
      return p.StringPrototypeIncludes(s.encodedHeaders, "cache-control") ? undefined : s;
    }
    const list = s.list;
    if (list === null) return undefined;
    for (let i = 0; i < list.length; i++) {
      if (p.StringPrototypeToLowerCase(list[i][0]) === "cache-control") return undefined;
    }
    return s;
  }

  function takeStaticRequest(request) {
    const inner = bodyOf(state(request));
    if (!inner) return null;
    return inner.takeStatic();
  }
  return {
    Request,
    takeStaticRequest,
    fromHostRequest,
    peekRequestProjection,
    tryPeekFastCacheRequest,
    requestBlob: (request) => state(request).blob,
  };
})();
