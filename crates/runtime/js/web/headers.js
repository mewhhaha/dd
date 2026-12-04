return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { op_sorted_headers } = core.ops;
  const lower = p.StringPrototypeToLowerCase;
  const charCodeAt = p.StringPrototypeCharCodeAt;
  const slice = p.StringPrototypeSlice;
  const regexTest = p.RegExpPrototypeTest;
  const slots = p.Symbol("header list");
  const sorted = new p.SafeWeakMap();
  const guard = p.Symbol("header guard");
  const iterable = p.Symbol("iterable headers");
  const byte = idl.converters.ByteString;

  // Native compiled regexes match Rust `web::mime::token` and
  // `web::headers::normalize_headers` without per-character JS loops.
  const TOKEN_RE = /^[!#$%&'*+.\^_`|~0-9a-zA-Z-]+$/;
  const UPPER_RE = /[A-Z]/;
  const NON_BYTE_RE = /[^\x00-\xff]/;
  const INVALID_STATUS_TEXT_RE = /[^\t\x20-\x7e\x80-\xff]/;
  const CLEAN_VALUE_RE = /^[\x21-\x7e\x80-\xff](?:[\t\x20-\x7e\x80-\xff]*[\x21-\x7e\x80-\xff])?$/;

  function isAsciiStatusText(str) {
    return str === "" || !regexTest(INVALID_STATUS_TEXT_RE, str);
  }

  // Matches Rust `web::headers::normalize_headers` value trimming & validation.
  function normalizeValue(value) {
    if (value === "" || regexTest(CLEAN_VALUE_RE, value)) return value;
    const len = value.length;
    let start = 0;
    while (start < len) {
      const c = charCodeAt(value, start);
      if (c === 32 || c === 9 || c === 10 || c === 13) start++;
      else break;
    }
    let end = len;
    while (end > start) {
      const c = charCodeAt(value, end - 1);
      if (c === 32 || c === 9 || c === 10 || c === 13) end--;
      else break;
    }
    for (let i = start; i < end; i++) {
      const c = charCodeAt(value, i);
      if (c === 0 || c === 10 || c === 13 || c > 255) {
        throw new p.TypeError('Invalid header value: "' + value + '"');
      }
    }
    return start === 0 && end === len ? value : slice(value, start, end);
  }

  function nameOf(value) {
    const name = byte(value);
    if (!regexTest(TOKEN_RE, name))
      throw new p.TypeError('Invalid header name: "' + name + '"');
    return name;
  }
  function writable(headers) {
    if (headers[guard] === "immutable")
      throw new p.TypeError("Cannot change headers: headers are immutable");
  }
  function indexOf(list, name) {
    const key = lower(name);
    for (let i = 0; i < list.length; i++) if (lower(list[i][0]) === key) return i;
    return -1;
  }
  function getHeader(list, name) {
    const key = lower(name);
    let result = null;
    for (let i = 0; i < list.length; i++) {
      if (lower(list[i][0]) === key)
        result = result === null ? list[i][1] : result + ", " + list[i][1];
    }
    return result;
  }
  const asPairs = idl.converters["sequence<sequence<ByteString>>"];
  const asRecord = idl.converters["record<ByteString, ByteString>"];
  idl.converters.HeadersInit = (input, prefix, context, opts) => {
    if (idl.type(input) !== "Object") throw new p.TypeError("Invalid HeadersInit");
    return input[p.SymbolIterator] === undefined
      ? asRecord(input, prefix, context, opts)
      : asPairs(input, prefix, context, opts);
  };

  function pairsFrom(init) {
    const pairs = p.ArrayIsArray(init) ? init : p.ObjectEntries(init);
    for (let i = 0; i < pairs.length; i++) {
      if (pairs[i].length !== 2)
        throw new p.TypeError("Header entry must contain exactly two items");
    }
    return pairs;
  }
  function normalize(pairs) {
    let spellings = null;
    for (let i = 0; i < pairs.length; i++) {
      const pair = pairs[i];
      const name = pair[0];
      if (!regexTest(TOKEN_RE, name)) {
        throw new p.TypeError('Invalid header name: "' + name + '"');
      }
      const value = pair[1];
      const trimmed = normalizeValue(value);
      if (trimmed !== value) {
        pair[1] = trimmed;
      }
      const hasUpper = regexTest(UPPER_RE, name);
      if (hasUpper && spellings === null) {
        spellings = new p.SafeMap();
        for (let j = 0; j < i; j++) {
          const prevName = pairs[j][0];
          const prevKey = lower(prevName);
          if (!spellings.has(prevKey)) spellings.set(prevKey, prevName);
        }
      }
      if (spellings !== null) {
        const key = hasUpper ? lower(name) : name;
        const first = spellings.get(key);
        if (first === undefined) {
          spellings.set(key, name);
        } else if (first !== name) {
          pair[0] = first;
        }
      }
    }
    return pairs;
  }

  const TEXT_HEADER_FLAT = "content-type\0text/plain;charset=UTF-8";
  const JSON_HEADER_FLAT = "content-type\0application/json";
  const HTML_HEADER_FLAT = "content-type\0text/html; charset=utf-8";
  let lastFlatHadContentType = false;
  function getLastFlatHadContentType() {
    return lastFlatHadContentType;
  }

  // Fast WebIDL record<ByteString, ByteString> + HTTP header validation for
  // plain non-Proxy header objects, returning a `\0`-delimited flat string
  // (or `undefined` when full WebIDL conversion is needed).
  function tryNormalizePlainHeadersRecord(obj) {
    const keys = p.ReflectOwnKeys(obj);
    const len = keys.length;
    if (len === 0) {
      lastFlatHadContentType = false;
      return "";
    }
    if (len === 1) {
      const name = keys[0];
      if (!p.ObjectPrototypePropertyIsEnumerable(obj, name)) {
        lastFlatHadContentType = false;
        return "";
      }
      if (name === "content-type") {
        const rawVal = obj[name];
        if (rawVal === "text/html; charset=utf-8") {
          lastFlatHadContentType = true;
          return HTML_HEADER_FLAT;
        }
        if (rawVal === "application/json") {
          lastFlatHadContentType = true;
          return JSON_HEADER_FLAT;
        }
        if (rawVal === "text/plain;charset=UTF-8") {
          lastFlatHadContentType = true;
          return TEXT_HEADER_FLAT;
        }
        const value = typeof rawVal === "string"
          ? (regexTest(NON_BYTE_RE, rawVal) ? byte(rawVal) : rawVal)
          : byte(rawVal);
        const trimmed = normalizeValue(value);
        lastFlatHadContentType = true;
        if (trimmed === "text/html; charset=utf-8") return HTML_HEADER_FLAT;
        if (trimmed === "text/plain;charset=UTF-8") return TEXT_HEADER_FLAT;
        if (trimmed === "application/json") return JSON_HEADER_FLAT;
        return "content-type\0" + trimmed;
      }
      if (typeof name !== "string" || regexTest(NON_BYTE_RE, name)) return undefined;
      const rawVal = obj[name];
      const value = typeof rawVal === "string"
        ? (regexTest(NON_BYTE_RE, rawVal) ? byte(rawVal) : rawVal)
        : byte(rawVal);
      if (!regexTest(TOKEN_RE, name)) {
        throw new p.TypeError('Invalid header name: "' + name + '"');
      }
      const trimmed = normalizeValue(value);
      const isCt = name.length === 12 && lower(name) === "content-type";
      lastFlatHadContentType = isCt;
      if (isCt) {
        if (trimmed === "text/html; charset=utf-8") return HTML_HEADER_FLAT;
        if (trimmed === "text/plain;charset=UTF-8") return TEXT_HEADER_FLAT;
        if (trimmed === "application/json") return JSON_HEADER_FLAT;
      }
      return name + "\0" + trimmed;
    }
    // Preserve exact WebIDL evaluation order: convert all keys & values before
    // throwing header token/value errors.
    const names = [];
    const values = [];
    for (let i = 0; i < len; i++) {
      const name = keys[i];
      if (!p.ObjectPrototypePropertyIsEnumerable(obj, name)) continue;
      if (typeof name !== "string" || regexTest(NON_BYTE_RE, name)) byte(name);
      const rawVal = obj[name];
      const value = typeof rawVal === "string"
        ? (regexTest(NON_BYTE_RE, rawVal) ? byte(rawVal) : rawVal)
        : byte(rawVal);
      p.ArrayPrototypePush(names, name);
      p.ArrayPrototypePush(values, value);
    }
    let out = "";
    let hasCt = false;
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      if (!regexTest(TOKEN_RE, name)) {
        throw new p.TypeError('Invalid header name: "' + name + '"');
      }
      const trimmed = normalizeValue(values[i]);
      if (!hasCt && (name === "content-type"
          || (name.length === 12 && lower(name) === "content-type"))) {
        hasCt = true;
      }
      if (i > 0) out += "\0";
      out += name + "\0" + trimmed;
    }
    lastFlatHadContentType = hasCt;
    return out;
  }

  function appendFlatHeaders(list, flat) {
    if (!flat) return;
    const pairs = [];
    let pos = 0;
    const len = flat.length;
    while (pos < len) {
      const sep1 = p.StringPrototypeIndexOf(flat, "\0", pos);
      if (sep1 < 0) break;
      const name = slice(flat, pos, sep1);
      const sep2 = p.StringPrototypeIndexOf(flat, "\0", sep1 + 1);
      if (sep2 < 0) {
        p.ArrayPrototypePush(pairs, [name, slice(flat, sep1 + 1)]);
        break;
      }
      p.ArrayPrototypePush(pairs, [name, slice(flat, sep1 + 1, sep2)]);
      pos = sep2 + 1;
    }
    appendPairs(list, pairs);
  }
  function appendHeader(list, pair) {
    sorted.delete(list);
    p.ArrayPrototypePush(list, pair);
  }
  function appendPairs(list, pairs) {
    if (!pairs.length) return;
    const normalized = normalize(pairs);
    sorted.delete(list);
    const oldLength = list.length;
    for (let i = 0; i < normalized.length; i++) {
      const pair = normalized[i];
      if (oldLength) {
        const index = indexOf(list, pair[0]);
        if (index >= 0) pair[0] = list[index][0];
      }
      p.ArrayPrototypePush(list, pair);
    }
  }
  function appendConvertedHeaders(list, init) {
    appendPairs(list, pairsFrom(init));
  }
  function fillHeaders(headers, init) {
    writable(headers);
    appendConvertedHeaders(headers[slots], init);
  }
  function fillHeaderList(list, init, prefix, context, opts) {
    appendPairs(list, pairsFrom(idl.converters.HeadersInit(init, prefix, context, opts)));
  }
  function edit(headers, name, value, replace) {
    const pair = normalize([[byte(name), byte(value)]])[0];
    writable(headers);
    const list = headers[slots];
    sorted.delete(list);
    const index = indexOf(list, pair[0]);
    if (index < 0) {
      p.ArrayPrototypePush(list, pair);
      return;
    }
    pair[0] = list[index][0];
    if (!replace) {
      p.ArrayPrototypePush(list, pair);
      return;
    }
    list[index] = pair;
    remove(list, lower(pair[0]), index + 1);
  }
  function remove(list, key, start) {
    let end = start;
    for (let i = start; i < list.length; i++) {
      if (lower(list[i][0]) !== key) list[end++] = list[i];
    }
    if (list.length !== end) {
      list.length = end;
      sorted.delete(list);
    }
  }
  class Headers {
    constructor(init = undefined) {
      this[idl.brand] = idl.brand;
      this[slots] = [];
      this[guard] = "none";
      if (init !== undefined) fillHeaderList(this[slots], init, "Headers", "init");
    }
    get [iterable]() {
      const list = this[slots];
      let pairs = sorted.get(list);
      if (pairs === undefined) {
        pairs = list.length ? op_sorted_headers(list) : [];
        sorted.set(list, pairs);
      }
      return pairs;
    }
    append(name, value) {
      idl.assertBranded(this, Headers.prototype);
      idl.requiredArguments(arguments.length, 2, "Headers.append");
      edit(this, name, value, false);
    }
    set(name, value) {
      idl.assertBranded(this, Headers.prototype);
      idl.requiredArguments(arguments.length, 2, "Headers.set");
      edit(this, name, value, true);
    }
    delete(name) {
      idl.assertBranded(this, Headers.prototype);
      idl.requiredArguments(arguments.length, 1, "Headers.delete");
      name = lower(nameOf(name));
      writable(this);
      remove(this[slots], name, 0);
    }
    get(name) {
      idl.assertBranded(this, Headers.prototype);
      idl.requiredArguments(arguments.length, 1, "Headers.get");
      return getHeader(this[slots], nameOf(name));
    }
    has(name) {
      idl.assertBranded(this, Headers.prototype);
      idl.requiredArguments(arguments.length, 1, "Headers.has");
      return indexOf(this[slots], nameOf(name)) >= 0;
    }
    getSetCookie() {
      idl.assertBranded(this, Headers.prototype);
      const list = this[slots];
      const values = [];
      for (let i = 0; i < list.length; i++) {
        if (lower(list[i][0]) === "set-cookie") p.ArrayPrototypePush(values, list[i][1]);
      }
      return values;
    }
    [privateCustomInspect](inspect, options) {
      const values = {};
      if (p.ObjectPrototypeIsPrototypeOf(Headers.prototype, this)) {
        const pairs = this[iterable];
        for (let i = 0; i < pairs.length; i++) {
          const key = pairs[i][0];
          const value = pairs[i][1];
          p.ObjectDefineProperty(values, key, {
            __proto__: null,
            configurable: true,
            writable: true,
            enumerable: true,
            value: p.ObjectHasOwn(values, key) ? values[key] + ", " + value : value,
          });
        }
      }
      return this.constructor.name + " " + inspect(values, options);
    }
  }
  idl.mixinPairIterable("Headers", Headers, iterable, 0, 1);
  idl.configureInterface(Headers);
  idl.converters.Headers = idl.createInterfaceConverter("Headers", Headers.prototype);
  function headersFromHeaderList(list, mode) {
    const headers = new Headers();
    headers[slots] = list;
    headers[guard] = mode;
    return headers;
  }
  return {
    Headers,
    iterableHeaders: p.uncurryThis(
      p.ObjectGetOwnPropertyDescriptor(Headers.prototype, iterable).get,
    ),
    appendConvertedHeaders,
    appendFlatHeaders,
    appendHeader,
    fillHeaders,
    fillHeaderList,
    getHeader,
    getLastFlatHadContentType,
    headersFromHeaderList,
    headerListFromHeaders: (value) => value[slots],
    guardFromHeaders: (value) => value[guard],
    isAsciiStatusText,
    tryNormalizePlainHeadersRecord,
  };
})();
