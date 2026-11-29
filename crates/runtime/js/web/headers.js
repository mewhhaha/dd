return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { op_normalize_headers, op_sorted_headers } = core.ops;
  const lower = p.StringPrototypeToLowerCase;
  const slots = p.Symbol("header list");
  const sorted = new p.SafeWeakMap();
  const guard = p.Symbol("header guard");
  const iterable = p.Symbol("iterable headers");
  const byte = idl.converters.ByteString;
  const token = /^[!#$%&'*+.\^_`|~0-9a-zA-Z-]+$/;

  function nameOf(value) {
    const name = byte(value);
    if (!p.RegExpPrototypeTest(token, name))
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
    return op_normalize_headers(pairs) ?? pairs;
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
    appendHeader,
    fillHeaders,
    fillHeaderList,
    getHeader,
    headersFromHeaderList,
    normalizeHostHeaders: normalize,
    headerListFromHeaders: (value) => value[slots],
    guardFromHeaders: (value) => value[guard],
  };
})();
