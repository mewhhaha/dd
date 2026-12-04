// The ordered list and its owner live together in the worker snapshot. Rust
// handles application/x-www-form-urlencoded parsing and serialization.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const parse = core.ops.op_url_parse_search_params;
  const serialize = core.ops.op_url_stringify_search_params;
  const usv = idl.converters.USVString;
  const list = p.Symbol("query pairs");
  const raw = p.Symbol("raw query");
  const iterable = p.Symbol("iterable query pairs");
  const owner = p.Symbol("update URL");
  const ownerUpdate = p.Symbol("update URL fn");
  const one = ["name"];
  const two = ["name", "value"];
  function check(self, count, args) {
    idl.assertBranded(self, URLSearchParams.prototype, "URLSearchParams");
    idl.requiredArguments(count, args.length, "URLSearchParams", args);
  }
  function toUsvFast(value) {
    if (typeof value === "string") {
      if (value.length === 1 && p.StringPrototypeCharCodeAt(value, 0) < 0xd800) return value;
      return p.StringPrototypeToWellFormed(value);
    }
    return usv(value);
  }
  function isPlainQuery(query) {
    return p.StringPrototypeIndexOf(query, "%") < 0 && p.StringPrototypeIndexOf(query, "+") < 0;
  }
  function ensureList(params) {
    let pairs = params[list];
    if (pairs === null) {
      pairs = params[raw] ? parseQuery(params[raw]) : [];
      params[list] = pairs;
      params[raw] = null;
    }
    return pairs;
  }
  function changed(params) {
    if (params[owner] !== null) {
      const serialized = serialize(ensureList(params));
      if (params[ownerUpdate] !== null) params[ownerUpdate](params[owner], serialized);
      else params[owner](serialized);
    }
  }
  function tupleError() {
    const err = new p.TypeError("Each query pair must be an iterable [name, value] tuple");
    err.code = "ERR_INVALID_TUPLE";
    return err;
  }
  function parseQuery(query) {
    if (!query) return [];
    if (!isPlainQuery(query)) {
      return parse(query);
    }
    const pairs = [];
    const len = query.length;
    let start = 0;
    while (start < len) {
      let end = p.StringPrototypeIndexOf(query, "&", start);
      if (end < 0) end = len;
      if (end > start) {
        const eq = p.StringPrototypeIndexOf(query, "=", start);
        if (eq < 0 || eq >= end) {
          p.ArrayPrototypePush(pairs, [p.StringPrototypeSlice(query, start, end), ""]);
        } else {
          p.ArrayPrototypePush(pairs, [
            p.StringPrototypeSlice(query, start, eq),
            p.StringPrototypeSlice(query, eq + 1, end),
          ]);
        }
      }
      start = end + 1;
    }
    return pairs;
  }
  function initial(input) {
    if (input === undefined) return [];
    if (idl.type(input) !== "Object") {
      let query = usv(input);
      if (query[0] === "?") query = p.StringPrototypeSlice(query, 1);
      return query ? parseQuery(query) : [];
    }
    const iterator = input[p.SymbolIterator];
    if (iterator == null) {
      const record = { __proto__: null };
      const keys = p.ReflectOwnKeys(input);
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        if (p.ObjectGetOwnPropertyDescriptor(input, key)?.enumerable)
          record[usv(key)] = usv(input[key]);
      }
      return p.ObjectEntries(record);
    }
    if (typeof iterator !== "function") {
      const error = new p.TypeError("Query pairs must be iterable");
      error.code = "ERR_ARG_NOT_ITERABLE";
      throw error;
    }
    const pairs = [];
    const outer = p.ReflectApply(iterator, input, []);
    if (!outer || typeof outer.next !== "function") throw tupleError();
    for (;;) {
      const step = outer.next();
      if (idl.type(step) !== "Object") throw tupleError();
      if (step.done) return pairs;
      const pair = step.value;
      if (idl.type(pair) !== "Object" || typeof pair[p.SymbolIterator] !== "function")
        throw tupleError();
      const fields = p.ArrayFrom(pair, usv);
      if (fields.length !== 2) throw tupleError();
      p.ArrayPrototypePush(pairs, fields);
    }
  }
  class URLSearchParams {
    constructor(input = undefined) {
      this[idl.brand] = idl.brand;
      this[owner] = null;
      this[ownerUpdate] = null;
      if (input === undefined) {
        this[raw] = "";
        this[list] = null;
      } else if (typeof input === "string") {
        let query = usv(input);
        if (query.length > 0 && p.StringPrototypeCharCodeAt(query, 0) === 63) {
          query = p.StringPrototypeSlice(query, 1);
        }
        if (isPlainQuery(query)) {
          this[raw] = query;
          this[list] = null;
        } else {
          this[raw] = null;
          this[list] = parse(query);
        }
      } else {
        this[raw] = null;
        this[list] = initial(input);
      }
    }
    get [iterable]() {
      return ensureList(this);
    }
    get size() {
      idl.assertBranded(this, URLSearchParams.prototype);
      return ensureList(this).length;
    }
    append(name, value) {
      check(this, arguments.length, two);
      p.ArrayPrototypePush(ensureList(this), [usv(name), usv(value)]);
      changed(this);
    }
    set(name, value) {
      check(this, arguments.length, two);
      name = usv(name);
      value = usv(value);
      let first = true;
      this[list] = p.ArrayPrototypeFilter(ensureList(this), (pair) => {
        if (pair[0] !== name) return true;
        if (!first) return false;
        pair[1] = value;
        first = false;
        return true;
      });
      if (first) p.ArrayPrototypePush(this[list], [name, value]);
      changed(this);
    }
    delete(name, value = undefined) {
      check(this, arguments.length, one);
      name = usv(name);
      if (value !== undefined) value = usv(value);
      this[list] = p.ArrayPrototypeFilter(
        ensureList(this),
        (pair) => pair[0] !== name || (value !== undefined && pair[1] !== value),
      );
      changed(this);
    }
    get(name) {
      if (arguments.length < 1) check(this, arguments.length, one);
      else idl.assertBranded(this, URLSearchParams.prototype, "URLSearchParams");
      const q = this[raw];
      if (q !== null) {
        const len = q.length;
        if (len === 0) {
          toUsvFast(name);
          return null;
        }
        name = toUsvFast(name);
        const nlen = name.length;
        if (nlen === 1 && len >= 2 && q[0] === name && q[1] === "=") {
          const amp = p.StringPrototypeIndexOf(q, "&", 2);
          return amp < 0 ? p.StringPrototypeSlice(q, 2) : p.StringPrototypeSlice(q, 2, amp);
        }
        let start = 0;
        while (start < len) {
          let end = p.StringPrototypeIndexOf(q, "&", start);
          if (end < 0) end = len;
          if (end > start) {
            const eq = p.StringPrototypeIndexOf(q, "=", start);
            const kEnd = eq < 0 || eq >= end ? end : eq;
            if (
              kEnd - start === nlen
              && (nlen === 0 || p.StringPrototypeStartsWith(q, name, start))
            ) {
              return kEnd === end ? "" : p.StringPrototypeSlice(q, eq + 1, end);
            }
          }
          start = end + 1;
        }
        return null;
      }
      name = toUsvFast(name);
      const pairs = this[list];
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name) return pairs[i][1];
      }
      return null;
    }
    getAll(name) {
      check(this, arguments.length, one);
      name = toUsvFast(name);
      const pairs = ensureList(this);
      const out = [];
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name) p.ArrayPrototypePush(out, pairs[i][1]);
      }
      return out;
    }
    has(name, value = undefined) {
      check(this, arguments.length, one);
      name = toUsvFast(name);
      const q = this[raw];
      if (q !== null && value === undefined) {
        const len = q.length;
        if (len === 0) return false;
        const nlen = name.length;
        let start = 0;
        while (start < len) {
          let end = p.StringPrototypeIndexOf(q, "&", start);
          if (end < 0) end = len;
          if (end > start) {
            const eq = p.StringPrototypeIndexOf(q, "=", start);
            const kEnd = eq < 0 || eq >= end ? end : eq;
            if (
              kEnd - start === nlen
              && (nlen === 0 || p.StringPrototypeStartsWith(q, name, start))
            ) {
              return true;
            }
          }
          start = end + 1;
        }
        return false;
      }
      if (value !== undefined) value = usv(value);
      const pairs = ensureList(this);
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name && (value === undefined || pairs[i][1] === value)) return true;
      }
      return false;
    }
    sort() {
      idl.assertBranded(this, URLSearchParams.prototype);
      p.ArrayPrototypeSort(ensureList(this), (a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      changed(this);
    }
    toString() {
      idl.assertBranded(this, URLSearchParams.prototype);
      return serialize(ensureList(this));
    }
    [p.SymbolFor("nodejs.util.inspect.custom")](_depth, options, inspect) {
      return this[privateCustomInspect](inspect, options);
    }
    [privateCustomInspect](inspect, options) {
      idl.assertBranded(this, URLSearchParams.prototype);
      if (options?.depth < 0) return "[Object]";
      const pairs = ensureList(this);
      if (!pairs.length) return "URLSearchParams {}";
      const items = p.ArrayPrototypeMap(
        pairs,
        (pair) => inspect(pair[0], options) + " => " + inspect(pair[1], options),
      );
      const line = "URLSearchParams { " + p.ArrayPrototypeJoin(items, ", ") + " }";
      return line.length > options?.breakLength
        ? "URLSearchParams {\n  " + p.ArrayPrototypeJoin(items, ",\n  ") + " }"
        : line;
    }
  }
  idl.mixinPairIterable("URLSearchParams", URLSearchParams, iterable, 0, 1);
  idl.configureInterface(URLSearchParams);
  idl.converters.URLSearchParams = idl.createInterfaceConverter(
    "URLSearchParams",
    URLSearchParams.prototype,
  );
  function resetSearchParams(params, query, knownPlain = false) {
    if (!query) {
      params[raw] = "";
      params[list] = null;
    } else if (knownPlain || isPlainQuery(query)) {
      params[raw] = query;
      params[list] = null;
    } else {
      params[raw] = null;
      params[list] = parse(query);
    }
  }
  function bindSearchParams(query, ownerObj, updateFn = null, knownPlain = false) {
    const params = p.ObjectCreate(URLSearchParams.prototype);
    params[idl.brand] = idl.brand;
    params[owner] = ownerObj;
    params[ownerUpdate] = updateFn;
    resetSearchParams(params, query, knownPlain);
    return params;
  }
  return {
    URLSearchParams,
    URLSearchParamsPrototype: URLSearchParams.prototype,
    bindSearchParams,
    resetSearchParams,
    parseUrlEncoded: (bytes) => parse(null, bytes),
  };
})();
