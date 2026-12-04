// The ordered list and its owner live together in the worker snapshot. Rust
// handles application/x-www-form-urlencoded parsing and serialization.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const parse = core.ops.op_url_parse_search_params;
  const serialize = core.ops.op_url_stringify_search_params;
  const usv = idl.converters.USVString;
  const indexOf = p.StringPrototypeIndexOf;
  const startsWith = p.StringPrototypeStartsWith;
  const slice = p.StringPrototypeSlice;
  const charCodeAt = p.StringPrototypeCharCodeAt;
  const uspSelf = p.Symbol("URLSearchParams self");
  const uspRaw = p.Symbol("raw query");
  const uspList = p.Symbol("query pairs");
  const uspOwner = p.Symbol("update URL");
  const uspOwnerUpdate = p.Symbol("update URL fn");
  const uspAscii = p.Symbol("ascii query");
  const iterable = p.Symbol("iterable query pairs");
  const internalInit = p.Symbol("URLSearchParams internal");
  const one = ["name"];
  const two = ["name", "value"];

  // Scratch slots for bindSearchParams so URLSearchParams constructor stays
  // single-parameter (preserving URLSearchParams.length === 0 and fast call).
  let bindQuery = "";
  let bindOwner = null;
  let bindUpdate = null;
  let bindPlain = false;
  let bindAscii = false;

  function isURLSearchParams(v) {
    return v !== null && (typeof v === "object" || typeof v === "function") && v[uspSelf] === v;
  }
  function assertURLSearchParams(v, name = undefined) {
    if (v === null || (typeof v !== "object" && typeof v !== "function") || v[uspSelf] !== v) {
      const err = new p.TypeError(
        name ? 'Value of "this" must be of type ' + name : "Illegal invocation",
      );
      err.code = "ERR_INVALID_THIS";
      throw err;
    }
  }
  function check(self, count, args) {
    assertURLSearchParams(self, "URLSearchParams");
    idl.requiredArguments(count, args.length, "URLSearchParams", args);
  }
  function toUsvFast(value) {
    if (typeof value === "string") {
      if (value.length === 1 && charCodeAt(value, 0) < 0xd800) return value;
      return p.StringPrototypeToWellFormed(value);
    }
    return usv(value);
  }
  function isPlainQuery(query) {
    return indexOf(query, "%") < 0 && indexOf(query, "+") < 0;
  }
  function ensureList(params) {
    let pairs = params[uspList];
    if (pairs === null) {
      pairs = params[uspRaw] ? parseQuery(params[uspRaw]) : [];
      params[uspList] = pairs;
      params[uspRaw] = null;
      params[uspAscii] = false;
    }
    return pairs;
  }
  function changed(params) {
    if (params[uspOwner] !== null) {
      const serialized = serialize(ensureList(params));
      if (params[uspOwnerUpdate] !== null) params[uspOwnerUpdate](params[uspOwner], serialized);
      else params[uspOwner](serialized);
    }
  }
  function resetSearchParams(params, query, knownPlain = false, knownAscii = false) {
    if (!query) {
      params[uspRaw] = "";
      params[uspList] = null;
      params[uspAscii] = true;
    } else if (knownPlain || isPlainQuery(query)) {
      params[uspRaw] = query;
      params[uspList] = null;
      params[uspAscii] = knownAscii;
    } else {
      params[uspRaw] = null;
      params[uspList] = parse(query);
      params[uspAscii] = false;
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
      let end = indexOf(query, "&", start);
      if (end < 0) end = len;
      if (end > start) {
        const eq = indexOf(query, "=", start);
        if (eq < 0 || eq >= end) {
          p.ArrayPrototypePush(pairs, [slice(query, start, end), ""]);
        } else {
          p.ArrayPrototypePush(pairs, [
            slice(query, start, eq),
            slice(query, eq + 1, end),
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
      if (query[0] === "?") query = slice(query, 1);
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
      this[uspSelf] = this;
      if (input === internalInit) {
        this[uspOwner] = bindOwner;
        this[uspOwnerUpdate] = bindUpdate;
        if (!bindQuery) {
          this[uspRaw] = "";
          this[uspList] = null;
          this[uspAscii] = true;
        } else if (bindPlain || isPlainQuery(bindQuery)) {
          this[uspRaw] = bindQuery;
          this[uspList] = null;
          this[uspAscii] = bindAscii;
        } else {
          this[uspRaw] = null;
          this[uspList] = parse(bindQuery);
          this[uspAscii] = false;
        }
        return;
      }
      this[uspOwner] = null;
      this[uspOwnerUpdate] = null;
      if (input === undefined) {
        this[uspRaw] = "";
        this[uspList] = null;
        this[uspAscii] = true;
      } else if (typeof input === "string") {
        let query = usv(input);
        if (query.length > 0 && charCodeAt(query, 0) === 63) {
          query = slice(query, 1);
        }
        if (isPlainQuery(query)) {
          this[uspRaw] = query;
          this[uspList] = null;
          this[uspAscii] = false;
        } else {
          this[uspRaw] = null;
          this[uspList] = parse(query);
          this[uspAscii] = false;
        }
      } else {
        this[uspRaw] = null;
        this[uspList] = initial(input);
        this[uspAscii] = false;
      }
    }
    get [iterable]() {
      return ensureList(this);
    }
    get size() {
      assertURLSearchParams(this);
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
      this[uspList] = p.ArrayPrototypeFilter(ensureList(this), (pair) => {
        if (pair[0] !== name) return true;
        if (!first) return false;
        pair[1] = value;
        first = false;
        return true;
      });
      if (first) p.ArrayPrototypePush(this[uspList], [name, value]);
      changed(this);
    }
    delete(name, value = undefined) {
      check(this, arguments.length, one);
      name = usv(name);
      if (value !== undefined) value = usv(value);
      this[uspList] = p.ArrayPrototypeFilter(
        ensureList(this),
        (pair) => pair[0] !== name || (value !== undefined && pair[1] !== value),
      );
      changed(this);
    }
    get(name) {
      if (
        this === null
        || (typeof this !== "object" && typeof this !== "function")
        || this[uspSelf] !== this
      ) {
        assertURLSearchParams(this, "URLSearchParams");
      }
      if (arguments.length < 1) {
        idl.requiredArguments(arguments.length, 1, "URLSearchParams", one);
      }
      const q = this[uspRaw];
      if (q !== null) {
        if (typeof name !== "string") {
          name = usv(name);
        } else if (!this[uspAscii]) {
          name = toUsvFast(name);
        }
        const len = q.length;
        if (len === 0) return null;
        const nlen = name.length;
        if (nlen === 1) {
          if (len >= 2 && q[1] === "=" && q[0] === name && name !== "&" && name !== "=") {
            const amp = indexOf(q, "&", 2);
            return amp < 0 ? slice(q, 2) : slice(q, 2, amp);
          }
        } else if (
          nlen > 1
          && len > nlen
          && q[nlen] === "="
          && startsWith(q, name)
          && indexOf(name, "&") < 0
          && indexOf(name, "=") < 0
        ) {
          const vStart = nlen + 1;
          const amp = indexOf(q, "&", vStart);
          return amp < 0 ? slice(q, vStart) : slice(q, vStart, amp);
        }
        let start = 0;
        while (start < len) {
          let end = indexOf(q, "&", start);
          if (end < 0) end = len;
          if (end > start) {
            const eq = indexOf(q, "=", start);
            const kEnd = eq < 0 || eq >= end ? end : eq;
            if (
              kEnd - start === nlen
              && (nlen === 0 || startsWith(q, name, start))
            ) {
              return kEnd === end ? "" : slice(q, eq + 1, end);
            }
          }
          start = end + 1;
        }
        return null;
      }
      name = toUsvFast(name);
      const pairs = this[uspList];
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
      const q = this[uspRaw];
      if (q !== null && value === undefined) {
        if (typeof name !== "string") {
          name = usv(name);
        } else if (!this[uspAscii]) {
          name = toUsvFast(name);
        }
        const len = q.length;
        if (len === 0) return false;
        const nlen = name.length;
        if (nlen === 1) {
          if (len >= 2 && q[1] === "=" && q[0] === name && name !== "&" && name !== "=") {
            return true;
          }
        } else if (
          nlen > 1
          && len > nlen
          && q[nlen] === "="
          && startsWith(q, name)
          && indexOf(name, "&") < 0
          && indexOf(name, "=") < 0
        ) {
          return true;
        }
        let start = 0;
        while (start < len) {
          let end = indexOf(q, "&", start);
          if (end < 0) end = len;
          if (end > start) {
            const eq = indexOf(q, "=", start);
            const kEnd = eq < 0 || eq >= end ? end : eq;
            if (
              kEnd - start === nlen
              && (nlen === 0 || startsWith(q, name, start))
            ) {
              return true;
            }
          }
          start = end + 1;
        }
        return false;
      }
      name = toUsvFast(name);
      if (value !== undefined) value = usv(value);
      const pairs = ensureList(this);
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name && (value === undefined || pairs[i][1] === value)) return true;
      }
      return false;
    }
    sort() {
      assertURLSearchParams(this);
      p.ArrayPrototypeSort(ensureList(this), (a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      changed(this);
    }
    toString() {
      assertURLSearchParams(this);
      return serialize(ensureList(this));
    }
    [p.SymbolFor("nodejs.util.inspect.custom")](_depth, options, inspect) {
      return this[privateCustomInspect](inspect, options);
    }
    [privateCustomInspect](inspect, options) {
      assertURLSearchParams(this);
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
  idl.mixinPairIterable(
    "URLSearchParams",
    URLSearchParams,
    iterable,
    0,
    1,
    (self) => assertURLSearchParams(self, "URLSearchParams"),
  );
  idl.configureInterface(URLSearchParams);
  idl.converters.URLSearchParams = idl.createInterfaceConverter(
    "URLSearchParams",
    URLSearchParams.prototype,
    isURLSearchParams,
  );
  function bindSearchParams(query, ownerObj, updateFn = null, knownPlain = false, knownAscii = false) {
    bindQuery = query;
    bindOwner = ownerObj;
    bindUpdate = updateFn;
    bindPlain = knownPlain;
    bindAscii = knownAscii;
    return new URLSearchParams(internalInit);
  }
  return {
    URLSearchParams,
    URLSearchParamsPrototype: URLSearchParams.prototype,
    bindSearchParams,
    resetSearchParams,
    parseUrlEncoded: (bytes) => parse(null, bytes),
  };
})();
