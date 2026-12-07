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
  const uspSlot = p.Symbol("URLSearchParams state");
  const iterable = p.Symbol("iterable query pairs");
  const internalInit = p.Symbol("URLSearchParams internal");
  const RECORD = p.ObjectFreeze(p.ObjectCreate(null));
  const one = ["name"];
  const two = ["name", "value"];

  function UspState(owner, raw, list, ascii, urlOwner, urlUpdate) {
    this.owner = owner;
    this.raw = raw;
    this.list = list;
    this.ascii = ascii;
    this.urlOwner = urlOwner;
    this.urlUpdate = urlUpdate;
  }
  UspState.prototype = RECORD;

  // Scratch slots for bindSearchParams so URLSearchParams constructor stays
  // single-parameter (preserving URLSearchParams.length === 0 and fast call).
  let bindQuery = "";
  let bindOwner = null;
  let bindUpdate = null;
  let bindPlain = false;
  let bindAscii = false;

  function isURLSearchParams(v) {
    if (v === null || (typeof v !== "object" && typeof v !== "function")) return false;
    const st = v[uspSlot];
    return st !== undefined && st.owner === v;
  }
  function uspState(v, name = undefined) {
    if (v !== null && (typeof v === "object" || typeof v === "function")) {
      const st = v[uspSlot];
      if (st !== undefined && st.owner === v) return st;
    }
    const err = new p.TypeError(
      name ? 'Value of "this" must be of type ' + name : "Illegal invocation",
    );
    err.code = "ERR_INVALID_THIS";
    throw err;
  }
  function check(self, count, args) {
    const st = uspState(self, "URLSearchParams");
    idl.requiredArguments(count, args.length, "URLSearchParams", args);
    return st;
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
  function ensureList(st) {
    let pairs = st.list;
    if (pairs === null) {
      pairs = st.raw ? parseQuery(st.raw) : [];
      st.list = pairs;
      st.raw = null;
      st.ascii = false;
    }
    return pairs;
  }
  function changed(st) {
    if (st.urlOwner !== null) {
      const serialized = serialize(ensureList(st));
      if (st.urlUpdate !== null) st.urlUpdate(st.urlOwner, serialized);
      else st.urlOwner(serialized);
    }
  }
  function resetSearchParams(params, query, knownPlain = false, knownAscii = false) {
    const st = params[uspSlot];
    if (!query) {
      st.raw = "";
      st.list = null;
      st.ascii = true;
    } else if (knownPlain || isPlainQuery(query)) {
      st.raw = query;
      st.list = null;
      st.ascii = knownAscii;
    } else {
      st.raw = null;
      st.list = parse(query);
      st.ascii = false;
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
      if (input === internalInit) {
        if (!bindQuery) {
          this[uspSlot] = new UspState(this, "", null, true, bindOwner, bindUpdate);
        } else if (bindPlain || isPlainQuery(bindQuery)) {
          this[uspSlot] = new UspState(this, bindQuery, null, bindAscii, bindOwner, bindUpdate);
        } else {
          this[uspSlot] = new UspState(this, null, parse(bindQuery), false, bindOwner, bindUpdate);
        }
        return;
      }
      if (input === undefined) {
        this[uspSlot] = new UspState(this, "", null, true, null, null);
      } else if (typeof input === "string") {
        let query = usv(input);
        if (query.length > 0 && charCodeAt(query, 0) === 63) {
          query = slice(query, 1);
        }
        if (isPlainQuery(query)) {
          this[uspSlot] = new UspState(this, query, null, false, null, null);
        } else {
          this[uspSlot] = new UspState(this, null, parse(query), false, null, null);
        }
      } else {
        this[uspSlot] = new UspState(this, null, initial(input), false, null, null);
      }
    }
    get [iterable]() {
      return ensureList(uspState(this, "URLSearchParams"));
    }
    get size() {
      return ensureList(uspState(this)).length;
    }
    append(name, value) {
      const st = check(this, arguments.length, two);
      p.ArrayPrototypePush(ensureList(st), [usv(name), usv(value)]);
      changed(st);
    }
    set(name, value) {
      const st = check(this, arguments.length, two);
      name = usv(name);
      value = usv(value);
      let first = true;
      st.list = p.ArrayPrototypeFilter(ensureList(st), (pair) => {
        if (pair[0] !== name) return true;
        if (!first) return false;
        pair[1] = value;
        first = false;
        return true;
      });
      if (first) p.ArrayPrototypePush(st.list, [name, value]);
      changed(st);
    }
    delete(name, value = undefined) {
      const st = check(this, arguments.length, one);
      name = usv(name);
      if (value !== undefined) value = usv(value);
      st.list = p.ArrayPrototypeFilter(
        ensureList(st),
        (pair) => pair[0] !== name || (value !== undefined && pair[1] !== value),
      );
      changed(st);
    }
    get(name) {
      const st = uspState(this, "URLSearchParams");
      if (arguments.length < 1) {
        idl.requiredArguments(arguments.length, 1, "URLSearchParams", one);
      }
      const q = st.raw;
      if (q !== null) {
        if (typeof name !== "string") {
          name = usv(name);
        } else if (!st.ascii) {
          name = toUsvFast(name);
        }
        const len = q.length;
        if (len === 0) return null;
        const nlen = name.length;
        if (nlen === 1) {
          const n0 = charCodeAt(name, 0);
          if (len >= 2 && charCodeAt(q, 1) === 61 && charCodeAt(q, 0) === n0 && n0 !== 38 && n0 !== 61) {
            const amp = indexOf(q, "&", 2);
            return amp < 0 ? slice(q, 2) : slice(q, 2, amp);
          }
        } else if (
          nlen > 1
          && len > nlen
          && charCodeAt(q, nlen) === 61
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
      const pairs = st.list;
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name) return pairs[i][1];
      }
      return null;
    }
    getAll(name) {
      const st = check(this, arguments.length, one);
      name = toUsvFast(name);
      const pairs = ensureList(st);
      const out = [];
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name) p.ArrayPrototypePush(out, pairs[i][1]);
      }
      return out;
    }
    has(name, value = undefined) {
      const st = check(this, arguments.length, one);
      const q = st.raw;
      if (q !== null && value === undefined) {
        if (typeof name !== "string") {
          name = usv(name);
        } else if (!st.ascii) {
          name = toUsvFast(name);
        }
        const len = q.length;
        if (len === 0) return false;
        const nlen = name.length;
        if (nlen === 1) {
          const n0 = charCodeAt(name, 0);
          if (len >= 2 && charCodeAt(q, 1) === 61 && charCodeAt(q, 0) === n0 && n0 !== 38 && n0 !== 61) {
            return true;
          }
        } else if (
          nlen > 1
          && len > nlen
          && charCodeAt(q, nlen) === 61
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
      const pairs = ensureList(st);
      for (let i = 0; i < pairs.length; i++) {
        if (pairs[i][0] === name && (value === undefined || pairs[i][1] === value)) return true;
      }
      return false;
    }
    sort() {
      const st = uspState(this);
      p.ArrayPrototypeSort(ensureList(st), (a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      changed(st);
    }
    toString() {
      return serialize(ensureList(uspState(this)));
    }
    [p.SymbolFor("nodejs.util.inspect.custom")](_depth, options, inspect) {
      return this[privateCustomInspect](inspect, options);
    }
    [privateCustomInspect](inspect, options) {
      const st = uspState(this);
      if (options?.depth < 0) return "[Object]";
      const pairs = ensureList(st);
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
    (self) => uspState(self, "URLSearchParams"),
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
