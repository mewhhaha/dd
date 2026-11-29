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
  const owner = p.Symbol("update URL");
  const one = ["name"];
  const two = ["name", "value"];
  function check(self, count, args) {
    idl.assertBranded(self, URLSearchParams.prototype, "URLSearchParams");
    idl.requiredArguments(count, args.length, "URLSearchParams", args);
  }
  function changed(params) {
    if (params[owner] !== null) params[owner](serialize(params[list]));
  }
  function tupleError() {
    const err = new p.TypeError("Each query pair must be an iterable [name, value] tuple");
    err.code = "ERR_INVALID_TUPLE";
    return err;
  }
  function initial(input) {
    if (input === undefined) return [];
    if (idl.type(input) !== "Object") {
      let query = usv(input);
      if (query[0] === "?") query = p.StringPrototypeSlice(query, 1);
      return query ? parse(query) : [];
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
      this[list] = initial(input);
      this[owner] = null;
    }
    get size() {
      idl.assertBranded(this, URLSearchParams.prototype);
      return this[list].length;
    }
    append(name, value) {
      check(this, arguments.length, two);
      p.ArrayPrototypePush(this[list], [usv(name), usv(value)]);
      changed(this);
    }
    set(name, value) {
      check(this, arguments.length, two);
      name = usv(name);
      value = usv(value);
      let first = true;
      this[list] = p.ArrayPrototypeFilter(this[list], (pair) => {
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
        this[list],
        (pair) => pair[0] !== name || (value !== undefined && pair[1] !== value),
      );
      changed(this);
    }
    get(name) {
      check(this, arguments.length, one);
      name = usv(name);
      const found = p.ArrayPrototypeFind(this[list], (pair) => pair[0] === name);
      return found === undefined ? null : found[1];
    }
    getAll(name) {
      check(this, arguments.length, one);
      name = usv(name);
      return p.ArrayPrototypeMap(
        p.ArrayPrototypeFilter(this[list], (pair) => pair[0] === name),
        (pair) => pair[1],
      );
    }
    has(name, value = undefined) {
      check(this, arguments.length, one);
      name = usv(name);
      if (value !== undefined) value = usv(value);
      return p.ArrayPrototypeSome(
        this[list],
        (pair) => pair[0] === name && (value === undefined || value === pair[1]),
      );
    }
    sort() {
      idl.assertBranded(this, URLSearchParams.prototype);
      p.ArrayPrototypeSort(this[list], (a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      changed(this);
    }
    toString() {
      idl.assertBranded(this, URLSearchParams.prototype);
      return serialize(this[list]);
    }
    [p.SymbolFor("nodejs.util.inspect.custom")](_depth, options, inspect) {
      return this[privateCustomInspect](inspect, options);
    }
    [privateCustomInspect](inspect, options) {
      idl.assertBranded(this, URLSearchParams.prototype);
      if (options?.depth < 0) return "[Object]";
      if (!this[list].length) return "URLSearchParams {}";
      const items = p.ArrayPrototypeMap(
        this[list],
        (pair) => inspect(pair[0], options) + " => " + inspect(pair[1], options),
      );
      const line = "URLSearchParams { " + p.ArrayPrototypeJoin(items, ", ") + " }";
      return line.length > options?.breakLength
        ? "URLSearchParams {\n  " + p.ArrayPrototypeJoin(items, ",\n  ") + " }"
        : line;
    }
  }
  idl.mixinPairIterable("URLSearchParams", URLSearchParams, list, 0, 1);
  idl.configureInterface(URLSearchParams);
  idl.converters.URLSearchParams = idl.createInterfaceConverter(
    "URLSearchParams",
    URLSearchParams.prototype,
  );
  function resetSearchParams(params, query) {
    params[list] = query ? parse(query) : [];
  }
  function bindSearchParams(query, update) {
    const params = new URLSearchParams();
    resetSearchParams(params, query);
    params[owner] = update;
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
