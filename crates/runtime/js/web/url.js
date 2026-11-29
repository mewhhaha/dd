// Each Rust parse or setter returns one immutable snapshot of the URL components.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const params = core.loadExtScript("ext:web/search_params.js");
  const { inspectFields, privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { op_url_record } = core.ops;
  const usv = idl.converters.USVString;
  const init = p.Symbol("parsed URL");
  function parse(input, base) {
    input = usv(input);
    return base === undefined ? op_url_record(0, input, "") : op_url_record(1, input, usv(base));
  }

  class URL {
    #record;
    #params = null;
    constructor(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "Failed to construct 'URL'");
      if (input === init) {
        this.#record = base;
      } else {
        input = usv(input);
        this.#record = parse(input, base);
        if (this.#record === null) throw new p.TypeError("Invalid URL: '" + input + "'");
      }
      this[idl.brand] = idl.brand;
    }
    static parse(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URL.parse");
      const record = parse(input, base);
      return record === null ? null : new URL(init, record);
    }
    static canParse(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URL.canParse");
      return parse(input, base) !== null;
    }
    #replace(record) {
      this.#record = record;
      if (this.#params !== null) {
        params.resetSearchParams(this.#params, p.StringPrototypeSlice(record.search, 1));
      }
    }
    #set(mode, value) {
      value = usv(value);
      const record = op_url_record(mode, this.#record.href, value);
      if (record !== null) {
        if (mode === 9) this.#replace(record);
        else this.#record = record;
      }
    }
    get href() {
      return this.#record.href;
    }
    set href(value) {
      value = usv(value);
      const record = parse(value);
      if (record === null) throw new p.TypeError("Invalid URL: '" + value + "'");
      this.#replace(record);
    }
    get origin() {
      return this.#record.origin;
    }
    get hash() {
      return this.#record.hash;
    }
    set hash(value) {
      this.#set(2, value);
    }
    get host() {
      return this.#record.host;
    }
    set host(value) {
      this.#set(3, value);
    }
    get hostname() {
      return this.#record.hostname;
    }
    set hostname(value) {
      this.#set(4, value);
    }
    get password() {
      return this.#record.password;
    }
    set password(value) {
      this.#set(5, value);
    }
    get pathname() {
      return this.#record.pathname;
    }
    set pathname(value) {
      this.#set(6, value);
    }
    get port() {
      return this.#record.port;
    }
    set port(value) {
      this.#set(7, value);
    }
    get protocol() {
      return this.#record.protocol;
    }
    set protocol(value) {
      this.#set(8, value);
    }
    get search() {
      return this.#record.search;
    }
    set search(value) {
      this.#set(9, value);
    }
    get username() {
      return this.#record.username;
    }
    set username(value) {
      this.#set(10, value);
    }
    get searchParams() {
      return (this.#params ??= params.bindSearchParams(
        p.StringPrototypeSlice(this.#record.search, 1),
        (query) => {
          this.#record = op_url_record(9, this.#record.href, query);
        },
      ));
    }
    toString() {
      return this.#record.href;
    }
    toJSON() {
      return this.#record.href;
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          keys: [
            "href",
            "origin",
            "protocol",
            "username",
            "password",
            "host",
            "hostname",
            "port",
            "pathname",
            "hash",
            "search",
          ],
          evaluate: p.ObjectPrototypeIsPrototypeOf(URL.prototype, this),
        }),
        options,
      );
    }
    [p.SymbolFor("nodejs.util.inspect.custom")](_depth, options, inspect) {
      return this[privateCustomInspect](inspect, options);
    }
  }
  idl.configureInterface(URL);
  return {
    URL,
    URLSearchParams: params.URLSearchParams,
    URLSearchParamsPrototype: params.URLSearchParamsPrototype,
    parseUrlEncoded: params.parseUrlEncoded,
  };
})();
