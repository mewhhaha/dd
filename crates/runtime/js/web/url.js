// Each Rust parse or setter returns one immutable snapshot of the URL components.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const params = core.loadExtScript("ext:web/search_params.js");
  const { inspectFields, privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { op_url_record } = core.ops;
  const parseUrlFast = op_url_record.fast;
  const usv = idl.converters.USVString;
  const charCodeAt = p.StringPrototypeCharCodeAt;
  const slice = p.StringPrototypeSlice;
  const startsWith = p.StringPrototypeStartsWith;
  const regexTest = p.RegExpPrototypeTest;
  const init = p.Symbol("parsed URL");
  const setQuerySlot = p.Symbol("URL set query");

  // Matches canonical non-empty ASCII query strings containing neither `%` nor `+`
  // nor `#` nor characters percent-encoded by WHATWG special-scheme URLs.
  const PLAIN_QUERY_RE = /^[a-zA-Z0-9\-_.~=&/:;,@!$()*?]+$/;

  const fastUrlCacheKeys = [null, null, null, null];
  const fastUrlCacheRecords = [null, null, null, null];
  let fastUrlCacheNext = 0;

  // 4-slot prefix cache for sharded URLs sharing the same origin + pathname
  // (e.g. `http://host/route?k=123`).
  const basePrefixKeys = [null, null, null, null];
  const basePrefixP0 = [0, 0, 0, 0];
  const basePrefixP1 = [0, 0, 0, 0];
  const basePrefixP2 = [0, 0, 0, 0];
  const basePrefixPathname = [null, null, null, null];
  let basePrefixNext = 0;

  class FastUrlRecord {
    constructor(href, p0, p1, p2, p3, p4, pathname = null, rawQuery = null, plainQuery = false) {
      this.href = href;
      this.p0 = p0;
      this.p1 = p1;
      this.p2 = p2;
      this.p3 = p3;
      this.p4 = p4;
      this._pathname = pathname;
      this._rawQuery = rawQuery;
      this._plainQuery = plainQuery;
    }
    get protocol() {
      return slice(this.href, 0, this.p0);
    }
    get username() {
      return "";
    }
    get password() {
      return "";
    }
    get hostname() {
      return slice(this.href, this.p0 + 2, this.p1);
    }
    get port() {
      return this.p2 > this.p1 ? slice(this.href, this.p1 + 1, this.p2) : "";
    }
    get host() {
      return slice(this.href, this.p0 + 2, this.p2);
    }
    get origin() {
      return slice(this.href, 0, this.p2);
    }
    get pathname() {
      return (this._pathname ??= slice(this.href, this.p2, this.p3));
    }
    get search() {
      return this.p4 > this.p3 ? slice(this.href, this.p3, this.p4) : "";
    }
    get hash() {
      return this.p4 < this.href.length ? slice(this.href, this.p4) : "";
    }
    rawQuery() {
      if (this._rawQuery !== null) return this._rawQuery;
      return this.p4 > this.p3 ? slice(this.href, this.p3 + 1, this.p4) : "";
    }
  }

  function parseFast(input) {
    for (let i = 0; i < 4; i++) {
      if (fastUrlCacheKeys[i] === input) {
        return fastUrlCacheRecords[i];
      }
    }
    const len = input.length;
    if (len <= 2048) {
      for (let i = 0; i < 4; i++) {
        const prefix = basePrefixKeys[i];
        if (prefix !== null) {
          const plen = prefix.length;
          if (len > plen + 1 && input[plen] === "?" && startsWith(input, prefix)) {
            const q = slice(input, plen + 1);
            if (regexTest(PLAIN_QUERY_RE, q)) {
              return new FastUrlRecord(
                input,
                basePrefixP0[i],
                basePrefixP1[i],
                basePrefixP2[i],
                plen,
                len,
                basePrefixPathname[i],
                q,
                true,
              );
            }
            break;
          }
        }
      }
    }
    const packed = parseUrlFast(input);
    if (typeof packed !== "string" || packed.length !== 5) {
      return null;
    }
    const p0 = charCodeAt(packed, 0);
    const p1 = charCodeAt(packed, 1);
    const p2 = charCodeAt(packed, 2);
    const p3 = charCodeAt(packed, 3);
    const p4 = charCodeAt(packed, 4);
    const record = new FastUrlRecord(input, p0, p1, p2, p3, p4);
    if (len <= 256 && p4 === p3 && p4 === len) {
      fastUrlCacheKeys[fastUrlCacheNext] = input;
      fastUrlCacheRecords[fastUrlCacheNext] = record;
      fastUrlCacheNext = (fastUrlCacheNext + 1) & 3;
    } else if (p3 < p4 && p4 === len && p3 <= 256) {
      const pathname = slice(input, p2, p3);
      record._pathname = pathname;
      basePrefixKeys[basePrefixNext] = slice(input, 0, p3);
      basePrefixP0[basePrefixNext] = p0;
      basePrefixP1[basePrefixNext] = p1;
      basePrefixP2[basePrefixNext] = p2;
      basePrefixPathname[basePrefixNext] = pathname;
      basePrefixNext = (basePrefixNext + 1) & 3;
    }
    return record;
  }

  function parse(input, base) {
    if (base === undefined && typeof input === "string") {
      const fast = parseFast(input);
      if (fast !== null) return fast;
    }
    input = usv(input);
    return base === undefined ? op_url_record(0, input, "") : op_url_record(1, input, usv(base));
  }

  function updateUrlQuery(url, query) {
    url[setQuerySlot](query);
  }

  class URL {
    #record;
    #params = null;
    constructor(input, base = undefined) {
      if (arguments.length < 1) {
        idl.requiredArguments(arguments.length, 1, "Failed to construct 'URL'");
      }
      if (input === init) {
        this.#record = base;
      } else if (base === undefined && typeof input === "string") {
        const fast = parseFast(input);
        if (fast !== null) {
          this.#record = fast;
        } else {
          input = usv(input);
          this.#record = op_url_record(0, input, "");
          if (this.#record === null) throw new p.TypeError("Invalid URL: '" + input + "'");
        }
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
    [setQuerySlot](query) {
      this.#record = op_url_record(9, this.#record.href, query);
    }
    #replace(record) {
      this.#record = record;
      if (this.#params !== null) {
        params.resetSearchParams(
          this.#params,
          record.rawQuery !== undefined ? record.rawQuery() : slice(record.search, 1),
        );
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
      const rec = this.#record;
      return (this.#params ??= params.bindSearchParams(
        rec.rawQuery !== undefined ? rec.rawQuery() : slice(rec.search, 1),
        this,
        updateUrlQuery,
        rec._plainQuery === true,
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
