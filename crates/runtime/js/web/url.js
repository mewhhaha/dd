// Each Rust parse or setter returns one immutable snapshot of the URL components.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const params = core.loadExtScript("ext:web/search_params.js");
  const { inspectFields, privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { op_url_record } = core.ops;
  const parseUrlFast = op_url_record.fast;
  const usv = idl.converters.USVString;
  const slice = p.StringPrototypeSlice;
  const floor = p.MathFloor;
  const urlSelf = p.Symbol("URL self");
  const urlHref = p.Symbol("URL href");
  const urlPacked = p.Symbol("URL packed");
  const urlPath = p.Symbol("URL pathname");
  const urlParams = p.Symbol("URL searchParams");
  const initPacked = p.Symbol("parsed packed URL");
  const initRecord = p.Symbol("parsed record URL");

  // 4-slot scalar cache for static canonical ASCII URLs without query/hash.
  const fastUrlKeys = [null, null, null, null];
  const fastUrlPacked = [-1, -1, -1, -1];
  const fastUrlPaths = [null, null, null, null];
  let fastUrlNext = 0;

  // Scratch slots for URL.parse internal construction without adding extra
  // default parameters to the URL constructor.
  let pendingHref = "";
  let pendingPacked = -1;
  let pendingPath = null;

  function assertUrl(self) {
    if (
      self === null
      || (typeof self !== "object" && typeof self !== "function")
      || self[urlSelf] !== self
    ) {
      const err = new p.TypeError('Value of "this" must be of type URL');
      err.code = "ERR_INVALID_THIS";
      throw err;
    }
  }

  function parseSlow(input, base) {
    input = usv(input);
    return base === undefined ? op_url_record(0, input, "") : op_url_record(1, input, usv(base));
  }

  function updateUrlQuery(url, query) {
    const rec = op_url_record(9, url[urlHref], query);
    url[urlHref] = rec.href;
    url[urlPacked] = rec;
    url[urlPath] = null;
  }

  function setComponent(self, mode, value) {
    assertUrl(self);
    value = usv(value);
    const record = op_url_record(mode, self[urlHref], value);
    if (record !== null) {
      self[urlHref] = record.href;
      self[urlPacked] = record;
      self[urlPath] = null;
      if (mode === 9 && self[urlParams] !== null) {
        params.resetSearchParams(self[urlParams], slice(record.search, 1), false, false);
      }
    }
  }

  class URL {
    constructor(input, base = undefined) {
      if (arguments.length < 1) {
        idl.requiredArguments(arguments.length, 1, "Failed to construct 'URL'");
      }
      if (input === initPacked) {
        this[urlSelf] = this;
        this[urlHref] = pendingHref;
        this[urlPacked] = pendingPacked;
        this[urlPath] = pendingPath;
        this[urlParams] = null;
        return;
      }
      if (input === initRecord) {
        this[urlSelf] = this;
        this[urlHref] = base.href;
        this[urlPacked] = base;
        this[urlPath] = null;
        this[urlParams] = null;
        return;
      }
      if (base === undefined && typeof input === "string") {
        for (let i = 0; i < 4; i++) {
          if (fastUrlKeys[i] === input) {
            this[urlSelf] = this;
            this[urlHref] = input;
            this[urlPacked] = fastUrlPacked[i];
            this[urlPath] = fastUrlPaths[i];
            this[urlParams] = null;
            return;
          }
        }
        const fast = parseUrlFast(input);
        if (fast >= 0) {
          this[urlSelf] = this;
          this[urlHref] = input;
          this[urlPacked] = fast;
          const p3 = (fast >>> 12) & 1023;
          const p4 = (fast >>> 22) & 1023;
          if (input.length <= 256 && p4 === input.length) {
            const path = slice(input, (fast >>> 2) & 1023, p3);
            this[urlPath] = path;
            fastUrlKeys[fastUrlNext] = input;
            fastUrlPacked[fastUrlNext] = fast;
            fastUrlPaths[fastUrlNext] = path;
            fastUrlNext = (fastUrlNext + 1) & 3;
          } else {
            this[urlPath] = null;
          }
          this[urlParams] = null;
          return;
        }
      }
      const str = usv(input);
      const record = base === undefined ? op_url_record(0, str, "") : op_url_record(1, str, usv(base));
      if (record === null) throw new p.TypeError("Invalid URL: '" + str + "'");
      this[urlSelf] = this;
      this[urlHref] = record.href;
      this[urlPacked] = record;
      this[urlPath] = null;
      this[urlParams] = null;
    }
    static parse(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URL.parse");
      if (base === undefined && typeof input === "string") {
        for (let i = 0; i < 4; i++) {
          if (fastUrlKeys[i] === input) {
            pendingHref = input;
            pendingPacked = fastUrlPacked[i];
            pendingPath = fastUrlPaths[i];
            return new URL(initPacked);
          }
        }
        const fast = parseUrlFast(input);
        if (fast >= 0) {
          pendingHref = input;
          pendingPacked = fast;
          pendingPath = null;
          return new URL(initPacked);
        }
      }
      const record = parseSlow(input, base);
      return record === null ? null : new URL(initRecord, record);
    }
    static canParse(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URL.canParse");
      if (base === undefined && typeof input === "string") {
        for (let i = 0; i < 4; i++) {
          if (fastUrlKeys[i] === input) return true;
        }
        if (parseUrlFast(input) >= 0) return true;
      }
      return parseSlow(input, base) !== null;
    }
    get href() {
      assertUrl(this);
      return this[urlHref];
    }
    set href(value) {
      assertUrl(this);
      value = usv(value);
      const fast = parseUrlFast(value);
      if (fast >= 0) {
        this[urlHref] = value;
        this[urlPacked] = fast;
        this[urlPath] = null;
        if (this[urlParams] !== null) {
          const p3 = (fast >>> 12) & 1023;
          const p4 = (fast >>> 22) & 1023;
          params.resetSearchParams(
            this[urlParams],
            p4 > p3 ? slice(value, p3 + 1, p4) : "",
            (fast & 1) === 1,
            true,
          );
        }
        return;
      }
      const record = op_url_record(0, value, "");
      if (record === null) throw new p.TypeError("Invalid URL: '" + value + "'");
      this[urlHref] = record.href;
      this[urlPacked] = record;
      this[urlPath] = null;
      if (this[urlParams] !== null) {
        params.resetSearchParams(this[urlParams], slice(record.search, 1), false, false);
      }
    }
    get origin() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number" ? slice(this[urlHref], 0, (k >>> 2) & 1023) : k.origin;
    }
    get hash() {
      assertUrl(this);
      const k = this[urlPacked];
      if (typeof k === "number") {
        const p4 = (k >>> 22) & 1023;
        return p4 < this[urlHref].length ? slice(this[urlHref], p4) : "";
      }
      return k.hash;
    }
    set hash(value) {
      setComponent(this, 2, value);
    }
    get host() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number"
        ? slice(this[urlHref], 7 + ((k >>> 1) & 1), (k >>> 2) & 1023)
        : k.host;
    }
    set host(value) {
      setComponent(this, 3, value);
    }
    get hostname() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number"
        ? slice(this[urlHref], 7 + ((k >>> 1) & 1), floor(k / 4294967296))
        : k.hostname;
    }
    set hostname(value) {
      setComponent(this, 4, value);
    }
    get password() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number" ? "" : k.password;
    }
    set password(value) {
      setComponent(this, 5, value);
    }
    get pathname() {
      assertUrl(this);
      const path = this[urlPath];
      if (path !== null) return path;
      const k = this[urlPacked];
      if (typeof k === "number") {
        const p = slice(this[urlHref], (k >>> 2) & 1023, (k >>> 12) & 1023);
        this[urlPath] = p;
        return p;
      }
      return k.pathname;
    }
    set pathname(value) {
      setComponent(this, 6, value);
    }
    get port() {
      assertUrl(this);
      const k = this[urlPacked];
      if (typeof k === "number") {
        const p1 = floor(k / 4294967296);
        const p2 = (k >>> 2) & 1023;
        return p2 > p1 ? slice(this[urlHref], p1 + 1, p2) : "";
      }
      return k.port;
    }
    set port(value) {
      setComponent(this, 7, value);
    }
    get protocol() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number" ? ((k >>> 1) & 1 ? "https:" : "http:") : k.protocol;
    }
    set protocol(value) {
      setComponent(this, 8, value);
    }
    get search() {
      assertUrl(this);
      const k = this[urlPacked];
      if (typeof k === "number") {
        const p3 = (k >>> 12) & 1023;
        const p4 = (k >>> 22) & 1023;
        return p4 > p3 ? slice(this[urlHref], p3, p4) : "";
      }
      return k.search;
    }
    set search(value) {
      setComponent(this, 9, value);
    }
    get username() {
      assertUrl(this);
      const k = this[urlPacked];
      return typeof k === "number" ? "" : k.username;
    }
    set username(value) {
      setComponent(this, 10, value);
    }
    get searchParams() {
      assertUrl(this);
      let sp = this[urlParams];
      if (sp === null) {
        const k = this[urlPacked];
        if (typeof k === "number") {
          const p3 = (k >>> 12) & 1023;
          const p4 = (k >>> 22) & 1023;
          const q = p4 > p3 ? slice(this[urlHref], p3 + 1, p4) : "";
          sp = params.bindSearchParams(q, this, updateUrlQuery, (k & 1) === 1, true);
        } else {
          sp = params.bindSearchParams(slice(k.search, 1), this, updateUrlQuery, false, false);
        }
        this[urlParams] = sp;
      }
      return sp;
    }
    toString() {
      assertUrl(this);
      return this[urlHref];
    }
    toJSON() {
      assertUrl(this);
      return this[urlHref];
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
