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
  const urlSlot = p.Symbol("URL state");
  const initPacked = p.Symbol("parsed packed URL");
  const initRecord = p.Symbol("parsed record URL");
  const RECORD = p.ObjectFreeze(p.ObjectCreate(null));

  function UrlState(owner, href, packed, path, query) {
    this.owner = owner;
    this.href = href;
    this.packed = packed;
    this.path = path;
    this.query = query;
    this.params = null;
  }
  UrlState.prototype = RECORD;

  // 4-slot scalar cache for static canonical ASCII URLs without hash.
  const fastUrlKeys = [null, null, null, null];
  const fastUrlPacked = [-1, -1, -1, -1];
  const fastUrlPaths = [null, null, null, null];
  const fastUrlQueries = [null, null, null, null];
  let fastUrlNext = 0;

  // Scratch slots for URL.parse internal construction without adding extra
  // default parameters to the URL constructor.
  let pendingHref = "";
  let pendingPacked = -1;
  let pendingPath = null;
  let pendingQuery = null;

  function urlState(self) {
    if (self !== null && (typeof self === "object" || typeof self === "function")) {
      const st = self[urlSlot];
      if (st !== undefined && st.owner === self) return st;
    }
    const err = new p.TypeError('Value of "this" must be of type URL');
    err.code = "ERR_INVALID_THIS";
    throw err;
  }

  function parseSlow(input, base) {
    input = usv(input);
    return base === undefined ? op_url_record(0, input, "") : op_url_record(1, input, usv(base));
  }

  function updateUrlQuery(url, query) {
    const st = url[urlSlot];
    const rec = op_url_record(9, st.href, query);
    st.href = rec.href;
    st.packed = rec;
    st.path = null;
    st.query = null;
  }

  function setComponent(self, mode, value) {
    const st = urlState(self);
    value = usv(value);
    const record = op_url_record(mode, st.href, value);
    if (record !== null) {
      st.href = record.href;
      st.packed = record;
      st.path = null;
      st.query = null;
      if (mode === 9 && st.params !== null) {
        params.resetSearchParams(st.params, slice(record.search, 1), false, false);
      }
    }
  }

  class URL {
    constructor(input, base = undefined) {
      if (arguments.length < 1) {
        idl.requiredArguments(arguments.length, 1, "Failed to construct 'URL'");
      }
      if (input === initPacked) {
        this[urlSlot] = new UrlState(this, pendingHref, pendingPacked, pendingPath, pendingQuery);
        return;
      }
      if (input === initRecord) {
        this[urlSlot] = new UrlState(this, base.href, base, null, null);
        return;
      }
      if (base === undefined && typeof input === "string") {
        for (let i = 0; i < 4; i++) {
          if (fastUrlKeys[i] === input) {
            this[urlSlot] = new UrlState(
              this,
              input,
              fastUrlPacked[i],
              fastUrlPaths[i],
              fastUrlQueries[i],
            );
            return;
          }
        }
        const fast = parseUrlFast(input);
        if (fast >= 0) {
          const p3 = (fast >>> 12) & 1023;
          const p4 = (fast >>> 22) & 1023;
          if (input.length <= 256 && p4 === input.length) {
            const path = slice(input, (fast >>> 2) & 1023, p3);
            const query = p4 > p3 ? slice(input, p3 + 1, p4) : "";
            fastUrlKeys[fastUrlNext] = input;
            fastUrlPacked[fastUrlNext] = fast;
            fastUrlPaths[fastUrlNext] = path;
            fastUrlQueries[fastUrlNext] = query;
            fastUrlNext = (fastUrlNext + 1) & 3;
            this[urlSlot] = new UrlState(this, input, fast, path, query);
          } else {
            this[urlSlot] = new UrlState(this, input, fast, null, null);
          }
          return;
        }
      }
      const str = usv(input);
      const record = base === undefined ? op_url_record(0, str, "") : op_url_record(1, str, usv(base));
      if (record === null) throw new p.TypeError("Invalid URL: '" + str + "'");
      this[urlSlot] = new UrlState(this, record.href, record, null, null);
    }
    static parse(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URL.parse");
      if (base === undefined && typeof input === "string") {
        for (let i = 0; i < 4; i++) {
          if (fastUrlKeys[i] === input) {
            pendingHref = input;
            pendingPacked = fastUrlPacked[i];
            pendingPath = fastUrlPaths[i];
            pendingQuery = fastUrlQueries[i];
            return new URL(initPacked);
          }
        }
        const fast = parseUrlFast(input);
        if (fast >= 0) {
          pendingHref = input;
          pendingPacked = fast;
          pendingPath = null;
          pendingQuery = null;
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
      return urlState(this).href;
    }
    set href(value) {
      const st = urlState(this);
      value = usv(value);
      const fast = parseUrlFast(value);
      if (fast >= 0) {
        st.href = value;
        st.packed = fast;
        st.path = null;
        st.query = null;
        if (st.params !== null) {
          const p3 = (fast >>> 12) & 1023;
          const p4 = (fast >>> 22) & 1023;
          params.resetSearchParams(
            st.params,
            p4 > p3 ? slice(value, p3 + 1, p4) : "",
            (fast & 1) === 1,
            true,
          );
        }
        return;
      }
      const record = op_url_record(0, value, "");
      if (record === null) throw new p.TypeError("Invalid URL: '" + value + "'");
      st.href = record.href;
      st.packed = record;
      st.path = null;
      st.query = null;
      if (st.params !== null) {
        params.resetSearchParams(st.params, slice(record.search, 1), false, false);
      }
    }
    get origin() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number" ? slice(st.href, 0, (k >>> 2) & 1023) : k.origin;
    }
    get hash() {
      const st = urlState(this);
      const k = st.packed;
      if (typeof k === "number") {
        const p4 = (k >>> 22) & 1023;
        return p4 < st.href.length ? slice(st.href, p4) : "";
      }
      return k.hash;
    }
    set hash(value) {
      setComponent(this, 2, value);
    }
    get host() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number"
        ? slice(st.href, 7 + ((k >>> 1) & 1), (k >>> 2) & 1023)
        : k.host;
    }
    set host(value) {
      setComponent(this, 3, value);
    }
    get hostname() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number"
        ? slice(st.href, 7 + ((k >>> 1) & 1), floor(k / 4294967296))
        : k.hostname;
    }
    set hostname(value) {
      setComponent(this, 4, value);
    }
    get password() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number" ? "" : k.password;
    }
    set password(value) {
      setComponent(this, 5, value);
    }
    get pathname() {
      const st = urlState(this);
      const path = st.path;
      if (path !== null) return path;
      const k = st.packed;
      if (typeof k === "number") {
        const p = slice(st.href, (k >>> 2) & 1023, (k >>> 12) & 1023);
        st.path = p;
        return p;
      }
      return k.pathname;
    }
    set pathname(value) {
      setComponent(this, 6, value);
    }
    get port() {
      const st = urlState(this);
      const k = st.packed;
      if (typeof k === "number") {
        const p1 = floor(k / 4294967296);
        const p2 = (k >>> 2) & 1023;
        return p2 > p1 ? slice(st.href, p1 + 1, p2) : "";
      }
      return k.port;
    }
    set port(value) {
      setComponent(this, 7, value);
    }
    get protocol() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number" ? ((k >>> 1) & 1 ? "https:" : "http:") : k.protocol;
    }
    set protocol(value) {
      setComponent(this, 8, value);
    }
    get search() {
      const st = urlState(this);
      const k = st.packed;
      if (typeof k === "number") {
        const p3 = (k >>> 12) & 1023;
        const p4 = (k >>> 22) & 1023;
        return p4 > p3 ? slice(st.href, p3, p4) : "";
      }
      return k.search;
    }
    set search(value) {
      setComponent(this, 9, value);
    }
    get username() {
      const st = urlState(this);
      const k = st.packed;
      return typeof k === "number" ? "" : k.username;
    }
    set username(value) {
      setComponent(this, 10, value);
    }
    get searchParams() {
      const st = urlState(this);
      let sp = st.params;
      if (sp === null) {
        const k = st.packed;
        if (typeof k === "number") {
          let q = st.query;
          if (q === null) {
            const p3 = (k >>> 12) & 1023;
            const p4 = (k >>> 22) & 1023;
            q = p4 > p3 ? slice(st.href, p3 + 1, p4) : "";
          }
          sp = params.bindSearchParams(q, this, updateUrlQuery, (k & 1) === 1, true);
        } else {
          sp = params.bindSearchParams(slice(k.search, 1), this, updateUrlQuery, false, false);
        }
        st.params = sp;
      }
      return sp;
    }
    toString() {
      return urlState(this).href;
    }
    toJSON() {
      return urlState(this).href;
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
