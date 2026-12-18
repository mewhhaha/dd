(function (G) {
  "use strict";
  // --- URLSearchParams & URL ---
  function encodeFormComponent(s) {
    return encodeURIComponent(String(s)).replace(/%20/g, "+");
  }
  function decodeFormComponent(s) {
    try { return decodeURIComponent(String(s).replace(/\+/g, " ")); }
    catch { return String(s).replace(/\+/g, " "); }
  }

  // Scriptw iterates arrays directly and has no Array.prototype.values.
  function iterator(items) {
    return typeof items.values === "function" ? items.values() : items;
  }

  class URLSearchParams {
    constructor(init = "") {
      this._list = [];
      this._onChange = null;
      if (init instanceof URLSearchParams) {
        for (const [k, v] of init._list) this._list.push([k, v]);
      } else if (Array.isArray(init)) {
        for (const pair of init) {
          if (!Array.isArray(pair) || pair.length !== 2) throw new TypeError("URLSearchParams tuple must have 2 elements");
          this._list.push([String(pair[0]), String(pair[1])]);
        }
      } else if (init && typeof init === "object") {
        for (const k of Object.keys(init)) this._list.push([String(k), String(init[k])]);
      } else if (typeof init === "string" && init.length > 0) {
        const raw = init.startsWith("?") ? init.slice(1) : init;
        for (const part of raw.split("&")) {
          if (!part) continue;
          const eq = part.indexOf("=");
          if (eq < 0) this._list.push([decodeFormComponent(part), ""]);
          else this._list.push([decodeFormComponent(part.slice(0, eq)), decodeFormComponent(part.slice(eq + 1))]);
        }
      }
    }
    _notify() { if (this._onChange) this._onChange(); }
    get size() { return this._list.length; }
    append(name, value) { this._list.push([String(name), String(value)]); this._notify(); }
    delete(name, value) {
      const k = String(name);
      const hasVal = arguments.length > 1 && value !== undefined;
      const v = hasVal ? String(value) : "";
      this._list = this._list.filter(([ek, ev]) => ek !== k || (hasVal && ev !== v));
      this._notify();
    }
    get(name) {
      const k = String(name);
      for (const [ek, ev] of this._list) if (ek === k) return ev;
      return null;
    }
    getAll(name) {
      const k = String(name);
      const out = [];
      for (const [ek, ev] of this._list) if (ek === k) out.push(ev);
      return out;
    }
    has(name, value) {
      const k = String(name);
      const hasVal = arguments.length > 1 && value !== undefined;
      const v = hasVal ? String(value) : "";
      return this._list.some(([ek, ev]) => ek === k && (!hasVal || ev === v));
    }
    set(name, value) {
      const k = String(name), v = String(value);
      let found = false;
      const next = [];
      for (const pair of this._list) {
        if (pair[0] === k) {
          if (!found) { next.push([k, v]); found = true; }
        } else next.push(pair);
      }
      if (!found) next.push([k, v]);
      this._list = next;
      this._notify();
    }
    sort() {
      this._list.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      this._notify();
    }
    toString() {
      return this._list.map(([k, v]) => encodeFormComponent(k) + "=" + encodeFormComponent(v)).join("&");
    }
    forEach(cb, thisArg) { for (const [k, v] of this._list) cb.call(thisArg, v, k, this); }
    entries() { return iterator(this._list.map((p) => [p[0], p[1]])); }
    keys() { return iterator(this._list.map((p) => p[0])); }
    values() { return iterator(this._list.map((p) => p[1])); }
    [Symbol.iterator]() { return this.entries(); }
  }

  // URL component sets differ from form encoding. Leave existing percent
  // escapes and allowed delimiters intact, including slashes in paths.
  const QUERY = " \"#<>";
  const PATH = QUERY + "?^\x60{}";
  const USERINFO = PATH + "/:;=@[\\]|";
  const FRAGMENT = " \"<>\x60";
  const HEX = "0123456789ABCDEF";

  function encodeComponent(value, set) {
    let out = "", start = 0;
    for (let i = 0; i < value.length; i++) {
      const code = value.charCodeAt(i);
      if (code > 32 && code < 127 && !set.includes(value[i])) continue;
      out += value.slice(start, i);
      if (code < 128) {
        out += "%" + HEX[code >> 4] + HEX[code & 15];
      } else {
        // Keep UTF-8 bytes (Scriptw) and UTF-16 pairs (JS) together.
        let end = i + 1;
        while (end < value.length && value.charCodeAt(end) >= 128) end++;
        const run = value.slice(i, end);
        out += encodeURIComponent(typeof run.toWellFormed === "function" ? run.toWellFormed() : run);
        i = end - 1;
      }
      start = i + 1;
    }
    return start ? out + value.slice(start) : value;
  }

  function stripTabsAndNewlines(value) {
    return value.replace(/[\t\n\r]/g, "");
  }

  function isSpecial(protocol) {
    return protocol === "https:" || protocol === "http:" || protocol === "ws:" ||
      protocol === "wss:" || protocol === "ftp:" || protocol === "file:";
  }

  function encodePath(path, protocol) {
    if (isSpecial(protocol) && path.includes("\\")) path = path.split("\\").join("/");
    return encodeComponent(path, PATH);
  }

  function encodeQuery(search, protocol) {
    return encodeComponent(search, isSpecial(protocol) ? QUERY + "'" : QUERY);
  }

  function normalizeDotSegments(path) {
    const trailing = path.endsWith("/") || path.endsWith("/.") || path.endsWith("/..");
    const parts = path.split("/");
    const out = [];
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i];
      if (p === "." || (p === "" && i === 0)) continue;
      if (p === "..") { if (out.length > 0) out.pop(); }
      else out.push(p);
    }
    let res = "/" + out.join("/");
    if (trailing && !res.endsWith("/")) res += "/";
    return res;
  }

  function defaultPortFor(proto) {
    if (proto === "http:" || proto === "ws:") return "80";
    if (proto === "https:" || proto === "wss:") return "443";
    return "";
  }

  function schemeEnd(input) {
    const end = input.indexOf(":");
    if (end < 1) return -1;
    for (let i = 0; i < end; i++) {
      const c = input.charCodeAt(i);
      if ((c >= 65 && c <= 90) || (c >= 97 && c <= 122)) continue;
      if (i > 0 && ((c >= 48 && c <= 57) || c === 43 || c === 45 || c === 46)) continue;
      return -1;
    }
    return end;
  }

  class URL {
    constructor(input, base) {
      let s = stripTabsAndNewlines(String(input).trim());
      let b = base !== undefined ? (base instanceof URL ? base : new URL(base)) : null;
      if (schemeEnd(s) < 0) {
        if (!b) throw new TypeError("Invalid URL: " + s);
        if (s === "") {
          s = b.href.split("#")[0];
        } else if (s.startsWith("//")) {
          s = b.protocol + s;
        } else if (s.startsWith("/")) {
          s = b.origin + s;
        } else if (s.startsWith("?")) {
          s = b.origin + b.pathname + s;
        } else if (s.startsWith("#")) {
          s = b.origin + b.pathname + b.search + s;
        } else {
          const dir = b.pathname.slice(0, b.pathname.lastIndexOf("/") + 1);
          s = b.origin + dir + s;
        }
      }
      const end = schemeEnd(s);
      if (end < 0) throw new TypeError("Invalid URL: " + input);
      this._protocol = s.slice(0, end + 1).toLowerCase();
      let rest = s.slice(end + 1);
      const hasAuthority = rest.startsWith("//");
      if (hasAuthority) rest = rest.slice(2);
      let hash = "";
      const hashIdx = rest.indexOf("#");
      if (hashIdx >= 0) { hash = rest.slice(hashIdx); rest = rest.slice(0, hashIdx); }
      let search = "";
      const qIdx = rest.indexOf("?");
      if (qIdx >= 0) { search = rest.slice(qIdx); rest = rest.slice(0, qIdx); }

      this._username = "";
      this._password = "";
      this._hostname = "";
      this._port = "";
      this._pathname = "/";

      if (hasAuthority) {
        const slashIdx = rest.indexOf("/");
        let auth = slashIdx >= 0 ? rest.slice(0, slashIdx) : rest;
        let pathPart = slashIdx >= 0 ? rest.slice(slashIdx) : "/";
        const atIdx = auth.lastIndexOf("@");
        if (atIdx >= 0) {
          const userInfo = auth.slice(0, atIdx);
          auth = auth.slice(atIdx + 1);
          const col = userInfo.indexOf(":");
          if (col >= 0) { this.username = userInfo.slice(0, col); this.password = userInfo.slice(col + 1); }
          else this.username = userInfo;
        }
        if (auth.startsWith("[")) {
          const endB = auth.indexOf("]");
          if (endB < 0) throw new TypeError("Invalid IPv6 host in URL");
          this._hostname = auth.slice(0, endB + 1).toLowerCase();
          if (auth[endB + 1] === ":") this._port = auth.slice(endB + 2);
        } else {
          const col = auth.lastIndexOf(":");
          if (col >= 0) {
            this._hostname = auth.slice(0, col).toLowerCase();
            this._port = auth.slice(col + 1);
          } else {
            this._hostname = auth.toLowerCase();
          }
        }
        if (this._port === defaultPortFor(this._protocol)) this._port = "";
        this._pathname = encodePath(pathPart, this._protocol);
        // Preserve leading double slashes if explicitly provided (as dev transport tests expect),
        // only resolve dot segments when `.` or `..` is present.
        if (this._pathname.includes("/.") || this._pathname.endsWith("/.")) {
          this._pathname = normalizeDotSegments(this._pathname);
        }
      } else {
        this._pathname = rest.startsWith("/") ? encodePath(rest, this._protocol) : rest;
      }
      this._hash = encodeComponent(hash, FRAGMENT);
      this._search = encodeQuery(search, this._protocol);
      this._params = new URLSearchParams(this._search);
      this._params._onChange = () => {
        const q = this._params.toString();
        this._search = q ? "?" + q : "";
      };
    }
    get protocol() { return this._protocol; }
    set protocol(v) { this._protocol = String(v).replace(/:$/, "").toLowerCase() + ":"; }
    get username() { return this._username; }
    set username(v) { this._username = encodeComponent(String(v), USERINFO); }
    get password() { return this._password; }
    set password(v) { this._password = encodeComponent(String(v), USERINFO); }
    get hostname() { return this._hostname; }
    set hostname(v) { this._hostname = String(v).toLowerCase(); }
    get port() { return this._port; }
    set port(v) { const p = String(v); this._port = p === defaultPortFor(this._protocol) ? "" : p; }
    get host() { return this._port ? this._hostname + ":" + this._port : this._hostname; }
    set host(v) {
      const s = String(v);
      const col = s.lastIndexOf(":");
      if (col >= 0 && !s.endsWith("]")) { this.hostname = s.slice(0, col); this.port = s.slice(col + 1); }
      else { this.hostname = s; this._port = ""; }
    }
    get origin() {
      if (this._protocol === "http:" || this._protocol === "https:" || this._protocol === "ws:" || this._protocol === "wss:") {
        return this._protocol + "//" + this.host;
      }
      return "null";
    }
    get pathname() { return this._pathname; }
    set pathname(v) {
      const s = encodePath(stripTabsAndNewlines(String(v)), this._protocol);
      this._pathname = s.startsWith("/") ? s : "/" + s;
    }
    get search() { return this._search; }
    set search(v) {
      const s = encodeQuery(stripTabsAndNewlines(String(v)), this._protocol);
      this._search = s ? (s.startsWith("?") ? s : "?" + s) : "";
      this._params._list = new URLSearchParams(this._search)._list;
    }
    get searchParams() { return this._params; }
    get hash() { return this._hash; }
    set hash(v) {
      const s = encodeComponent(stripTabsAndNewlines(String(v)), FRAGMENT);
      this._hash = s ? (s.startsWith("#") ? s : "#" + s) : "";
    }
    get href() {
      let auth = "";
      if (this._username || this._password) {
        auth = this._username + (this._password ? ":" + this._password : "") + "@";
      }
      const authority = this._hostname ? "//" + auth + this.host : "";
      return this._protocol + authority + this._pathname + this._search + this._hash;
    }
    set href(v) {
      const parsed = new URL(v);
      this._protocol = parsed._protocol;
      this._username = parsed._username;
      this._password = parsed._password;
      this._hostname = parsed._hostname;
      this._port = parsed._port;
      this._pathname = parsed._pathname;
      this._search = parsed._search;
      this._hash = parsed._hash;
      // searchParams stays live even for references obtained before this assignment.
      this._params._list = parsed._params._list;
    }
    toString() { return this.href; }
    toJSON() { return this.href; }
    static canParse(url, base) {
      try { new URL(url, base); return true; } catch { return false; }
    }
    static parse(url, base) {
      try { return new URL(url, base); } catch { return null; }
    }
  }
  G.URL = URL;
  G.URLSearchParams = URLSearchParams;
})(globalThis);
