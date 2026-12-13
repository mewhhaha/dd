// Buffered HTTP adapter for single-module Scriptw workers. The host scopes
// each storage operation to the deployed worker and its declared bindings.
(function (G, bridge) {
  class Headers {
    constructor(init) {
      this.pairs = [];
      if (init instanceof Headers) init = init.pairs;
      if (Array.isArray(init)) {
        for (const pair of init) this.append(pair[0], pair[1]);
      } else if (init) {
        for (const key of Object.keys(init)) this.append(key, init[key]);
      }
    }
    append(name, value) {
      name = String(name).toLowerCase();
      value = String(value);
      if (!name || name.includes(":") || name.includes("\n") || name.includes("\r") ||
          value.includes("\n") || value.includes("\r")) throw new TypeError("Invalid header");
      this.pairs.push([name, value]);
    }
    get(name) {
      name = String(name).toLowerCase();
      for (const pair of this.pairs) if (pair[0] === name) return pair[1];
      return null;
    }
    has(name) { return this.get(name) !== null; }
    delete(name) {
      name = String(name).toLowerCase();
      this.pairs = this.pairs.filter((p) => p[0] !== name);
    }
    set(name, value) {
      this.delete(name);
      this.append(name, value);
    }
  }

  class Request {
    constructor(url, init = {}) {
      this.url = String(url);
      this.method = init.method || "GET";
      this.headers = new Headers(init.headers);
      this.body = init.body || "";
    }
    async text() { return this.body; }
    async json() { return JSON.parse(this.body); }
  }

  class Response {
    constructor(body, init = {}) {
      this.status = init.status || 200;
      this.headers = new Headers(init.headers);
      this.ok = this.status >= 200 && this.status < 300;
      this.body = body == null ? "" : String(body);
      if (body != null && (!init.headers || !this.headers.has("content-type"))) {
        this.headers.pairs.push(["content-type", "text/plain;charset=UTF-8"]);
      }
    }
    static json(value, init = {}) {
      const headers = new Headers(init.headers);
      if (!headers.has("content-type")) headers.set("content-type", "application/json");
      return new Response(JSON.stringify(value), { status: init.status, headers });
    }
    async text() { return this.body; }
    async json() { return JSON.parse(this.body); }
  }

  function kv(binding) {
    return {
      async get(key) { return bridge(1, binding, String(key)); },
      async put(key, value) {
        if (!bridge(2, binding, String(key), String(value))) throw new Error("KV put failed");
      },
      async delete(key) {
        if (!bridge(3, binding, String(key))) throw new Error("KV delete failed");
      },
    };
  }

  G.Headers = Headers;
  G.Request = Request;
  G.Response = Response;
  // Binding names are fixed at deployment. The host checks every operation
  // against the calling worker independently of these JS objects.
  const env = {};
  for (const name of G.__dd_bindings) env[name] = kv(name);
  function finish(data, req, res) {
    if (!(res instanceof Response)) throw new TypeError("fetch must return a Response");
    const body = req.method === "HEAD" ? "" : res.body;
    const meta = { status: res.status, headers: res.headers.pairs };
    if (data.direct) {
      // JSON escapes newlines in header values. The rest is raw body text.
      G.__dd_last_result = JSON.stringify(meta) + "\n" + body;
    } else {
      meta.body_b64 = body ? bridge(0, body) : "";
      G.__dd_last_result = JSON.stringify(meta);
    }
  }
  async function settle(data, req, result, pending) {
    try {
      const res = await result;
      for (const task of pending) await task;
      finish(data, req, res);
    } catch (e) {
      G.__dd_last_error = String(e);
    }
  }
  G.__dd_fetch = function (raw) {
    try {
      const data = JSON.parse(raw);
      if (data.body_b64) data.body = bridge(4, data.body_b64);
      // Goose already normalized the HTTP header pairs. Service requests
      // still go through the public Headers constructor.
      const pairs = data.headers;
      if (data.direct) data.headers = undefined;
      const req = new Request(data.url, data);
      if (data.direct) req.headers.pairs = pairs;
      const pending = [];
      const ctx = { waitUntil(task) { pending.push(task); } };
      const result = G.__dd_handler.fetch(req, env, ctx);
      if (result instanceof Response && !pending.length) finish(data, req, result);
      else settle(data, req, result, pending);
    } catch (e) {
      G.__dd_last_error = String(e);
    }
  };
})(globalThis, globalThis.__dd_bridge);
