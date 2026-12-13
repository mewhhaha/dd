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
      if (body != null && !this.headers.has("content-type")) {
        this.headers.set("content-type", "text/plain;charset=UTF-8");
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
  G.__dd_fetch = async function (raw) {
    try {
      const data = JSON.parse(raw);
      data.body = bridge(4, data.body_b64);
      const req = new Request(data.url, data);
      const env = {};
      for (const binding of data.config.bindings || []) env[binding.binding] = kv(binding.binding);
      const pending = [];
      const ctx = { waitUntil(task) { pending.push(task); } };
      const res = await G.__dd_handler.fetch(req, env, ctx);
      if (!(res instanceof Response)) throw new TypeError("fetch must return a Response");
      for (const task of pending) await task;
      G.__dd_last_result = JSON.stringify({
        status: res.status,
        headers: res.headers.pairs,
        body_b64: req.method === "HEAD" ? "" : bridge(0, res.body),
      });
    } catch (e) {
      G.__dd_last_error = String(e);
    }
  };
})(globalThis, globalThis.__dd_bridge);
