// dd's Memory is a Durable Object with its storage here. For KV, workerd has the
// binding but no store behind it, so KV runs in three ways: in the same object as
// the worker, in an object of its own, and through the binding with Miniflare's
// store. load.py runs them all and keeps the fastest.
import { DurableObject } from "cloudflare:workers";
import worker from "./load.js";

const list = (kv, options) => [...kv.list(options)].map(([key, value]) => ({ key, value }));

// The whole worker runs inside one object and uses its storage directly.
export class Site extends DurableObject {
  fetch(request) {
    const storage = this.ctx.storage;
    const KV = {
      async get(key) { return storage.kv.get(key) ?? null; },
      async put(key, value) { storage.kv.put(key, value); },
      async list(options) { return list(storage.kv, options); },
    };
    const MEMORY = {
      idFromName: name => name,
      get(name) {
        const tx = { get: key => storage.kv.get(name + ":" + key), put: (key, value) => storage.kv.put(name + ":" + key, value) };
        return { async atomic(fn) { return storage.transactionSync(() => fn(tx)); }, async read(fn) { return fn(tx); } };
      },
    };
    return worker.fetch(request, { KV, MEMORY });
  }
}

// The worker stays outside. KV is one object, and every Memory object is one
// of its own, which is how a worker for Cloudflare would be written.
export class Store extends DurableObject {
  get(key) { return this.ctx.storage.kv.get(key) ?? null; }
  put(key, value) { this.ctx.storage.kv.put(key, value); }
  list(options) { return list(this.ctx.storage.kv, options); }
  // Runs the operation of load.js next to its data.
  async run(path) {
    const kv = this.ctx.storage.kv;
    const object = { async atomic(fn) { return fn(kv); }, async read(fn) { return fn(kv); } };
    const MEMORY = { idFromName: name => name, get: () => object };
    return (await worker.fetch(new Request("http://site" + path), { MEMORY })).text();
  }
}

// KV lists return names only, so the values take a second call.
const binding = kv => ({
  get: key => kv.get(key),
  put: (key, value) => kv.put(key, value),
  async list(options) {
    const names = (await kv.list(options)).keys.map(key => key.name);
    const values = await kv.get(names);
    return names.map(key => ({ key, value: values.get(key) }));
  },
});

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path.startsWith("/plain")) return worker.fetch(request, {});
    if (env.ARRANGEMENT === "KV binding") return worker.fetch(request, { KV: binding(env.KV) });
    if (env.ARRANGEMENT === "one object") return env.SITE.getByName("site").fetch(request);
    if (path.startsWith("/memory/")) return new Response(await env.STORE.getByName("object-" + path.split("/")[3]).run(path));
    return worker.fetch(request, { KV: env.STORE.getByName("kv") });
  },
};
