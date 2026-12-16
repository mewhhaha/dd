// Adapt only the storage operations used by the single-tenant benchmark.
// The unchanged worker runs inside the tenant's SQLite-backed Durable Object
// so Memory callbacks can read and write synchronously in one transaction.
import { DurableObject } from "cloudflare:workers";
import worker from "./worker.js";

export class Storefront extends DurableObject {
  render(request) {
    const storage = this.ctx.storage;
    const kv = {
      async get(key) { return storage.kv.get("kv:" + key) ?? null; },
      async put(key, value) { storage.kv.put("kv:" + key, value); },
    };
    const memory = {
      idFromName: name => name,
      get(name) {
        const prefix = JSON.stringify(name) + ":";
        const tx = {
          get: key => storage.kv.get(prefix + key),
          put: (key, value) => storage.kv.put(prefix + key, value),
        };
        return {
          async atomic(fn) { return storage.transactionSync(() => fn(tx)); },
          async read(fn) { return fn(tx); },
        };
      },
    };
    return worker.fetch(request, { STORE: kv, STORE_DB: kv, EXAMPLE_MEMORY: memory });
  }
}

export default {
  fetch(request, env) {
    return env.SITES.getByName(new URL(request.url).hostname).render(request);
  },
};
