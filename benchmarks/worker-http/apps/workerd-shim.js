// The bindings a tenant uses, on the synchronous storage of its own object.
import { DurableObject } from "cloudflare:workers";
import worker from "./worker.js";

export class App extends DurableObject {
  fetch(request) {
    const storage = this.ctx.storage;
    const KV = {
      async get(key) { return storage.kv.get("kv:" + key) ?? null; },
      async put(key, value) { storage.kv.put("kv:" + key, value); },
    };
    const MEMORY = {
      idFromName: name => name,
      get(name) {
        const prefix = JSON.stringify(name) + ":";
        const tx = { get: key => storage.kv.get(prefix + key), put: (key, value) => storage.kv.put(prefix + key, value) };
        return { async atomic(fn) { return storage.transactionSync(() => fn(tx)); }, async read(fn) { return fn(tx); } };
      },
    };
    return worker.fetch(request, { KV, MEMORY });
  }
}
