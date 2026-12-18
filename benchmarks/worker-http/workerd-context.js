// React Router RSC bundles the dd Vite shim for node:async_hooks.
import { AsyncLocalStorage } from "node:async_hooks";

const stores = new WeakMap();
globalThis.__dd_async_context = {
  runWithAsyncLocalStore(key, value, callback, ...args) {
    if (!stores.has(key)) stores.set(key, new AsyncLocalStorage());
    return stores.get(key).run(value, callback, ...args);
  },
  getAsyncLocalStore(key) { return stores.get(key)?.getStore(); },
};
