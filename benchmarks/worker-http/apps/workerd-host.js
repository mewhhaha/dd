// Runs many tenants on workerd the way a host would: each tenant is a
// dynamically loaded worker with its own SQLite-backed storage, and only LIVE
// tenants stay loaded. The least recently used one is stopped for a new one.
import { DurableObject } from "cloudflare:workers";
import shop from "shop.txt";
import social from "social.txt";
import shim from "shim.txt";

const live = new Map();
const busy = new Map();
let starts = 0;

export class Tenant extends DurableObject {
  async run(name, start, request) {
    const facet = this.ctx.facets.get("app", async () => {
      const source = (name.startsWith("shop") ? shop : social).replace("NAME", name);
      // load() keeps no copy after the facet stops, unlike get().
      const worker = this.env.LOADER.load({
        compatibilityDate: "2026-01-01", mainModule: "shim.js", modules: { "shim.js": shim, "worker.js": source },
      });
      return { class: worker.getDurableObjectClass("App") };
    });
    return facet.fetch(request);
  }
  stop() { this.ctx.facets.abort("app", new Error("stopped")); }
}

export default {
  async fetch(request, env, ctx) {
    const name = request.headers.get("host").split(".")[0];
    if (name === "starts") return new Response(String(starts));
    let start = live.get(name);
    if (start === undefined) {
      start = ++starts;
      // A stopped worker is freed when this small heap is collected, which
      // V8 has no reason to do by itself. Without it workerd runs out of
      // memory. An unused buffer makes V8 collect. Its pages are never touched.
      if (starts % 16 === 0) new ArrayBuffer(96 << 20);
    }
    else live.delete(name);
    live.set(name, start);
    busy.set(name, (busy.get(name) ?? 0) + 1);
    if (live.size > Number(env.LIVE)) {
      // Never stop a tenant that is still answering.
      for (const oldest of live.keys()) {
        if (busy.get(oldest)) continue;
        live.delete(oldest);
        ctx.waitUntil(env.TENANTS.getByName(oldest).stop());
        break;
      }
    }
    try {
      return await env.TENANTS.getByName(name).run(name, start, request);
    } finally {
      busy.set(name, busy.get(name) - 1);
    }
  },
};
