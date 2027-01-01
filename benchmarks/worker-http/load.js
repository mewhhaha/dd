// One route per storage operation, for load.py. Values are about 1 KB.
const name = id => "k:" + String(Math.floor(id / 100)).padStart(3, "0") + ":" + String(id).padStart(5, "0");
const value = (id, turn) => name(id) + "|" + turn + "|" + "abcdefghijklmnopqrstuvwxyz012345".repeat(32);

export default {
  async fetch(request, env) {
    const [, store, operation, text] = new URL(request.url).pathname.split("/");
    const id = Number(text);
    if (store === "plain") return new Response("hello");
    if (store === "kv") {
      if (operation === "get") return new Response(await env.KV.get(name(id)));
      if (operation === "put") {
        await env.KV.put(name(id), await request.text());
        return new Response("stored");
      }
      if (operation === "list") {
        const rows = await env.KV.list({ prefix: name(id * 100).slice(0, 6), limit: 100 });
        return Response.json({ count: rows.length, first: rows[0].value.slice(0, 11) });
      }
      if (operation === "seed") {
        await Promise.all(Array.from({ length: 100 }, (_, i) => env.KV.put(name(id + i), value(id + i, 0))));
        return new Response("ok");
      }
    }
    if (store === "memory") {
      const object = env.MEMORY.get(env.MEMORY.idFromName("object-" + id));
      if (operation === "get") return new Response(await object.read(tx => tx.get("text")));
      if (operation === "count") return new Response(String(await object.read(tx => tx.get("count") ?? 0)));
      if (operation === "add") {
        return new Response(String(await object.atomic(tx => {
          const count = (tx.get("count") ?? 0) + 1;
          tx.put("count", count);
          return count;
        })));
      }
      if (operation === "ten") {
        return new Response(String(await object.atomic(tx => {
          let sum = 0;
          for (let i = 0; i < 10; i++) {
            const item = tx.get("item" + i) ?? { name: "item " + i, stock: 0 };
            item.stock++;
            sum += item.stock;
            tx.put("item" + i, item);
          }
          return sum;
        })));
      }
      if (operation === "seed") {
        await object.atomic(tx => { tx.put("text", value(id, 0)); tx.put("count", 0); });
        return new Response("ok");
      }
    }
    if (store === "cache") {
      const key = "https://cache.example/" + id;
      if (operation === "get") {
        const hit = await caches.default.match(key);
        return hit ?? new Response("miss", { status: 404 });
      }
      await caches.default.put(key, new Response(value(id, 1), { headers: { "cache-control": "max-age=3600" } }));
      return new Response("ok");
    }
    return new Response("not found", { status: 404 });
  },
};
