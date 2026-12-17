export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path.startsWith("/peer/")) {
      const room = env.M.get(path.slice(6));
      return Response.json(await room.read(tx => tx.get("hot")));
    }
    if (path === "/hot") {
      const result = await env.M.get("box").atomic(tx => {
        const next = (tx.get("hot") || 0) + 1;
        tx.put("hot", next);
        return next;
      });
      return Response.json(result);
    }
    if (path === "/allowed") {
      await env.M.get("box").atomic(tx => tx.emit("allowed", 1));
      return new Response("ok");
    }
    if (path === "/command" || path === "/increment" || path === "/effects") {
      const result = await env.M.get("box").atomic(tx => {
        const n = (tx.get("count") || 0) + 1;
        tx.put("count", n);
        tx.put("other", n + 10);
        if (path === "/command") {
          // Force a table split, an index split and an overflow chain in the same commit.
          for (let i = 0; i < 30; i++) tx.put("k".repeat(140) + i, i);
          tx.put("huge", "a".repeat(5000));
        }
        if (path === "/effects") {
          tx.put("huge", "b".repeat(5000));
          tx.emit("changed", n);
          tx.emit("reject", n);
        }
        return n;
      }, path === "/command" ? { idempotencyKey: "once" } :
         path === "/effects" ? { idempotencyKey: "retry" } : {});
      return new Response(String(result));
    }
    if (path === "/fail") throw new Error("retire this instance");
    if (path === "/point") {
      return Response.json(await env.M.get("box").read(tx => tx.get("count")));
    }
    if (path === "/follow") {
      const box = env.M.get("box");
      const list = await box.read(tx => [tx.get("count"), tx.list({ prefix: "k" }).length]);
      try {
        await box.read(tx => { tx.get("count"); throw new Error("cancel"); });
      } catch (e) { if (e.message !== "cancel") throw e; }
      return Response.json(list);
    }
    if (path === "/large") {
      const value = await env.M.get("box").read(tx => tx.get("huge"));
      return new Response(String(value));
    }
    if (path === "/pair") {
      return Response.json(await env.M.get("box").read(tx => [tx.get("count"), tx.get("other")]));
    }
    if (path === "/seed-alt") await env.KV.put("56", "");
    if (path === "/alt" || path === "/seed-alt") return new Response(String(await env.KV.get("56")));
    if (path === "/put") await env.KV.put("key", "data");
    if (path === "/delete") await env.KV.delete("key");
    return new Response(String(await env.KV.get("key")));
  }
};
