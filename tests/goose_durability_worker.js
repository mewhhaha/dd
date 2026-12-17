export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path === "/command" || path === "/increment") {
      const result = await env.M.get("box").atomic(tx => {
        const n = (tx.get("count") || 0) + 1;
        tx.put("count", n);
        tx.put("other", n + 10);
        return n;
      }, path === "/command" ? { idempotencyKey: "once" } : {});
      return new Response(String(result));
    }
    if (path === "/pair") {
      return Response.json(await env.M.get("box").read(tx => [tx.get("count"), tx.get("other")]));
    }
    if (path === "/put") await env.KV.put("key", "data");
    if (path === "/delete") await env.KV.delete("key");
    return new Response(String(await env.KV.get("key")));
  }
};
