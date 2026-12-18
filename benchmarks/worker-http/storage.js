// "a" and "72" share shard 15 for store.STORE. "b" is on shard 10.
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/seed") {
      for (const key of ["a", "72", "b", "large"]) {
        await env.STORE.put(key, key === "large" ? "x".repeat(8192) : key.padEnd(32, "."));
      }
      await env.M.get("box").atomic(tx => tx.put("a", "a".padEnd(32, ".")));
      return new Response("ok");
    }
    if (path === "/plain") return new Response("a".padEnd(32, "."));
    if (path === "/memory") {
      return new Response(await env.M.get("box").read(tx => tx.get("a")));
    }
    return new Response(await env.STORE.get(path.slice(1)));
  },
};
