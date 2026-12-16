// Access one counter beyond the initial page of a populated entity.
export default {
  async fetch(request, env) {
    const memory = env.EXAMPLE_MEMORY.get(env.EXAMPLE_MEMORY.idFromName("large"));
    const path = new URL(request.url).pathname;
    if (path.startsWith("/seed/")) {
      await memory.atomic(tx => {
        for (let i = 0; i < 8; i++) tx.put(path + "/" + i, "x".repeat(256));
        tx.put("z", 0);
      });
      return new Response("ok");
    }
    if (path === "/increment") {
      const result = await memory.atomic(tx => {
        const next = tx.get("z") + 1;
        tx.put("z", next);
        return next;
      });
      return new Response(String(result));
    }
    return new Response(String(await memory.read(tx => tx.get("z"))));
  }
};
