// The client sends one request per independent entity on the same shard.
export default {
  async fetch(request, env) {
    const key = request.headers.get("x-key");
    const room = env.EXAMPLE_MEMORY.get(key);
    const value = request.method === "GET"
      ? await room.read(tx => tx.get("count"))
      : await room.atomic(tx => {
          const next = (tx.get("count") ?? 0) + 1;
          tx.put("count", next);
          return next;
        });
    return new Response(key + ":" + value);
  }
};
