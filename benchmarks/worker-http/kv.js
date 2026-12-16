// Alternate the stored value between rounds so stale replies fail the check.
export default {
  async fetch(request, env) {
    if (request.url.endsWith("/read")) return new Response(await env.STORE.get("key"));
    const value = request.url.endsWith("/a") ? "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" : "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    await env.STORE.put("key", value);
    return new Response(value);
  },
};
