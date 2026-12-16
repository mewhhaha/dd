// Choose a different key per connection to exercise independent shards.
export default {
  async fetch(request, env) {
    if (request.url.endsWith("/read")) return new Response(await env.STORE.get(request.headers.get("x-key")));
    const value = request.url.endsWith("/a") ? "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" : "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    await env.STORE.put(request.headers.get("x-key"), value);
    return new Response(value);
  },
};
