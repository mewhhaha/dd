let count = 0;

export default {
  async fetch(req) {
    const path = new URL(req.url).pathname;
    // A worker can suspend for a binding before returning a cacheable response.
    if (path === "/") await caches.default.match("https://example.com/absent");
    const headers = {
      "Content-Type": "text/plain",
      "Cache-Control": "public, max-age=60",
      "Vary": "Accept-Language"
    };
    if (path === "/private") headers["Cache-Control"] = "private, max-age=60";
    if (path === "/zero") headers["Cache-Control"] = "max-age=60, s-maxage=0";
    if (path === "/cookie") headers["Set-Cookie"] = "theme=day";
    const body = path === "/large" ? "response text ".repeat(2048) : String(++count);
    return new Response(body, {headers});
  }
};
