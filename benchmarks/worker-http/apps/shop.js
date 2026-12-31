// A small storefront: 120 products, search, carts and orders. The name is
// replaced for each tenant, so every shop is a different program.
const SHOP = "NAME";
const COUNT = 120;
const KINDS = ["Print", "Mug", "Notebook", "Poster", "Tote", "Pin"];
const PLACES = ["Fjord", "Harbor", "Meadow", "Glacier", "Forest", "Valley", "Canyon", "Lagoon"];

const money = cents => "$" + (cents / 100).toFixed(2);
const escape = text => String(text).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);

function product(id) {
  const kind = KINDS[id % KINDS.length], place = PLACES[(id * 5) % PLACES.length];
  return { id, name: `${place} ${kind} No. ${id}`, kind, price: 900 + (id * 377) % 5200, stock: 1000000,
    tags: [kind.toLowerCase(), place.toLowerCase(), id % 2 ? "new" : "classic"],
    text: `A ${kind.toLowerCase()} from the ${place.toLowerCase()} series, "signed" & numbered.` };
}

function page(title, body, status = 200) {
  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><title>${escape(title)} | ${SHOP}</title></head>`
    + `<body><header><a href="/">${SHOP}</a><form action="/search"><input name="q"></form></header><main>${body}</main></body></html>`;
  return new Response(html, { status, headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" } });
}

const card = p => `<li><a href="/product/${p.id}"><h2>${escape(p.name)}</h2><p>${money(p.price)}</p>`
  + p.tags.map(tag => `<span class="tag">${escape(tag)}</span>`).join("") + "</a></li>";

function session(request) {
  const match = /(?:^|;\s*)sid=([\w-]+)/.exec(request.headers.get("cookie") ?? "");
  return match ? match[1] : "guest";
}

function totals(lines) {
  const subtotal = lines.reduce((sum, line) => sum + line.price * line.quantity, 0);
  const shipping = subtotal > 5000 || !subtotal ? 0 : 499;
  return { items: lines.reduce((sum, line) => sum + line.quantity, 0), subtotal, shipping, total: subtotal + shipping };
}

async function seed(env) {
  const all = Array.from({ length: COUNT }, (_, id) => product(id));
  await env.KV.put("catalog", JSON.stringify(all.map(({ id, name, kind, price, tags }) => ({ id, name, kind, price, tags }))));
  for (const item of all) await env.KV.put("product:" + item.id, JSON.stringify(item));
  return new Response("ok");
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, route, id] = url.pathname.split("/");
    const cart = env.MEMORY.get(env.MEMORY.idFromName("cart:" + session(request)));

    if (request.method === "POST") {
      if (route === "seed") return seed(env);
      if (route === "cart") {
        const { product: wanted, quantity } = await request.json();
        const saved = await env.KV.get("product:" + wanted);
        if (!saved || !(quantity > 0)) return Response.json({ error: "unknown product" }, { status: 422 });
        const { name, price } = JSON.parse(saved);
        const lines = await cart.atomic(tx => {
          const lines = tx.get("lines") ?? [];
          const line = lines.find(line => line.id === wanted);
          if (line) line.quantity += quantity;
          else lines.push({ id: wanted, name, price, quantity });
          if (lines.length > 12) lines.shift();
          tx.put("lines", lines);
          return lines;
        });
        return Response.json({ lines, ...totals(lines) }, { status: 201 });
      }
      if (route === "checkout") {
        const lines = await cart.atomic(tx => {
          const lines = tx.get("lines") ?? [];
          tx.put("lines", []);
          return lines;
        });
        if (!lines.length) return Response.json({ order: null, reason: "empty cart" });
        const order = await env.MEMORY.get(env.MEMORY.idFromName("orders")).atomic(tx => {
          const next = (tx.get("count") ?? 0) + 1;
          tx.put("count", next);
          tx.put("sold", (tx.get("sold") ?? 0) + totals(lines).items);
          return next;
        });
        const receipt = { order, placed: new Date().toISOString(), lines, ...totals(lines) };
        await env.KV.put("order:" + order, JSON.stringify(receipt));
        return Response.json(receipt, { status: 201 });
      }
    }

    if (route === "") {
      const catalog = JSON.parse(await env.KV.get("catalog"));
      const shown = catalog.filter(p => p.tags.includes("new")).slice(0, 24);
      return page("New arrivals", `<h1>New arrivals</h1><ul>${shown.map(card).join("")}</ul>`);
    }
    if (route === "product") {
      const [saved, catalog] = await Promise.all([env.KV.get("product:" + id), env.KV.get("catalog")]);
      if (!saved) return page("Not found", "<h1>Not found</h1>", 404);
      const p = JSON.parse(saved);
      const similar = JSON.parse(catalog).filter(other => other.kind === p.kind && other.id !== p.id).slice(0, 4);
      return page(p.name, `<h1>${escape(p.name)}</h1><p>${escape(p.text)}</p><strong>${money(p.price)}</strong>`
        + `<h2>Similar</h2><ul>${similar.map(card).join("")}</ul>`);
    }
    if (route === "search") {
      const words = (url.searchParams.get("q") ?? "").toLowerCase().split(/\s+/).filter(Boolean);
      const found = JSON.parse(await env.KV.get("catalog"))
        .map(p => ({ ...p, score: words.filter(word => p.name.toLowerCase().includes(word)).length }))
        .filter(p => p.score > 0)
        .sort((a, b) => b.score - a.score || a.price - b.price);
      return Response.json({ query: words, count: found.length, results: found.slice(0, 20) });
    }
    if (route === "cart") {
      const lines = await cart.read(tx => tx.get("lines")) ?? [];
      const sum = totals(lines);
      const rows = lines.map(line => `<tr><td>${escape(line.name)}</td><td>${line.quantity}</td><td>${money(line.price * line.quantity)}</td></tr>`);
      return page("Cart", `<h1>Cart</h1><table>${rows.join("")}</table><p>${sum.items} items, ${money(sum.total)}</p>`);
    }
    if (route === "stats") {
      const [count, sold] = await env.MEMORY.get(env.MEMORY.idFromName("orders")).read(tx => [tx.get("count") ?? 0, tx.get("sold") ?? 0]);
      return Response.json({ shop: SHOP, count, sold });
    }
    return page("Not found", "<h1>Not found</h1>", 404);
  },
};
