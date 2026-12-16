import { renderToString } from "@solidjs/web";
import { createStorefront, storefrontSessionFromRequest } from "../../../examples/vite-react-router/app/storefront";

function ProductPage({ snapshot, count, elapsed }) {
  const product = snapshot.product;
  return (
    <html lang="en">
      <head><title>{product.name} · Edge Goods</title></head>
      <body>
        <main data-stm-count={count}>
          <h1>{product.name}</h1>
          <img src={product.imageUrl} alt={product.name} />
          <p>{product.description}</p>
          <p>{product.price} · {product.stock} in stock</p>
          <ul>{product.specs.map(spec => <li>{spec}</li>)}</ul>
          <p>Cart · {snapshot.cart.itemCount} items</p>
          <nav>{snapshot.relatedProducts.map(item =>
            <a href={"/projects/" + item.slug}>{item.name}</a>
          )}</nav>
          <footer>Timer tick {elapsed} ms</footer>
        </main>
      </body>
    </html>
  );
}

export default {
  async fetch(request, env) {
    const session = storefrontSessionFromRequest(request);
    const store = createStorefront(env, session.id, "solid");
    const slug = new URL(request.url).pathname.split("/").pop();
    const snapshot = await store.loadProduct(slug);
    if (!snapshot) return new Response("Product not found", { status: 404 });

    const memory = env.EXAMPLE_MEMORY;
    const count = await memory.get(memory.idFromName("solid")).atomic(tx => {
      const next = (tx.get("requests") ?? 0) + 1;
      tx.put("requests", next);
      return next;
    });
    const start = Date.now();
    await new Promise(resolve => setTimeout(resolve, 1));
    const elapsed = Date.now() - start;
    const html = renderToString(() =>
      <ProductPage snapshot={snapshot} count={count} elapsed={elapsed} />
    );
    const headers = new Headers({ "content-type": "text/html", "x-memory-count": String(count) });
    if (session.setCookie) headers.set("set-cookie", session.setCookie);
    return new Response("<!DOCTYPE html>" + html, { headers });
  },
};
