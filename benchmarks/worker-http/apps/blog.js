// A blog with Markdown posts: rendered articles, an index with tags, a feed
// for readers, comments, and an editor that saves new revisions.
const POSTS = 40, PER_PAGE = 10;
const TAGS = ["sailing", "paper", "coffee", "winter", "tools"];
const WORDS = "the morning light over quiet water makes every small boat look like a drawing that someone forgot to finish before the wind came up".split(" ");

const escape = text => text.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const slug = text => text.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

function inline(text) {
  return escape(text)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/!\[([^\]]*)\]\(([^)\s]+)\)/g, '<img src="$2" alt="$1" loading="lazy">')
    .replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, '<a href="$2">$1</a>')
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>")
    .replace(/\*([^*]+)\*/g, "<em>$1</em>");
}

function markdown(source) {
  const out = [], headings = [];
  const lines = source.split("\n");
  for (let i = 0; i < lines.length;) {
    const line = lines[i];
    const heading = /^(#{1,4}) (.+)$/.exec(line);
    if (heading) {
      const level = heading[1].length, id = slug(heading[2]);
      headings.push({ level, id, text: heading[2] });
      out.push(`<h${level} id="${id}">${inline(heading[2])}</h${level}>`);
      i++;
    } else if (line.startsWith("```")) {
      const code = [];
      while (++i < lines.length && !lines[i].startsWith("```")) code.push(lines[i]);
      i++;
      out.push(`<pre><code class="${escape(line.slice(3))}">${escape(code.join("\n"))}</code></pre>`);
    } else if (/^[-*] /.test(line) || /^\d+\. /.test(line)) {
      const list = /^\d/.test(line) ? "ol" : "ul", items = [];
      for (let item; i < lines.length && (item = /^(?:[-*]|\d+\.) (.+)$/.exec(lines[i])); i++) items.push(`<li>${inline(item[1])}</li>`);
      out.push(`<${list}>${items.join("")}</${list}>`);
    } else if (line.startsWith("> ")) {
      const quote = [];
      for (; i < lines.length && lines[i].startsWith("> "); i++) quote.push(lines[i].slice(2));
      out.push(`<blockquote><p>${inline(quote.join(" "))}</p></blockquote>`);
    } else if (!line.trim()) i++;
    else {
      const paragraph = [];
      for (; i < lines.length && lines[i].trim() && !/^(#|```|[-*] |\d+\. |> )/.test(lines[i]); i++) paragraph.push(lines[i]);
      out.push(`<p>${inline(paragraph.join(" "))}</p>`);
    }
  }
  return { html: out.join("\n"), headings };
}

const phrase = (seed, count) => Array.from({ length: count }, (_, i) => WORDS[(seed * 7 + i * 5) % WORDS.length]).join(" ");
function article(id) {
  const parts = [`# ${phrase(id, 5)}`, `${phrase(id + 1, 40)}. **${phrase(id + 2, 4)}** and *${phrase(id + 3, 3)}*.`];
  for (let s = 0; s < 5; s++) {
    parts.push(`## ${phrase(id + s * 3, 4)} ${s + 1}`, `${phrase(id + s, 60)}, see [${phrase(s, 3)}](/post/${(id + s) % POSTS}) & \`run --fast ${s}\`.`,
      Array.from({ length: 5 }, (_, i) => `- ${phrase(id + s + i, 9)} "${i}"`).join("\n"),
      `> ${phrase(id * 2 + s, 24)}`, "```js\nconst sum = list.reduce((a, b) => a + b, 0);\nif (sum < 10 && list.length > 2) print(`${sum}`);\n```",
      phrase(id + s + 9, 70) + ".");
  }
  return parts.join("\n\n");
}

const summary = ({ id, title, tags, at, revision }) => ({ id, title, tags, at, revision });
// Seeding takes several requests, so that none does too much work.
async function seed(env, part) {
  const all = [];
  for (let id = 0; id < POSTS; id++) {
    const post = { id, title: phrase(id, 5), tags: [TAGS[id % 5], TAGS[(id * 3 + 1) % 5]], at: 1767225600000 + id * 86400000, revision: 1 };
    if (id % 8 === part) await env.KV.put("post:" + id, JSON.stringify({ ...post, source: article(id) }));
    all.push(summary(post));
  }
  await env.KV.put("index", JSON.stringify(all.reverse()));
  return new Response("ok");
}

function page(title, body) {
  return new Response(`<!doctype html><html lang="en"><head><meta charset="utf-8"><title>${escape(title)}</title>`
    + `<link rel="alternate" type="application/rss+xml" href="/rss"></head><body><nav>${TAGS.map(t => `<a href="/?tag=${t}">${t}</a>`).join(" ")}</nav>`
    + `<main>${body}</main></body></html>`, { headers: { "content-type": "text/html; charset=utf-8" } });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, route, id] = url.pathname.split("/");
    const comments = env.MEMORY.get(env.MEMORY.idFromName("comments:" + id));
    if (route === "seed") return seed(env, Number(id));

    if (request.method === "POST" && route === "comment") {
      const { name, text } = await request.json();
      const count = await comments.atomic(tx => {
        const list = tx.get("list") ?? [];
        list.push({ name, html: inline(text.slice(0, 1000)), at: Date.now() });
        if (list.length > 30) list.shift();
        tx.put("list", list);
        return list.length;
      });
      return Response.json({ comments: count }, { status: 201 });
    }
    if (request.method === "POST" && route === "preview") {
      const { html, headings } = markdown((await request.json()).source);
      return Response.json({ html, headings });
    }
    if (request.method === "POST" && route === "edit") {
      const post = JSON.parse(await env.KV.get("post:" + id));
      const { source } = await request.json();
      const next = { ...post, source, revision: post.revision + 1 };
      const index = JSON.parse(await env.KV.get("index")).map(item => item.id === post.id ? summary(next) : item);
      await env.KV.put("post:" + id, JSON.stringify(next));
      await env.KV.put("index", JSON.stringify(index));
      return Response.json({ revision: next.revision, words: source.split(/\s+/).length });
    }

    if (route === "post") {
      const [saved, list] = await Promise.all([env.KV.get("post:" + id), comments.read(tx => tx.get("list"))]);
      if (!saved) return new Response("not found", { status: 404 });
      const post = JSON.parse(saved), { html, headings } = markdown(post.source);
      const contents = headings.filter(h => h.level > 1).map(h => `<li><a href="#${h.id}">${escape(h.text)}</a></li>`).join("");
      return page(post.title, `<ol class="contents">${contents}</ol><article>${html}</article><time>${new Date(post.at).toISOString()}</time>`
        + (list ?? []).map(c => `<section class="comment"><b>${escape(c.name)}</b> ${c.html}</section>`).join(""));
    }
    const index = JSON.parse(await env.KV.get("index"));
    if (route === "rss") {
      const items = index.slice(0, 20).map(p => `<item><title>${escape(p.title)}</title><link>https://blog.example/post/${p.id}</link>`
        + `<pubDate>${new Date(p.at).toUTCString()}</pubDate>${p.tags.map(t => `<category>${t}</category>`).join("")}</item>`);
      return new Response(`<?xml version="1.0"?><rss version="2.0"><channel><title>Blog</title>${items.join("")}</channel></rss>`,
        { headers: { "content-type": "application/rss+xml" } });
    }
    const tag = url.searchParams.get("tag"), at = Number(url.searchParams.get("page") ?? 0);
    const shown = index.filter(p => !tag || p.tags.includes(tag)), first = at * PER_PAGE;
    return page("Blog", `<h1>${escape(tag ?? "Latest")}</h1>` + shown.slice(first, first + PER_PAGE).map(p =>
      `<article><h2><a href="/post/${p.id}">${escape(p.title)}</a></h2><time>${new Date(p.at).toISOString().slice(0, 10)}</time>`
      + p.tags.map(t => `<span>${t}</span>`).join("") + "</article>").join("") + `<p>${shown.length} posts</p>`);
  },
};
