// A small social site: profiles, timelines, posts, likes and comments.
// The name is replaced for each tenant, so every site is a different program.
const SITE = "NAME";
const USERS = 40, FOLLOWERS = 8, POSTS = 200;
const WORDS = "the morning light over quiet water makes every small boat look like a painting someone forgot to finish".split(" ");

const escape = text => String(text).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const user = id => ({ id, handle: "user" + id, name: `Person ${id}`, bio: `Writes about ${WORDS[id % WORDS.length]} & ${WORDS[(id * 7) % WORDS.length]}.` });

// Turn plain text into safe HTML with links for mentions and tags.
const format = text => escape(text)
  .replace(/@(\w+)/g, '<a href="/u/$1">@$1</a>')
  .replace(/#(\w+)/g, '<a href="/tag/$1">#$1</a>');

function page(title, body, status = 200) {
  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><title>${escape(title)} | ${SITE}</title></head>`
    + `<body><nav><a href="/feed/0">${SITE}</a></nav><main>${body}</main></body></html>`;
  return new Response(html, { status, headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" } });
}

const article = (post, likes) => `<article id="p${post.id}"><header><a href="/u/${post.handle}">${escape(post.name)}</a>`
  + `<time>${new Date(post.at).toISOString()}</time></header><p>${format(post.text)}</p>`
  + `<footer>${likes === undefined ? "" : likes + " likes"}</footer></article>`;

const room = (env, name) => env.MEMORY.get(env.MEMORY.idFromName(name));

function sentence(seed) {
  let text = "";
  for (let i = 0; i < 14; i++) text += (i ? " " : "") + WORDS[(seed * 13 + i * 5) % WORDS.length];
  return `${text} @user${seed % USERS} #${WORDS[seed % WORDS.length]}`;
}

async function publish(env, id, author, text, at) {
  const { handle, name } = user(author);
  await env.KV.put("post:" + id, JSON.stringify({ id, author, handle, name, text, at }));
  // Write the post to the timelines of the author and the followers.
  const readers = Array.from({ length: FOLLOWERS }, (_, i) => (author + i * 3) % USERS);
  await Promise.all(readers.map(reader => room(env, "timeline:" + reader).atomic(tx => {
    const list = tx.get("list") ?? [];
    list.unshift(id);
    tx.put("list", list.slice(0, 50));
  })));
}

// Seeding takes several requests, so that none does too much work.
async function seed(env, part) {
  if (part === 0) for (let id = 0; id < USERS; id++) await env.KV.put("user:user" + id, JSON.stringify(user(id)));
  for (let id = part * 25 + 1; id <= Math.min(POSTS, part * 25 + 25); id++) await publish(env, id, (id * 7) % USERS, sentence(id), 1767225600000 + id * 60000);
  await room(env, "ids").atomic(tx => tx.put("next", POSTS + 1));
  return new Response("ok");
}

async function load(env, ids) {
  const saved = await Promise.all(ids.map(id => env.KV.get("post:" + id)));
  return saved.filter(Boolean).map(text => JSON.parse(text));
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, route, id] = url.pathname.split("/");

    if (request.method === "POST") {
      if (route === "seed") return seed(env, Number(id));
      if (route === "like") {
        const { user } = await request.json();
        const likes = await room(env, "post:" + id).atomic(tx => {
          const seen = tx.get("likes") ?? {};
          if (seen[user]) delete seen[user];
          else seen[user] = 1;
          tx.put("likes", seen);
          return Object.keys(seen).length;
        });
        return Response.json({ post: Number(id), likes });
      }
      if (route === "comment") {
        const { user: author, text } = await request.json();
        const count = await room(env, "post:" + id).atomic(tx => {
          const comments = tx.get("comments") ?? [];
          comments.push({ author, text: text.slice(0, 280) });
          tx.put("comments", comments.slice(-20));
          return comments.length;
        });
        return Response.json({ post: Number(id), comments: count }, { status: 201 });
      }
      if (route === "post") {
        const { user: author, text } = await request.json();
        const next = await room(env, "ids").atomic(tx => {
          const next = tx.get("next");
          tx.put("next", next + 1);
          return next;
        });
        await publish(env, next, author, text.slice(0, 280), Date.now());
        return Response.json({ post: next }, { status: 201 });
      }
    }

    if (route === "feed") {
      const list = await room(env, "timeline:" + id).read(tx => tx.get("list")) ?? [];
      const posts = await load(env, list.slice(0, 20));
      return page("Home", posts.map(post => article(post)).join(""));
    }
    if (route === "u") {
      const saved = await env.KV.get("user:" + id);
      if (!saved) return page("Not found", "<h1>Not found</h1>", 404);
      const profile = JSON.parse(saved);
      const list = await room(env, "timeline:" + profile.id).read(tx => tx.get("list")) ?? [];
      const own = (await load(env, list.slice(0, 20))).filter(post => post.author === profile.id);
      return page(profile.name, `<h1>${escape(profile.name)}</h1><p>${escape(profile.bio)}</p>` + own.map(post => article(post)).join(""));
    }
    if (route === "post") {
      const [posts, extra] = await Promise.all([load(env, [id]),
        room(env, "post:" + id).read(tx => ({ likes: tx.get("likes") ?? {}, comments: tx.get("comments") ?? [] }))]);
      if (!posts.length) return page("Not found", "<h1>Not found</h1>", 404);
      const comments = extra.comments.map(c => `<li><b>user${c.author}</b> ${format(c.text)}</li>`).join("");
      return page("Post", article(posts[0], Object.keys(extra.likes).length) + `<ol>${comments}</ol>`);
    }
    if (route === "stats") {
      return Response.json({ site: SITE, next: await room(env, "ids").read(tx => tx.get("next")) });
    }
    return page("Not found", "<h1>Not found</h1>", 404);
  },
};
