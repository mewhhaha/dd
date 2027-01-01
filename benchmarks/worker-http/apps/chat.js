// A team chat API: signed tokens, channels with history, reactions, unread
// counts and search. Clients are JSON apps, so there is no HTML here.
const SECRET = "chat-signing-secret-for-the-benchmark";
const CHANNELS = 12, PEOPLE = 60;
const WORDS = "ship the release after lunch and check whether the harbor build still fails on the old runners before we merge anything else".split(" ");

const encoder = new TextEncoder(), decoder = new TextDecoder();
const signing = crypto.subtle.importKey("raw", encoder.encode(SECRET), { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
const toBase64Url = bytes => btoa(String.fromCharCode(...bytes)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const fromBase64Url = text => Uint8Array.from(atob(text.replace(/-/g, "+").replace(/_/g, "/")), c => c.charCodeAt(0));

async function issue(user) {
  const head = toBase64Url(encoder.encode(JSON.stringify({ alg: "HS256", typ: "JWT" })));
  const claims = toBase64Url(encoder.encode(JSON.stringify({ sub: user, name: `Person ${user}`, exp: 4102444800 })));
  const mac = await crypto.subtle.sign("HMAC", await signing, encoder.encode(`${head}.${claims}`));
  return `${head}.${claims}.${toBase64Url(new Uint8Array(mac))}`;
}

async function authenticate(request) {
  const [kind, token] = (request.headers.get("authorization") ?? "").split(" ");
  const parts = (token ?? "").split(".");
  if (kind !== "Bearer" || parts.length !== 3) return null;
  if (!await crypto.subtle.verify("HMAC", await signing, fromBase64Url(parts[2]), encoder.encode(parts[0] + "." + parts[1]))) return null;
  const claims = JSON.parse(decoder.decode(fromBase64Url(parts[1])));
  return claims.exp * 1000 > Date.now() ? claims : null;
}

const sentence = id => Array.from({ length: 5 + id % 14 }, (_, i) => WORDS[(id * 11 + i * 5) % WORDS.length]).join(" ");
const room = (env, name) => env.MEMORY.get(env.MEMORY.idFromName(name));
const fail = (status, error) => Response.json({ error }, { status });

function add(tx, user, text, at) {
  const id = (tx.get("last") ?? 0) + 1;
  const messages = tx.get("messages") ?? [];
  messages.push({ id, user, text, at, reactions: {} });
  if (messages.length > 60) messages.shift();
  tx.put("messages", messages);
  tx.put("last", id);
  return id;
}

async function seed(env) {
  for (let channel = 0; channel < CHANNELS; channel++) {
    await room(env, "channel:" + channel).atomic(tx => {
      tx.put("messages", Array.from({ length: 50 }, (_, i) => ({ id: i + 1, user: (i * 7 + channel) % PEOPLE,
        text: sentence(i * 13 + channel), at: 1767225600000 + i * 30000, reactions: {} })));
      tx.put("last", 50);
    });
  }
  await env.KV.put("channels", JSON.stringify(Array.from({ length: CHANNELS }, (_, id) => ({ id, name: `team-${id}`, topic: sentence(id) }))));
  await env.KV.put("people", JSON.stringify(Array.from({ length: PEOPLE }, (_, id) => ({ id, name: `Person ${id}`, status: id % 3 ? "active" : "away" }))));
  return new Response("ok");
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, route, id, action] = url.pathname.split("/");
    if (route === "seed") return seed(env);
    if (route === "login") return Response.json({ token: await issue((await request.json()).user) }, { status: 201 });

    const me = await authenticate(request);
    if (!me) return fail(401, "sign in first");
    if (route === "channels" && !id) {
      const [channels, seen] = await Promise.all([env.KV.get("channels").then(JSON.parse),
        room(env, "seen:" + me.sub).read(tx => tx.get("seen"))]);
      return Response.json({ me: me.name, channels: channels.map(c => ({ ...c, seen: seen?.[c.id] ?? 0 })) });
    }
    if (route !== "channels" || !(Number(id) < CHANNELS)) return fail(404, "no such channel");
    const channel = room(env, "channel:" + id);

    if (request.method === "POST" && action === "messages") {
      const { text } = await request.json();
      if (typeof text !== "string" || !text.trim() || text.length > 2000) return fail(422, "invalid text");
      const message = await channel.atomic(tx => add(tx, me.sub, text.trim(), Date.now()));
      return Response.json({ message }, { status: 201 });
    }
    if (request.method === "POST" && action === "react") {
      const { message, emoji } = await request.json();
      const reactions = await channel.atomic(tx => {
        const messages = tx.get("messages");
        const found = messages[message % messages.length];
        const users = found.reactions[emoji] ??= [];
        const at = users.indexOf(me.sub);
        if (at < 0) users.push(me.sub);
        else users.splice(at, 1);
        tx.put("messages", messages);
        return found.reactions;
      });
      return Response.json({ reactions });
    }
    if (request.method === "POST" && action === "seen") {
      const last = await channel.read(tx => tx.get("last"));
      await room(env, "seen:" + me.sub).atomic(tx => tx.put("seen", { ...tx.get("seen"), [id]: last }));
      return Response.json({ seen: last });
    }
    const [people, messages] = await Promise.all([env.KV.get("people").then(JSON.parse), channel.read(tx => tx.get("messages"))]);
    const names = new Map(people.map(person => [person.id, person]));
    const show = m => ({ ...m, user: names.get(m.user), at: new Date(m.at).toISOString(),
      mentions: m.text.match(/@[\w-]+/g) ?? [], reactions: Object.entries(m.reactions).map(([emoji, users]) => ({ emoji, count: users.length, mine: users.includes(me.sub) })) });
    if (action === "search") {
      const words = (url.searchParams.get("q") ?? "").toLowerCase().split(/\s+/).filter(Boolean);
      const found = messages.filter(m => words.every(word => m.text.toLowerCase().includes(word)));
      return Response.json({ found: found.length, messages: found.slice(-20).map(show) });
    }
    return Response.json({ channel: Number(id), messages: messages.slice(-50).map(show) });
  },
};
