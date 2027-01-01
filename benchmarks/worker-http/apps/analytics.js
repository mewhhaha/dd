// Page view analytics: a tracker posts batches of events, a dashboard reads
// totals, a series per minute and the most common pages, sources and browsers.
const MINUTES = 60;
const PAGES = ["/", "/pricing", "/docs", "/docs/start", "/blog", "/blog/launch", "/about", "/contact", "/login", "/jobs"];

const site = (env, id) => env.MEMORY.get(env.MEMORY.idFromName("site:" + id));

function browser(agent) {
  if (/bot|crawl|spider/i.test(agent)) return null;
  const match = /(Firefox|Edg|Chrome|Version)\/(\d+)/.exec(agent);
  if (!match) return "Other";
  return (match[1] === "Edg" ? "Edge" : match[1] === "Version" ? "Safari" : match[1]) + " " + match[2];
}

function source(referrer) {
  if (!referrer) return "direct";
  try { return new URL(referrer).hostname.replace(/^www\./, ""); } catch { return "invalid"; }
}

function check(event) {
  return event && typeof event.path === "string" && event.path.startsWith("/") && event.path.length < 200
    && Number.isInteger(event.at) && typeof event.visitor === "string" && /^[\w-]{4,40}$/.test(event.visitor);
}

function count(table, key, by = 1) {
  table[key] = (table[key] ?? 0) + by;
}

function record(state, events, agent) {
  for (const event of events) {
    const minute = Math.floor(event.at / 60000);
    const bucket = state.series[minute % MINUTES] ??= { minute, views: 0, visitors: {} };
    if (bucket.minute !== minute) Object.assign(bucket, { minute, views: 0, visitors: {} });
    bucket.views++;
    if (Object.keys(bucket.visitors).length < 40) bucket.visitors[event.visitor] = 1;
    state.views++;
    count(state.pages, event.path);
    count(state.sources, source(event.referrer));
    count(state.browsers, agent);
    if (event.duration > 0) { state.timed++; state.duration += Math.min(event.duration, 1800); }
  }
  return state;
}

const empty = () => ({ views: 0, timed: 0, duration: 0, series: [], pages: {}, sources: {}, browsers: {} });
const top = (table, n) => Object.entries(table).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).slice(0, n).map(([name, views]) => ({ name, views }));

async function seed(env, id) {
  const events = Array.from({ length: 900 }, (_, i) => ({ path: PAGES[(i * i + id) % 10], at: 1767225600000 + i * 4000, visitor: "visitor-" + (i * 7) % 90,
    referrer: i % 3 ? `https://www.site${i % 7}.example/a?b=${i}` : "", duration: i % 50 }));
  await site(env, id).atomic(tx => tx.put("state", record(empty(), events, "Chrome 143")));
  await env.KV.put("site:" + id, JSON.stringify({ id, name: `Site ${id}`, allowed: [`site${id}.example`], limit: 50 }));
  return new Response("ok");
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const [, route, id] = url.pathname.split("/");
    if (route === "seed") return seed(env, Number(id));
    const saved = await env.KV.get("site:" + id);
    if (!saved) return Response.json({ error: "unknown site" }, { status: 404 });
    const settings = JSON.parse(saved);

    if (route === "events" && request.method === "POST") {
      const { events } = await request.json();
      if (!Array.isArray(events) || events.length > settings.limit) return Response.json({ error: "invalid batch" }, { status: 422 });
      const agent = browser(request.headers.get("user-agent") ?? "");
      const valid = events.filter(check);
      if (!agent) return Response.json({ accepted: 0, ignored: "bot" });
      const views = await site(env, id).atomic(tx => {
        const state = record(tx.get("state") ?? empty(), valid, agent);
        tx.put("state", state);
        return state.views;
      });
      return Response.json({ accepted: valid.length, views }, { status: 201 });
    }

    const state = await site(env, id).read(tx => tx.get("state"));
    const series = state.series.filter(Boolean).sort((a, b) => a.minute - b.minute)
      .map(b => ({ at: new Date(b.minute * 60000).toISOString(), views: b.views, visitors: Object.keys(b.visitors).length }));
    if (route === "export") {
      return new Response(["at,views,visitors", ...series.map(s => `${s.at},${s.views},${s.visitors}`)].join("\n"), { headers: { "content-type": "text/csv" } });
    }
    return Response.json({ site: settings.name, views: state.views, average: state.timed ? Math.round(state.duration / state.timed * 10) / 10 : 0,
      series, pages: top(state.pages, 10), sources: top(state.sources, 10), browsers: top(state.browsers, 5) });
  },
};
