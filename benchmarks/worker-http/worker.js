const items = Array.from({ length: 128 }, (_, id) => ({ id, enabled: id % 3 === 0 }));
const data = JSON.stringify(items);

export default {
  fetch(request) {
    if (request.url.endsWith("/text")) return new Response("hello");
    const rows = JSON.parse(data);
    let total = 0;
    for (const row of rows) if (row.enabled) total += row.id;
    return Response.json({ count: rows.length, total });
  },
};
