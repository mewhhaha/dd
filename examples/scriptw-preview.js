// POST an array of [name, amount] pairs. Combine canonically equivalent names.
class Report {
  #totals = new Map();

  add(name, amount) {
    const key = name.normalize("NFC");
    this.#totals.set(key, (this.#totals.get(key) ?? 0) + amount);
  }

  *rows() {
    const format = new Intl.NumberFormat("en-US");
    for (const [name, amount] of this.#totals) yield [name, format.format(amount)];
  }
}

export default {
  async fetch(request) {
    const report = new Report();
    for (const [name, amount] of await request.json()) report.add(name, amount);
    return Response.json([...report.rows()]);
  },
};
