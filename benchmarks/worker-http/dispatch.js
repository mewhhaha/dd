// Exercise the lookup and dispatch paths seen in the framework profiles.
// Each iteration contributes 32 + 64 + 3 + 3 + 1 to the checked response.
export default {
  fetch() {
    const view = new Uint16Array(32);
    const list = [0, 1, 2];
    const text = "a🍋";
    const object = { a: 1 };
    let total = 0;
    for (let i = 0; i < 4000; i++) {
      total += view.length + view.byteLength + list.length + text.length;
      if (Object.prototype.hasOwnProperty.call(object, "a")) total++;
    }
    return new Response(String(total));
  },
};
