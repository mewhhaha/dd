// Memory callbacks stay synchronous. A partial snapshot can suspend for
// additional point and prefix reads before committing staged changes.
(function () {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  function encodeBytes(bytes) {
    let text = "";
    for (let i = 0; i < bytes.length; i += 3) {
      const n = (bytes[i] << 16) | (bytes[i + 1] << 8) | (bytes[i + 2] | 0);
      text += alphabet[(n >> 18) & 63] + alphabet[(n >> 12) & 63];
      text += i + 1 < bytes.length ? alphabet[(n >> 6) & 63] : "=";
      text += i + 2 < bytes.length ? alphabet[n & 63] : "=";
    }
    return text;
  }
  function decodeBytes(text) {
    const n = text.length;
    const size = n / 4 * 3 - (text[n - 1] === "=" ? 1 : 0) - (text[n - 2] === "=" ? 1 : 0);
    const bytes = new Uint8Array(size);
    let bits = 0, count = 0, index = 0;
    for (let i = 0; i < n && text[i] !== "="; i++) {
      const value = alphabet.indexOf(text[i]);
      if (value < 0) throw new Error("Invalid Memory bytes");
      bits = (bits << 6) | value;
      count += 6;
      if (count >= 8) {
        count -= 8;
        bytes[index++] = (bits >> count) & 255;
      }
    }
    return bytes;
  }

  const codec = globalThis.__dd_codec(encodeBytes, decodeBytes, TypeError);
  const encode = codec.encodeStructured;
  const decode = codec.decodeStructured;
  let active = false;
  function makeID(value) {
    const name = String(value);
    return { name, toString() { return name; }, valueOf() { return name; } };
  }

  // The host sends wake events on a separate frame type. No HTTP body or
  // request header can select this entry point.
  globalThis.__dd_wake = async function (request, env) {
    const handler = globalThis.__dd_handler;
    if (typeof handler.wake === "function") {
      const event = JSON.parse(request.body);
      event.stub = env[request.method].get(request.url);
      if (event.binary) event.data = decodeBytes(event.data_b64).buffer;
      await handler.wake(event, env);
    }
    return new Response("");
  };

  globalThis.__dd_makeMemory = function (binding) {
    function get(idOrName) {
      const id = makeID(idOrName);
      const entity = id.name;
      async function run(cb, write, opts) {
        if (typeof cb !== "function") throw new TypeError("Memory requires a callback");
        if (active) throw new Error("Nested Memory transactions are not allowed");
        const idem = opts && opts.idempotencyKey ? String(opts.idempotencyKey) : "";
        let snapshot;
        let release = false;
        try {
          const values = new Map();
          const staged = new Map();
          let alive = true;
          // Acquire the entity on first access. A get or delete can ask
          // for its key in the same round trip that opens the snapshot.
          const open = query => {
            snapshot = JSON.parse(binding.call(entity, query));
            if (snapshot.replay !== undefined) return;
            release = write || snapshot.partial;
            const items = snapshot.items;
            for (let i = 0; i < items.length; i++) values.set(items[i].k, items[i].v);
          };
          // An idempotency hit must skip the callback entirely.
          if (idem) {
            open("b" + idem);
            if (snapshot.replay !== undefined) return decode(snapshot.replay);
          }
          const check = () => {
            if (!alive) throw new Error("Memory transaction handle has expired");
            if (!snapshot) open(write ? "b" : "r");
          };
          const ensure = key => {
            if (!alive) throw new Error("Memory transaction handle has expired");
            const k = String(key);
            if (!snapshot && !write) {
              const raw = binding.call(entity, "p" + k);
              release = true;
              snapshot = { partial: true };
              if (raw.length) values.set(k, raw);
            } else if (!snapshot) {
              open("u" + k);
            } else if (snapshot.partial && !values.has(k) && !staged.has(k)) {
              const rows = JSON.parse(binding.call(entity, "g" + k)).items;
              if (rows.length) values.set(k, rows[0].v);
            }
            return k;
          };
          const tx = {
            get(key) {
              const k = ensure(key);
              const raw = values.get(k);
              return raw === undefined ? null : decode(raw);
            },
            list(options) {
              check();
              const prefix = options && options.prefix ? String(options.prefix) : "";
              const limit = options && options.limit != null ? Number(options.limit) : Infinity;
              if (snapshot.partial) {
                const rows = JSON.parse(binding.call(entity, "l" + prefix)).items;
                for (let i = 0; i < rows.length; i++) {
                  const row = rows[i];
                  if (!staged.has(row.k)) values.set(row.k, row.v);
                }
                if (!prefix) snapshot.partial = false;
              }
              const keys = [];
              values.forEach((v, k) => { if (!prefix || k.startsWith(prefix)) keys.push(k); });
              keys.sort();
              if (options && options.reverse) keys.reverse();
              const result = [];
              for (let i = 0; i < keys.length && i < limit; i++) {
                const key = keys[i];
                result.push({ key, value: decode(values.get(key)) });
              }
              return result;
            },
          };
          const actions = [];
          const outbox = [];
          if (write) {
            tx.emit = function (kind, payload) {
              check();
              if (typeof kind !== "string" || !kind.trim()) throw new TypeError("Expected a Memory effect kind");
              outbox.push({ kind, payload: encode(payload) });
            };
            tx.accept = function () {
              check();
              if (!snapshot.accept) throw new Error("Expected a WebSocket upgrade");
              const handle = snapshot.accept;
              snapshot.accept = "";
              actions.push({ kind: "accept", handle, data: "" });
              return { handle, response: new Response(null, { status: 101 }) };
            };
            tx.sockets = {
              list() { check(); return snapshot.sockets.slice(); },
              send(handle, data) {
                check();
                const binary = data instanceof ArrayBuffer || data instanceof Uint8Array;
                const value = binary ? encodeBytes(new Uint8Array(data)) : String(data);
                actions.push({ kind: binary ? "binary" : "text", handle: String(handle), data: value });
              },
              close(handle, code = 1000, reason = "") {
                check();
                actions.push({ kind: "close", handle: String(handle), data: String(reason), code: Number(code) });
              },
            };
            tx.put = function (key, value) {
              check();
              const k = String(key);
              const v = encode(value);
              values.set(k, v);
              staged.set(k, { op: "put", k, v, e: "v1" });
            };
            tx.delete = function (key) {
              const k = ensure(key);
              staged.set(k, { op: "del", k });
              return values.delete(k);
            };
          }
          let result;
          active = true;
          try {
            result = cb(tx);
            if (result && typeof result.then === "function") throw new TypeError("Memory callback must be synchronous");
          } finally {
            alive = false;
            active = false;
          }
          if (write) {
            const ops = [];
            staged.forEach(op => ops.push(op));
            if (!ops.length && !actions.length && !outbox.length && !idem) {
              // No snapshot exists if the callback never accessed the entity.
              if (release) {
                release = false;
                binding.call(entity, "v");
              }
              return result;
            }
            const payload = JSON.stringify({ ops, actions, outbox, idem_key: idem, idem_result: idem ? encode(result) : "" });
            release = false;
            const committed = JSON.parse(binding.call(entity, "c" + payload));
            if (committed.replay !== undefined) return decode(committed.replay);
          }
          return result;
        } finally {
          if (release) binding.call(entity, "a");
        }
      }
      return {
        id,
        read(cb) { return run(cb, false); },
        atomic(cb, opts) { return run(cb, true, opts); },
      };
    }
    return { idFromName: makeID, get };
  };
})();
