// Memory callbacks stay synchronous. A partial snapshot can suspend for
// additional point and prefix reads before committing staged changes.
(function () {
  const { encodeStructured: encode, encodeGraph, decodeStructured: decode, encodeBytes, decodeBytes } = globalThis.__dd_values;
  delete globalThis.__dd_values;
  const onSettle = globalThis.__dd_onSettle;
  delete globalThis.__dd_onSettle;
  let active = false;

  // Each call to the host suspends the worker. A finished transaction
  // therefore stays here until the current turn of JavaScript ends. If another
  // one starts before that, as with Promise.all, the host commits the first
  // one in the meantime. Every promise still settles after its own commit.
  let held = null;
  let running = [];
  function finish(commit, committed) {
    if (committed === 0) commit.reject(new Error("Memory operation failed"));
    else if (committed.conflict) commit.reject(conflict());
    else commit.resolve(commit.result);
  }
  function commitHeld(kind) {
    const commit = held;
    held = null;
    let reply;
    try { reply = JSON.parse(commit.binding.call(commit.entity, kind + commit.payload)); }
    catch (error) { commit.reject(error); return; }
    if (typeof reply !== "number") return finish(commit, reply);
    commit.ticket = reply;
    running.push(commit);
  }
  function settle() {
    if (held) commitHeld("c");
    if (running.length === 0) return;
    const commits = running;
    running = [];
    const results = new Map();
    let failure;
    try { for (const [ticket, result] of JSON.parse(commits[0].binding.call(commits[0].entity, "w"))) results.set(ticket, result); }
    catch (error) { failure = error; }
    for (const commit of commits) {
      if (failure) commit.reject(failure);
      else finish(commit, results.get(commit.ticket) ?? 0);
    }
  }
  onSettle(settle);
  const hold = commit => new Promise((resolve, reject) => {
    commit.resolve = resolve;
    commit.reject = reject;
    held = commit;
    Promise.resolve().then(settle);
  });
  // Encoded values are JSON text, which never contains this character. They
  // travel as they are, and JSON around them only names their keys.
  const END = "\x1e";
  function unpack(reply) {
    const end = reply.lastIndexOf(END);
    const found = JSON.parse(end < 0 ? reply : reply.slice(end + 1));
    if (found.replay !== undefined) return found;
    const { keys } = found;
    found.texts = keys.length === 0 ? [] : keys.length === 1 ? [reply.slice(0, end)] : reply.slice(0, end).split(END);
    if (found.texts.length !== keys.length) throw new Error("Memory operation failed");
    return found;
  }

  function conflict() {
    const error = new Error("Memory changed before commit");
    error.name = "MemoryConflictError";
    return error;
  }

  function makeID(value) {
    const name = String(value);
    return { name, toString() { return name; }, valueOf() { return name; } };
  }

  // The host sends wake events on a separate frame type. No HTTP body or
  // request header can select this entry point.
  globalThis.__dd_wake = async function (request, env) {
    const handler = globalThis.__dd_handler;
    if (typeof handler.wake === "function") {
      const event = JSON.parse(request._body);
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
            if (held) commitHeld("d");
            snapshot = unpack(binding.call(entity, query));
            if (snapshot.replay !== undefined) return;
            release = write || snapshot.partial;
            const { keys, texts } = snapshot;
            for (let i = 0; i < keys.length; i++) values.set(keys[i], texts[i]);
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
              if (held) commitHeld("d");
              const raw = binding.call(entity, "p" + k);
              release = true;
              snapshot = { partial: true };
              if (raw.length) values.set(k, raw);
            } else if (!snapshot) {
              open("u" + k);
            } else if (snapshot.partial && !values.has(k) && !staged.has(k)) {
              const { texts } = unpack(binding.call(entity, "g" + k));
              if (texts.length) values.set(k, texts[0]);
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
                const { keys, texts } = unpack(binding.call(entity, "l" + prefix));
                for (let i = 0; i < keys.length; i++) {
                  if (!staged.has(keys[i])) values.set(keys[i], texts[i]);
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
              // Programs outside dd read these, so they keep one format.
              outbox.push({ kind, payload: encodeGraph(payload) });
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
              staged.set(k, { op: "put", k, e: "v1" });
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
            let payload = JSON.stringify({ ops, actions, outbox, idem_key: idem, idem_result: idem ? encode(result) : "" });
            for (let i = 0; i < ops.length; i++) if (ops[i].op === "put") payload += END + values.get(ops[i].k);
            release = false;
            if (!idem && !actions.length && !outbox.length) return hold({ binding, entity, payload, result });
            const committed = JSON.parse(binding.call(entity, "c" + payload));
            if (committed.conflict) throw conflict();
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
