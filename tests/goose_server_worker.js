async function outbound(path) {
  try {
    const url = path === "/plain" ? "http://fixture.test:PORT/data" : "https://fixture.test:PORT" + path;
    const response = await fetch(url);
    return (response.redirected ? "redirected " : "") + await response.text();
  } catch (e) {
    if (path === "/plain") return e.name;
    return e.message.includes("egress_allow_hosts") ? "denied" : String(e);
  }
}

export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path === "/ws") return env.M.get("socket").atomic(tx => tx.accept(req).response);
    if (path.startsWith("/probe/")) return new Response(await outbound(path.slice("/probe".length)));
    if (path === "/large") return new Response("abcdefgh".repeat(12000));
    if (path === "/crypto") {
      const enc = new TextEncoder();
      const hex = bytes => Array.from(new Uint8Array(bytes)).map(b => b.toString(16).padStart(2, "0")).join("");
      const subtle = crypto.subtle;
      const hash = await subtle.digest("SHA-256", enc.encode("abc"));
      const salt = enc.encode("salt");
      const secret = enc.encode("secret");
      const pk = await subtle.importKey("raw", secret, "PBKDF2", false, ["deriveBits"]);
      const hk = await subtle.importKey("raw", secret, "HKDF", false, ["deriveBits"]);
      const pb = await subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", iterations: 2, salt }, pk, 256);
      const hkdf = await subtle.deriveBits({ name: "HKDF", hash: "SHA-256", info: enc.encode("info"), salt }, hk, 256);
      const key = await subtle.importKey("raw", secret, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
      const sig = await subtle.sign("HMAC", key, enc.encode("payload"));
      const aes = await subtle.importKey("raw", new Uint8Array(16), "AES-GCM", false, ["encrypt", "decrypt"]);
      const alg = { name: "AES-GCM", iv: new Uint8Array(12) };
      const cipher = await subtle.encrypt(alg, aes, new Uint8Array(16));
      const plain = await subtle.decrypt(alg, aes, cipher);
      return Response.json([hex(hash), hex(pb), hex(hkdf), hex(sig), hex(cipher), hex(plain)]);
    }
    if (path === "/put") {
      await env.KV.put("key", "the value");
      await env.KV.put("bytes", new Uint8Array([0, 2, 255]));
      return new Response("saved");
    }
    if (path === "/read") return new Response(await env.KV.get("key"));
    if (path === "/bytes") return new Response(await env.KV.get("bytes", "arrayBuffer"));
    if (path === "/list") return Response.json(await env.KV.list());
    if (path === "/mem") {
      const count = await env.M.get("box").atomic(tx => {
        const n = (tx.get("count") || 0) + 1;
        tx.put("count", n);
        return n;
      });
      return new Response(String(count));
    }
    if (path === "/tls" || path === "/wrong" || path === "/internal" || path === "/denied") {
      const host = path === "/tls" ? "fixture" : path.slice(1);
      try {
        return new Response(await (await fetch("https://" + host + ".test:PORT/data")).text());
      } catch (e) {
        return new Response("failed", { status: 502 });
      }
    }
    return new Response("VERSION");
  },
  async wake(event) {
    if (event.type !== "socketmessage") return;
    const result = await outbound(event.data);
    return event.stub.atomic(tx => tx.sockets.send(event.handle, result));
  }
};
