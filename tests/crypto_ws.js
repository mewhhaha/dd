export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      return env.WS_MEM.get("room1").atomic(tx => tx.accept(request).response);
    }
    if (url.pathname === "/outbound") {
      const endpoint = request.headers.get("x-endpoint");
      const result = await fetch(endpoint);
      const manual = await fetch(endpoint, { redirect: "manual" });
      const direct = await fetch(result.url);
      const report = await fetch(endpoint.replace("/start", "/files/report 2026.pdf?q=two words"),
        { headers: { "X-Empty": "", "X-Test": "a;b" } });
      return Response.json({
        url: result.url, followed: result.redirected, cloned: result.clone().redirected,
        manualRedirect: manual.redirected, directRedirect: direct.redirected, report: await report.text(),
        status: result.status, body: await result.text(),
        first: result.headers.get("x-first"), final: result.headers.get("x-final"),
        encoding: result.headers.get("content-encoding"), length: result.headers.get("content-length"),
        manual: manual.status, location: manual.headers.get("location")
      });
    }
    const enc = new TextEncoder();
    const dec = new TextDecoder();
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", enc.encode("abc")));
    const hex = bytes => Array.from(new Uint8Array(bytes)).map(b => b.toString(16).padStart(2, "0")).join("");
    const digestHex = hex(digest);
    if (url.pathname === "/keys") {
      const subtle = crypto.subtle;
      const alg = {name: "HMAC", hash: {name: "SHA-256"}};
      const data = new Uint8Array([1, 2, 3]);
      const signer = await subtle.importKey("raw", data, alg, false, ["sign"]);
      const verifier = await subtle.importKey("raw", data, alg, true, ["verify"]);
      const generated = await subtle.generateKey({name: "AES-GCM", length: 128}, false, ["encrypt"]);
      const rows = [];
      for (const key of [signer, generated]) {
        rows.push([key instanceof CryptoKey, key.extractable, Object.keys(key), JSON.stringify(key)]);
        Object.defineProperty(key, "extractable", {value: true});
        try { await subtle.exportKey("raw", key); } catch (e) { rows.push(e.name); }
      }
      alg.hash.name = "SHA-512";
      signer.algorithm.hash.name = "SHA-512";
      verifier.usages.push("sign");
      data[0] = 0;
      const exported = new Uint8Array(await subtle.exportKey("raw", verifier));
      exported[0] = 0;
      const sig = await subtle.sign("HMAC", signer, data);
      rows.push(await subtle.verify("HMAC", verifier, sig, data));
      try { await subtle.sign("HMAC", verifier, data); } catch (e) { rows.push(e.name); }
      return Response.json(rows);
    }
    if (url.pathname === "/tags") {
      const key = await crypto.subtle.importKey("raw", new Uint8Array(16), "AES-GCM", false, ["encrypt", "decrypt"]);
      const input = new Uint8Array([0, 1, 2, 255]);
      const rows = [];
      for (const tagLength of [32, 64, 96, 104, 112, 120, 128, 48]) {
        const alg = {name: "AES-GCM", iv: new Uint8Array(12), additionalData: new Uint8Array([9, 8, 7]), tagLength};
        try {
          const ct = new Uint8Array(await crypto.subtle.encrypt(alg, key, input));
          const pt = await crypto.subtle.decrypt(alg, key, ct);
          const encrypted = hex(ct);
          ct[ct.length - 1] ^= 1;
          let error = "";
          try { await crypto.subtle.decrypt(alg, key, ct); } catch (e) { error = e.name; }
          rows.push([encrypted, hex(pt), error]);
        } catch (e) { rows.push(e.name); }
      }
      return Response.json(rows);
    }
    const salt = enc.encode("salt");
    const pk = await crypto.subtle.importKey("raw", enc.encode("secret"), "PBKDF2", false, ["deriveBits"]);
    const hk = await crypto.subtle.importKey("raw", enc.encode("secret"), "HKDF", false, ["deriveBits"]);
    const pbkdf = hex(await crypto.subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", iterations: 2, salt }, pk, 256));
    const hkdf = hex(await crypto.subtle.deriveBits({ name: "HKDF", hash: "SHA-256", info: enc.encode("info"), salt }, hk, 256));

    const hkey = await crypto.subtle.importKey("raw", enc.encode("secret"), { name: "HMAC", hash: "SHA-256" }, false, ["sign", "verify"]);
    const sig = await crypto.subtle.sign("HMAC", hkey, enc.encode("payload"));
    const verified = await crypto.subtle.verify("HMAC", hkey, sig, enc.encode("payload"));

    const akey = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt", "decrypt"]);
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, akey, enc.encode("secret-msg"));
    const pt = dec.decode(await crypto.subtle.decrypt({ name: "AES-GCM", iv }, akey, ct));

    const emptyAlg = {name: "AES-GCM", iv: crypto.getRandomValues(new Uint8Array(12))};
    const tag = await crypto.subtle.encrypt(emptyAlg, akey, new Uint8Array(0));
    const empty = await crypto.subtle.decrypt(emptyAlg, akey, tag);
    const tampered = new Uint8Array(ct);
    tampered[0] ^= 1;
    let rejected = false;
    try {
      await crypto.subtle.decrypt({ name: "AES-GCM", iv }, akey, tampered);
    } catch (e) { rejected = e.name === "OperationError"; }
    return Response.json({ digestHex, verified, pt, pbkdf, hkdf, rejected, emptyLength: empty.byteLength, uuidLen: crypto.randomUUID().length });
  },
  async wake(event) {
    if (event.type !== "socketmessage") return;
    if (typeof event.data === "string" && event.data.startsWith("http://")) {
      let result;
      try { result = await (await fetch(event.data)).text(); }
      catch (e) { result = e.message.includes("egress_allow_hosts") ? "denied" : String(e); }
      return event.stub.atomic(tx => tx.sockets.send(event.handle, result));
    }
    await event.stub.atomic(tx => {
      if (event.data === "bye") tx.sockets.close(event.handle, 1000, "done");
      else tx.sockets.send(event.handle, event.data);
    });
  },
};
