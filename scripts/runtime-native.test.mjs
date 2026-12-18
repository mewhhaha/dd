import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createDdRuntime } from "../packages/dd-vite/src/runtime.js";

const binary = fileURLToPath(new URL("../out/dd_dev_runtime", import.meta.url));

test("native startup rejects invalid values, unknown and unavailable flags", () => {
  for (const flag of [
    "--inspect", "--inspect=127.0.0.1:9339", "--allow-code-generation", "--unknown",
    "--wtime-max-blocks-per-fn=1", "--max-call-stack-depth=0", "--max-call-stack-depth=2001",
    "--max-call-stack-depth=3.5", "--max-call-stack-depth=18446744073709551648",
  ]) {
    const result = spawnSync(binary, ["--stdio", flag], { encoding: "utf8", timeout: 5000 });
    assert.equal(result.status, 2, flag);
    assert(result.stderr.includes(flag));
    assert.match(result.stderr, /Usage: dd_dev_runtime --stdio/);
  }
});

test("worker source defaults to Scriptw and rejects VM-only options", async () => {
  const runtime = createDdRuntime({ binary });
  try {
    await assert.rejects(runtime.deploy("invalid", "export default 1;"), /missing fetch handler/);
    await runtime.deploy("worker", 'export default { fetch() { return new Response("compiled") } }');
    assert.equal(await (await runtime.fetch("worker", "http://worker/")).text(), "compiled");
  } finally {
    await runtime.close();
  }
  await assert.rejects(createDdRuntime({ binary, maxCallStackDepth: 16 }).request({ op: "ping" }), /maxCallStackDepth/);
});

test("Scriptw resolves local default aliases after initialization and rejects external exports", async () => {
  const runtime = createDdRuntime({ binary });
  try {
    const config = { runtime: "scriptw" };
    await runtime.deploy("alias", 'export { app as default }; const app = { fetch() { return new Response("ok") } };', config);
    assert.equal(await (await runtime.fetch("alias", "http://worker/")).text(), "ok");
    await assert.rejects(runtime.deploy("alias", 'export { app as default } from "./other.js";', config), /bundled worker/);
    await assert.rejects(runtime.deploy("alias", 'export default {}; export { app as default };', config), /one default/);
  } finally {
    await runtime.close();
  }
});

test("reused HTTP isolate retains only the header saved by the worker", async () => {
  const runtime = createDdRuntime({ binary });
  try {
    const { url } = await runtime.deploy("headers", `
      let saved;
      export default { async fetch(r) {
        const value = r.headers.get("x-probe");
        await Promise.resolve();
        if (r.url.endsWith("/save")) saved = value;
        if (r.url.endsWith("/release")) { const old = saved; saved = null; return new Response(old); }
        return new Response(value);
      }}
    `);
    const send = async (path, value) => {
      const response = await fetch(url + path, { headers: { "x-probe": value } });
      assert.equal(response.status, 200);
      return response.text();
    };
    const header = "z".repeat(1024);
    assert.equal(await send("/save", header), header);
    for (let i = 0; i < 2000; i++) {
      const value = i + header;
      assert.equal(await send("/", value), value);
    }
    assert.equal(await send("/release", "end"), header);
    assert.equal(await send("/release", "end"), "");
  } finally {
    await runtime.close();
  }
});
