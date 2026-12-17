import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { buildGeneratedDeploymentConfig, normalizeRuntimeConfig, resolveDeploymentRuntimeConfig } from "../packages/dd-vite/src/vite/config.js";
import { spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import Ajv from "ajv/dist/2020.js";
import { createDdRuntime } from "../packages/dd-vite/src/runtime.js";
import { checkResponse } from "./runtime-response.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const cases = JSON.parse(await readFile(join(root, "fixtures/config/deploy-config.json"), "utf8"));
const schema = JSON.parse(await readFile(join(root, "schema/dd.schema.json"), "utf8"));
const validate = new Ajv({ validateFormats: false, strictRequired: false }).compile(schema);
const dir = await mkdtemp(join(tmpdir(), "dd-contract-"));
const runtime = createDdRuntime({ cwd: root });
const source = "export default { fetch() { return new Response('worker') } }";
try {
  await writeFile(join(dir, "worker.js"), source);
  for (const scenario of cases) {
    const project = {
      schema_version: 1, name: "contract", entrypoint: "worker.js",
      ...(scenario.deployment ?? { config: scenario.input }),
    };
    assert.equal(validate(project), !scenario.reject, scenario.name);
    const file = join(dir, "dd.json");
    await writeFile(file, JSON.stringify(project));
    const cli = spawnSync(join(root, "out/dd"), ["package-deploy-config", file], { encoding: "utf8" });
    if (cli.error) throw cli.error;
    assert.equal(cli.signal, null);
    if (scenario.reject) {
      assert.notEqual(cli.status, 0, scenario.name);
      await assert.rejects(runtime.deploy("contract", source, scenario.input), /Invalid dd config/);
      await assert.rejects(runtime.request({ op: "deploy", name: "contract", source, config: scenario.input }));
      await assert.rejects(buildGeneratedDeploymentConfig({ base: project, options: {} }), /Invalid dd config/);
      continue;
    }
    assert.equal(cli.status, 0, cli.stderr);
    assert.deepEqual(normalizeRuntimeConfig(JSON.parse(cli.stdout).config), scenario.expected, scenario.name);
    const config = resolveDeploymentRuntimeConfig(project);
    const deployed = await runtime.deploy(project.name, source, config);
    checkResponse("DdRuntimeDeployResult", deployed);
    const response = await runtime.fetch(project.name, "http://contract.test/");
    assert.equal(response.status, 200);
    assert.equal(await response.text(), "worker");
  }
  const stats = await runtime.stats("contract");
  checkResponse("DdRuntimeStatsResult", stats);
  checkResponse("DdRuntimeStatsResult", await runtime.stats("absent"));
  assert.throws(() => checkResponse("DdRuntimeStatsResult", {
    ...stats, stats: { ...stats.stats, generation: "wrong type" },
  }), /generation/);
} finally {
  await runtime.close();
  await rm(dir, { recursive: true, force: true });
}

for (const scenario of cases) {
  if (scenario.reject) {
    assert.throws(() => normalizeRuntimeConfig(scenario.input, scenario.name), undefined, scenario.name);
  } else {
    if (!scenario.deployment) assert.deepEqual(normalizeRuntimeConfig(scenario.input, scenario.name), scenario.expected, scenario.name);
    const inputs = scenario.deployment ? {
      mixed: { base: scenario.deployment, options: {} },
      pluginOverride: { base: scenario.deployment, options: { config: {} } },
    } : {
      nested: { base: { config: scenario.input }, options: {} },
      ...(scenario.input.runtime === undefined ? { topLevel: { base: scenario.input, options: {} } } : {}),
      plugin: { base: {}, options: { config: scenario.input } },
    };
    for (const [source, config] of Object.entries(inputs)) {
      const expected = source === "pluginOverride" ? normalizeRuntimeConfig({}) : scenario.expected;
      assert.deepEqual(normalizeRuntimeConfig(resolveDeploymentRuntimeConfig(config.base, config.options.config)), expected, `${source}: ${scenario.name}: dev config`);
      const deployment = await buildGeneratedDeploymentConfig({
        ...config,
        workerName: "contract",
        workerFile: "worker.js",
        configFile: "dd.deploy.json",
        assetsDir: false,
      });
      assert.deepEqual(normalizeRuntimeConfig(deployment.config), expected, `${source}: ${scenario.name}`);
    }
  }
}

const retired = /(?:\b(?:DdDynamicWorker\w*|DynamicWorker\w*|DynamicHostRpc\w*|HostRpc\w*|RpcTarget|WebTransport(?:Session)?|DynamicDeployRequest|DynamicDeployResponse)\b|\bop_dynamic_\w+|\bop_memory_transport_\w+|type:\s*["']dynamic["']|\/v1\/dynamic\/deploy)/;
async function implementationFiles(directory) {
  const entries = await readdir(join(root, directory), { withFileTypes: true });
  const paths = await Promise.all(entries.map(async entry => {
    if (entry.name === "tests" || entry.name === "vendor" || /(?:_tests|\.test)\./.test(entry.name)) return [];
    const path = `${directory}/${entry.name}`;
    if (entry.isDirectory()) return implementationFiles(path);
    return /\.(?:goose|js|ts)$/.test(entry.name) ? [path] : [];
  }));
  return paths.flat();
}
const paths = (await Promise.all([
  "src", "packages/dd-vite/src",
].map(implementationFiles))).flat().sort();
const sources = new Map(await Promise.all(paths.map(async path => [path, await readFile(join(root, path), "utf8")])));
for (const path of paths) {
  const match = retired.exec(sources.get(path));
  assert.equal(match?.[0], undefined, `${path} exposes a retired runtime API`);
}
assert.deepEqual(schema.$defs.binding.oneOf.map((branch) => branch.properties.type.const), ["kv", "memory", "service"]);
for (const path of ["build.sh", "scripts/build-native.py", "deploy/fly/Dockerfile"]) {
  assert.doesNotMatch(await readFile(join(root, path), "utf8"), /\b(?:capnp|capnpc|capnproto|wasmtime(?:-[\w-]+)?)\b/, path);
}
const obsoleteConfig = /\b(?:db_url|memory_namespace_shards|memory_databases_dir|memory_connections|memory_database_cache_max_entries|cache_db_url|memory_rpc|DD_BENCH_(?:MATRIX_)?MEMORY_NAMESPACE_SHARDS|DD_(?:BENCH_)?MEMORY_DB_\w+)\b/;
for (const path of [
  ...paths,
  "README.md",
  "docs/development.md",
  "benchmarks/README.md",
  "benchmarks/SCALING.md",
  "deploy/fly/fly.toml",
  "deploy/fly/README.md",
  ".github/workflows/benchmarks.yml",
]) {
  const match = obsoleteConfig.exec(sources.get(path) ?? await readFile(join(root, path), "utf8"));
  assert.equal(match?.[0], undefined, `${path} exposes obsolete runtime configuration`);
}
const stateSource = sources.get("src/dd_storage.goose");
const shardCount = Number(/const STATE_SHARDS: i64 = (\d+);/.exec(stateSource)?.[1]);
assert(Number.isInteger(shardCount), "state storage must declare its fixed shard count");
for (const path of ["benchmarks/README.md", "benchmarks/SCALING.md", "benchmarks/summarize.mjs"]) {
  const contents = await readFile(join(root, path), "utf8");
  const documentedCount = Number(/State storage (?:uses|has) (\d+) fixed shards/.exec(contents)?.[1]);
  assert.equal(documentedCount, shardCount, `${path} must match STATE_SHARDS`);
}
assert.match(sources.get("src/dd_storage_bench.goose"), /import dd_storage;/);
const retiredMemory = /\.t?var\s*\(|\b(?:DdMemoryVariable|DdMemoryAtomicOptions)\b|new WebSocket\((?:handle|event\.handle)\)|\b(?:transportstream|transportdatagram|socketopen)\b/;
for (const path of ["README.md", "docs/architecture.md", "docs/development.md", "packages/dd-vite/README.md"]) {
  assert.doesNotMatch(await readFile(join(root, path), "utf8"), retiredMemory, path);
}
for (const name of await readdir(join(root, "examples"))) {
  if (!name.endsWith(".js")) continue;
  assert.doesNotMatch(await readFile(join(root, "examples", name), "utf8"), retiredMemory, name);
}
for (const path of paths.filter(path => path.startsWith("src/dd_"))) {
  assert.doesNotMatch(sources.get(path), /\b(?:JsHydrateFull|JsHydrateKeys|JsCacheHit|JsCacheMiss|JsCacheStale|js_hydrate_full|OpRead|OpVersionIfNewer|StoreReaderPoolWait|StoreWriterLaneWait|RuntimeAtomic\w+)\b/, path);
}
console.log(`Runtime contract passed: ${cases.length} shared config cases, ${paths.length} public surface files, and source coherence checks.`);
