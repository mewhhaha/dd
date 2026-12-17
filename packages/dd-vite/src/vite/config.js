import { copyFile, lstat, mkdir, readFile, readdir, realpath, stat, writeFile } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

export const DD_CONFIG_SCHEMA_VERSION = 1;
const CONFIG_SCHEMA_VERSION = DD_CONFIG_SCHEMA_VERSION;
const DEFAULT_SOURCE_CONFIG_FILE = "dd.json";
const DEFAULT_DEPLOYMENT_CONFIG_FILE = "dd.deploy.json";
const DEFAULT_DEPLOYMENT_WORKER_FILE = "worker.js";
const DEFAULT_DEPLOYMENT_ASSETS_DIR = ".";
const DEFAULT_WORKERS_MANIFEST_FILE = "dd.workers.json";
const DEFAULT_ENV_TYPES_FILE = "dd-env.d.ts";
const DEFAULT_ASSET_HEADERS_FILE = "_headers";
const DEFAULT_STATIC_ROUTES_FILE = "_routes.json";
const FINGERPRINTED_ASSET_CACHE_CONTROL = "public, max-age=31536000, immutable";

function joinConfigRelativePath(...parts) {
  return parts.filter((part) => String(part).length > 0).join("/");
}

function cloneAuxiliaryConfig(value) {
  return value == null ? {} : JSON.parse(JSON.stringify(value));
}

function normalizeAuxiliaryWorkerKind(value) {
  if (value == null) return "service";
  const kind = String(value).trim().toLowerCase();
  if (kind !== "service") {
    throw new Error(`ddVitePlugin auxiliary worker kind is invalid: ${kind}`);
  }
  return kind;
}

function auxiliaryBindingName(name) {
  const binding = String(name).trim().replace(/[^a-zA-Z0-9]+/g, "_").replace(/^_+|_+$/g, "").toUpperCase();
  return binding ? `${binding}_WORKER` : "AUXILIARY_WORKER";
}

function normalizeAuxiliaryWorkers(value) {
  if (value == null) return [];
  if (!Array.isArray(value)) throw new Error("ddVitePlugin auxiliaryWorkers must be an array");
  const seen = new Set();
  return value.map((entry, index) => {
    const name = nonEmptyString(entry?.name);
    if (!name) throw new Error(`ddVitePlugin auxiliaryWorkers[${index}].name must be a non-empty string`);
    if (seen.has(name)) throw new Error(`duplicate ddVitePlugin auxiliary worker name: ${name}`);
    seen.add(name);
    const kind = normalizeAuxiliaryWorkerKind(entry?.kind);
    return { ...entry, kind, name, binding: nonEmptyString(entry?.binding) ?? auxiliaryBindingName(name), service: nonEmptyString(entry?.service) ?? nonEmptyString(entry?.workerName) ?? name, deployment: entry?.deployment && typeof entry.deployment === "object" ? cloneAuxiliaryConfig(entry.deployment) : undefined };
  });
}

function withAuxiliaryRuntimeBindings(config, auxiliaryWorkers) {
  if (auxiliaryWorkers.length === 0) return config;
  const runtimeConfig = cloneAuxiliaryConfig(config);
  const bindings = Array.isArray(runtimeConfig.bindings) ? [...runtimeConfig.bindings] : [];
  for (const worker of auxiliaryWorkers) {
    const type = "service";
    if (!bindings.some((binding) => String(binding?.type ?? "").toLowerCase() === type && binding?.binding === worker.binding)) {
      bindings.push({ type, binding: worker.binding, service: worker.service });
    }
  }
  runtimeConfig.bindings = bindings;
  return runtimeConfig;
}

export function auxiliaryWorkerServiceConfig(worker) {
  if (worker.config !== undefined) validateRuntimeConfig(worker.config, `auxiliary worker ${worker.name}.config`);
  const config = cloneAuxiliaryConfig(worker.config);
  if (config.public === undefined) config.public = false;
  return config;
}

export function normalizeDeploymentConfigOptions(value) {
  if (value === false) {
    return { enabled: false };
  }
  if (value != null) {
    assertConfigObject(value, "deploymentConfig");
    if (value.runtime !== undefined && value.runtime !== "scriptw") {
      throw new Error("ddVitePlugin deploymentConfig.runtime must be scriptw");
    }
    if (value.enabled !== undefined && typeof value.enabled !== "boolean") {
      throw new Error("Invalid dd config deploymentConfig.enabled: enabled must be a boolean");
    }
    if (value.assetExcludes !== undefined) validateConfigStringArray(value.assetExcludes, "deploymentConfig.assetExcludes");
    if (value.serverModules !== undefined) validateServerModules(value.serverModules, "deploymentConfig.serverModules");
  }
  return { enabled: true, ...(value ?? {}) };
}

export function resolveViteOutDir(config) {
  const root = config?.root ?? process.cwd();
  const outDir = config?.build?.outDir ?? "dist";
  return isAbsolute(outDir) ? outDir : resolve(root, outDir);
}

export function resolveBuildOutputRoot(config, root) {
  const configured = config?.build?.outDir ?? "dist";
  return isAbsolute(configured) ? configured : resolve(root ?? config?.root ?? process.cwd(), configured);
}

export async function assertSafeBuildOutputRoot(projectRoot, outRoot) {
  const resolvedProject = resolve(projectRoot);
  const resolvedOutput = resolve(outRoot);
  if (resolvedOutput === resolvedProject || !resolvedOutput.startsWith(`${resolvedProject}${sep}`)) {
    throw new Error(`ddVitePlugin refuses to empty build.outDir outside the project root: ${resolvedOutput}`);
  }

  const canonicalProject = await realpath(resolvedProject);
  let existingAncestor = dirname(resolvedOutput);
  while (true) {
    try {
      existingAncestor = await realpath(existingAncestor);
      break;
    } catch (error) {
      if (!isMissingFileError(error)) {
        throw error;
      }
      const parent = dirname(existingAncestor);
      if (parent === existingAncestor) {
        throw new Error(`ddVitePlugin could not validate build.outDir: ${resolvedOutput}`);
      }
      existingAncestor = parent;
    }
  }
  if (existingAncestor !== canonicalProject && !existingAncestor.startsWith(`${canonicalProject}${sep}`)) {
    throw new Error(`ddVitePlugin refuses to empty build.outDir through a path outside the project root: ${resolvedOutput}`);
  }
}

export function childBuildOutDir(baseOutDir, child) {
  const base = baseOutDir ?? "dist";
  if (isAbsolute(base)) {
    return join(base, child);
  }
  return joinConfigRelativePath(normalizeConfigRelativePath(base, "build.outDir"), child);
}

export function relativeDeploymentAssetsDir(workerOutputName, assetsOutputName) {
  const from = workerOutputName;
  const to = assetsOutputName;
  const path = relative(from, to).replaceAll("\\", "/");
  return normalizeDeploymentAssetsDir(path || ".", "deploymentConfig.assetsDir");
}

export async function writeDdEnvTypes(root, workers) {
  const typeNames = [...new Set(
    workers.flatMap((worker) => workerEnvBindings(worker).map((binding) => binding.type)),
  )].sort();
  const lines = ["/* Generated by @mewhhaha/vite-plugin-dd. */"];
  if (typeNames.length > 0) {
    lines.push(
      "import type {",
      ...typeNames.map((name) => `  ${name},`),
      "} from \"@mewhhaha/vite-plugin-dd\";",
      "",
    );
  }
  lines.push("export interface DdWorkerEnvMap {");
  for (const worker of workers) {
    lines.push(`  ${JSON.stringify(worker.name)}: {`);
    for (const binding of workerEnvBindings(worker)) {
      lines.push(`    ${JSON.stringify(binding.name)}: ${binding.type};`);
    }
    lines.push("  };");
  }
  lines.push(
    "}",
    "",
    "export type DdWorkerEnv<Name extends keyof DdWorkerEnvMap> = DdWorkerEnvMap[Name];",
    "",
  );
  await writeFile(join(root, DEFAULT_ENV_TYPES_FILE), `${lines.join("\n")}`);
}

export function workerEnvBindings(worker) {
  const bindings = [];
  for (const binding of Array.isArray(worker.config?.bindings) ? worker.config.bindings : []) {
    const name = nonEmptyString(binding?.binding);
    if (!name) {
      continue;
    }
    const type = {
      kv: "DdKvNamespace",
      memory: "DdMemoryNamespace",
      service: "DdServiceBinding",
    }[String(binding?.type ?? "").toLowerCase()];
    if (!type) {
      continue;
    }
    bindings.push({ name, type });
  }
  return bindings;
}

export async function writeOutputFile(outDir, file, contents) {
  const path = join(outDir, file);
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, contents);
}

export async function stageDeploymentServerModules(deployment, sourceDir, outDir) {
  for (const [index, module] of (deployment.server_modules ?? []).entries()) {
    const source = module.file ?? module.path;
    if (typeof source !== "string" || !source.trim()) {
      throw new Error(`server_modules[${index}].file must be a non-empty file path`);
    }
    const sourcePath = resolve(sourceDir, source);
    const metadata = await lstat(sourcePath);
    if (!metadata.isFile() || metadata.isSymbolicLink()) {
      throw new Error(`server_modules[${index}].file must be a regular file without symlinks: ${sourcePath}`);
    }
    const stagedFile = joinConfigRelativePath("server-modules", `${index}-${basename(sourcePath)}`);
    const stagedPath = join(outDir, stagedFile);
    await mkdir(dirname(stagedPath), { recursive: true });
    await copyFile(sourcePath, stagedPath);
    module.file = stagedFile;
  }
}

export async function writeGeneratedStaticRoutes(outDir, deploymentConfig) {
  const routes = deploymentConfig.staticRoutes;
  if (!routes) {
    return;
  }
  const assetsOutDir = deploymentAssetsOutputDir(outDir, deploymentConfig.assetsDir);
  if (!assetsOutDir) {
    return;
  }
  await writeOutputFile(
    assetsOutDir,
    DEFAULT_STATIC_ROUTES_FILE,
    `${JSON.stringify({
      version: routes.version ?? 1,
      include: arrayOfStrings(routes.include),
      exclude: arrayOfStrings(routes.exclude),
    }, null, 2)}\n`,
  );
}

export async function writeGeneratedAssetPolicy(outDir, config, deploymentAssetsDir) {
  const assetsOutDir = deploymentAssetsOutputDir(outDir, deploymentAssetsDir);
  if (!assetsOutDir) {
    return;
  }
  const assetsDir = normalizeConfigRelativePath(
    config?.build?.assetsDir ?? "assets",
    "build.assetsDir",
  );
  const assetPaths = new Set(await findGeneratedAssetPaths(assetsOutDir));
  if (assetsDir !== "." && (await directoryExists(join(assetsOutDir, assetsDir)))) {
    assetPaths.add(`/${assetsDir}/*`);
  }
  const headersPath = join(assetsOutDir, DEFAULT_ASSET_HEADERS_FILE);
  let existing = "";
  try {
    existing = await readFile(headersPath, "utf8");
  } catch (error) {
    if (!isMissingFileError(error)) {
      throw error;
    }
  }

  const rules = [...assetPaths]
    .sort()
    .filter((assetPath) => !hasHeaderPathRule(existing, assetPath))
    .map((assetPath) => `${assetPath}\n  Cache-Control: ${FINGERPRINTED_ASSET_CACHE_CONTROL}\n`);

  if (rules.length === 0) {
    return;
  }

  const prefix = existing.trimEnd();
  await writeOutputFile(
    assetsOutDir,
    DEFAULT_ASSET_HEADERS_FILE,
    prefix.length > 0 ? `${prefix}\n\n${rules.join("\n")}` : rules.join("\n"),
  );
}

export function deploymentAssetsOutputDir(outDir, assetsDir) {
  if (assetsDir === false) {
    return undefined;
  }
  return join(
    outDir,
    normalizeDeploymentAssetsDir(
      assetsDir ?? DEFAULT_DEPLOYMENT_ASSETS_DIR,
      "deploymentConfig.assetsDir",
    ),
  );
}

export async function findGeneratedAssetPaths(outDir, relativeDir = "") {
  let entries;
  try {
    entries = await readdir(join(outDir, relativeDir), { withFileTypes: true });
  } catch (error) {
    if (isMissingFileError(error)) {
      return [];
    }
    throw error;
  }

  const paths = [];
  for (const entry of entries) {
    if (!entry.isDirectory()) {
      continue;
    }
    const child = relativeDir.length > 0 ? `${relativeDir}/${entry.name}` : entry.name;
    if (entry.name === "assets") {
      paths.push(`/${child}/*`);
    }
    paths.push(...(await findGeneratedAssetPaths(outDir, child)));
  }
  return paths;
}

export async function directoryExists(path) {
  try {
    return (await stat(path)).isDirectory();
  } catch (error) {
    if (isMissingFileError(error)) {
      return false;
    }
    throw error;
  }
}

export function hasHeaderPathRule(contents, pathRule) {
  return contents
    .split(/\r?\n/)
    .some((line) => line.trimStart() === line && line.trim() === pathRule);
}

export async function buildGeneratedDeploymentConfig({
  base,
  options,
  workerName,
  workerFile,
  configFile,
  assetsDir,
  assetExcludes,
  extraAssetExcludes = [],
  serverModules,
  staticRoutes,
}) {
  validateDdConfig(base, "deployment config input", { partial: true });
  const deployment = { schema_version: CONFIG_SCHEMA_VERSION };
  const resolvedRuntimeConfig = resolveDeploymentRuntimeConfig(base, options.config);
  validateRuntimeConfig(resolvedRuntimeConfig, "deployment runtime config");
  const runtimeConfig = withAuxiliaryRuntimeBindings(
    resolvedRuntimeConfig,
    normalizeAuxiliaryWorkers(options.auxiliaryWorkers),
  );

  deployment.name = options.name ?? base.name ?? workerName;
  deployment.entrypoint = workerFile;
  const baseUrl = nonEmptyString(base.base_url) ?? nonEmptyString(base.baseUrl);
  if (baseUrl) {
    deployment.base_url = baseUrl;
  }
  if (base.temporary === true) {
    deployment.temporary = true;
  }
  if (assetsDir === false) {
    delete deployment.assets_dir;
  } else {
    deployment.assets_dir = normalizeDeploymentAssetsDir(
      assetsDir ?? DEFAULT_DEPLOYMENT_ASSETS_DIR,
      "deploymentConfig.assetsDir",
    );
  }
  deployment.asset_excludes = uniquePaths([
    ...arrayOfStrings(base.asset_excludes, "asset_excludes"),
    ...arrayOfStrings(assetExcludes, "deploymentConfig.assetExcludes"),
    ...arrayOfStrings(extraAssetExcludes, "generated asset excludes"),
    ...(staticRoutes ? [DEFAULT_STATIC_ROUTES_FILE] : []),
    ...[workerFile, configFile].filter((file) => !file.split("/").includes("..")),
  ]);
  const serverModuleConfig = [
    ...arrayOfObjects(base.server_modules),
    ...arrayOfObjects(serverModules),
  ];
  if (serverModuleConfig.length > 0) {
    deployment.server_modules = serverModuleConfig;
  }
  deployment.config = runtimeConfig;
  validateDdConfig(deployment, configFile);
  return deployment;
}

export function buildAuxiliaryServiceDeploymentConfig({
  base,
  worker,
  workerFile,
}) {
  const deployment = {
    schema_version: CONFIG_SCHEMA_VERSION,
    name: worker.service,
    entrypoint: workerFile,
    config: auxiliaryWorkerServiceConfig(worker),
  };
  const baseUrl = nonEmptyString(base.base_url) ?? nonEmptyString(base.baseUrl);
  if (baseUrl) {
    deployment.base_url = baseUrl;
  }
  if (base.temporary === true) {
    deployment.temporary = true;
  }
  validateDdConfig(deployment, `auxiliary worker ${worker.name} deployment`);
  return deployment;
}

export async function loadSourceDeploymentConfig(deploymentConfig, root) {
  const explicitInput = deploymentConfig.input;
  if (explicitInput !== undefined) {
    return loadDeploymentConfigInput(explicitInput, root);
  }
  const packageRoot = await findPackageRoot(root);
  const path = join(packageRoot, DEFAULT_SOURCE_CONFIG_FILE);
  try {
    const source = await readFile(path, "utf8");
    return {
      config: parseDdConfig(source, path),
      dir: packageRoot,
      path,
    };
  } catch (error) {
    if (!isMissingFileError(error)) {
      throw error;
    }
    return {
      config: {},
      dir: packageRoot,
      path: undefined,
    };
  }
}

export async function loadDeploymentConfigInput(input, root) {
  if (input == null) {
    return { config: {}, dir: root, path: undefined };
  }
  if (typeof input === "string" || input instanceof URL) {
    const path = input instanceof URL ? fileURLToPath(input) : resolve(root, input);
    const source = await readFile(path, "utf8");
    return {
      config: parseDdConfig(source, path),
      dir: dirname(path),
      path,
    };
  }
  const path = "inline deployment config";
  const value = typeof input === "function" ? await input() : input;
  assertConfigObject(value, path);
  const config = cloneJson(value);
  validateDdConfig(config, path, { partial: true });
  return { config, dir: root, path: undefined };
}

export function parseDdConfig(source, path) {
  let value;
  try {
    value = JSON.parse(source);
  } catch (error) {
    throw new Error(`Invalid dd config ${path}: ${error.message}`, { cause: error });
  }
  validateDdConfig(value, path);
  return value;
}

export function validateDdConfig(value, path = DEFAULT_SOURCE_CONFIG_FILE, { partial = false } = {}) {
  assertConfigObject(value, path);
  if ((!partial || value.schema_version !== undefined) && value.schema_version !== CONFIG_SCHEMA_VERSION) {
    throw new Error(
      `Invalid dd config ${path}: schema_version must equal ${CONFIG_SCHEMA_VERSION}`,
    );
  }
  rejectUnknownConfigFields(value, new Set([
    "$schema",
    "schema_version",
    "name",
    "entrypoint",
    "base_url",
    "baseUrl",
    "assets_dir",
    "temporary",
    "asset_excludes",
    "server_modules",
    "config",
    "public",
    "cache",
    "bindings",
    "internal",
    "egress_allow_hosts",
  ]), path);
  for (const key of ["name", "entrypoint"]) {
    if (!partial || value[key] !== undefined) validateConfigString(value[key], `${path}.${key}`, true);
  }
  if (value.$schema !== undefined) validateConfigString(value.$schema, `${path}.$schema`);
  for (const key of ["base_url", "baseUrl"]) {
    if (value[key] === undefined) continue;
    validateConfigString(value[key], `${path}.${key}`, true);
    try {
      if (/\s/.test(value[key])) throw new Error("URI contains whitespace");
      new URL(value[key]);
    } catch (error) {
      throw new Error(`Invalid dd config ${path}.${key}: expected an absolute URI`, { cause: error });
    }
  }
  if (value.assets_dir !== undefined && value.assets_dir !== null) validateConfigString(value.assets_dir, `${path}.assets_dir`);
  if (value.temporary !== undefined && typeof value.temporary !== "boolean") {
    throw new Error(`Invalid dd config ${path}.temporary: temporary must be a boolean`);
  }
  if (value.asset_excludes !== undefined) validateConfigStringArray(value.asset_excludes, `${path}.asset_excludes`);
  if (value.config !== undefined) {
    validateRuntimeConfig(value.config, `${path}.config`);
  }
  const topLevelRuntime = {};
  for (const key of ["public", "cache", "bindings", "internal", "egress_allow_hosts"]) {
    if (Object.hasOwn(value, key)) {
      topLevelRuntime[key] = value[key];
    }
  }
  if (Object.keys(topLevelRuntime).length > 0) {
    validateRuntimeConfig(topLevelRuntime, path);
  }
  if (value.server_modules !== undefined) {
    validateServerModules(value.server_modules, `${path}.server_modules`);
  }
}

function validateConfigString(value, path, nonEmpty = false) {
  if (typeof value !== "string" || (nonEmpty && !value.trim())) {
    throw new Error(`Invalid dd config ${path}: expected ${nonEmpty ? "a non-empty string" : "a string"}`);
  }
}

function validateConfigStringArray(value, path) {
  if (!Array.isArray(value) || value.some(entry => typeof entry !== "string")) {
    throw new Error(`Invalid dd config ${path}: must be an array of strings`);
  }
}

function validateServerModules(value, path) {
  if (!Array.isArray(value)) throw new Error(`Invalid dd config ${path}: server_modules must be an array`);
  value.forEach((module, index) => {
    const label = `${path}[${index}]`;
    assertConfigObject(module, label);
    rejectUnknownConfigFields(module, new Set(["type", "kind", "path", "file"]), label);
    validateConfigString(module.path, `${label}.path`, true);
    if ((module.type !== undefined) === (module.kind !== undefined)) {
      throw new Error(`Invalid dd config ${label}: exactly one of type or kind is required`);
    }
    const kind = module.type ?? module.kind;
    if (!["ESModule", "CompiledWasm", "Text", "Data", "Json"].includes(kind)) {
      throw new Error(`Invalid dd config ${label}: unsupported module type ${kind}`);
    }
    if (module.file !== undefined && module.file !== null) validateConfigString(module.file, `${label}.file`);
  });
}

export function normalizeRuntimeConfig(value = {}, path = "runtime") {
  validateRuntimeConfig(value, path);
  return {
    ...(value.runtime === undefined ? {} : { runtime: value.runtime }),
    egress_allow_hosts: value.egress_allow_hosts ?? [],
    public: value.public ?? false,
    cache: { enabled: value.cache?.enabled ?? false },
    bindings: value.bindings ?? [],
    internal: {
      trace: value.internal?.trace == null ? null : {
        worker: value.internal.trace.worker,
        path: value.internal.trace.path ?? "/ingest",
      },
    },
  };
}

export function validateRuntimeConfig(value, path) {
  assertConfigObject(value, path);
  rejectUnknownConfigFields(value, new Set(["runtime", "public", "cache", "bindings", "internal", "egress_allow_hosts"]), path);
  if (value.runtime !== undefined && value.runtime !== "scriptw") {
    throw new Error(`Invalid dd config ${path}: runtime must be scriptw`);
  }
  if (value.public !== undefined && typeof value.public !== "boolean") {
    throw new Error(`Invalid dd config ${path}: public must be a boolean`);
  }
  if (value.egress_allow_hosts !== undefined && (!Array.isArray(value.egress_allow_hosts) || value.egress_allow_hosts.some((host) => typeof host !== "string" || !host.trim()))) {
    throw new Error(`Invalid dd config ${path}: egress_allow_hosts must be an array of non-empty strings`);
  }
  if (value.cache !== undefined) {
    assertConfigObject(value.cache, `${path}.cache`);
    rejectUnknownConfigFields(value.cache, new Set(["enabled"]), `${path}.cache`);
    if (value.cache.enabled !== undefined && typeof value.cache.enabled !== "boolean") {
      throw new Error(`Invalid dd config ${path}.cache: enabled must be a boolean`);
    }
  }
  if (value.internal !== undefined) {
    assertConfigObject(value.internal, `${path}.internal`);
    rejectUnknownConfigFields(value.internal, new Set(["trace"]), `${path}.internal`);
    if (value.internal.trace != null) {
      assertConfigObject(value.internal.trace, `${path}.internal.trace`);
      if (typeof value.internal.trace.worker !== "string" || (value.internal.trace.path !== undefined && typeof value.internal.trace.path !== "string")) {
        throw new Error(`Invalid dd config ${path}.internal.trace: worker and path must be strings`);
      }
      validateConfigString(value.internal.trace.worker, `${path}.internal.trace.worker`, true);
      if (value.internal.trace.path !== undefined && !value.internal.trace.path.startsWith("/")) {
        throw new Error(`Invalid dd config ${path}.internal.trace.path: path must start with /`);
      }
      rejectUnknownConfigFields(
        value.internal.trace,
        new Set(["worker", "path"]),
        `${path}.internal.trace`,
      );
    }
  }
  if (value.bindings !== undefined) {
    if (!Array.isArray(value.bindings)) {
      throw new Error(`Invalid dd config ${path}: bindings must be an array`);
    }
    value.bindings.forEach((binding, index) => {
      const label = `${path}.bindings[${index}]`;
      assertConfigObject(binding, label);
      const fields = binding.type === "service"
        ? new Set(["type", "binding", "service"])
        : new Set(["type", "binding"]);
      rejectUnknownConfigFields(binding, fields, label);
      if (typeof binding.binding !== "string" || (binding.type === "service" && typeof binding.service !== "string")) {
        throw new Error(`Invalid dd config ${label}: binding and service names must be strings`);
      }
      validateConfigString(binding.binding, `${label}.binding`, true);
      if (binding.type === "service") validateConfigString(binding.service, `${label}.service`, true);
      if (!["kv", "memory", "service"].includes(binding.type)) {
        throw new Error(`Invalid dd config ${label}: unsupported binding type ${binding.type}`);
      }
    });
  }
}

export function assertConfigObject(value, path) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Invalid dd config ${path}: expected an object`);
  }
}

export function rejectUnknownConfigFields(value, allowed, path) {
  const unknown = Object.keys(value).find((key) => !allowed.has(key));
  if (unknown !== undefined) {
    throw new Error(`Invalid dd config ${path}: unknown field ${unknown}`);
  }
}

export async function findPackageRoot(start) {
  let current = resolve(start);
  for (;;) {
    try {
      await readFile(join(current, "package.json"), "utf8");
      return current;
    } catch (error) {
      if (!isMissingFileError(error)) {
        throw error;
      }
    }
    const parent = dirname(current);
    if (parent === current) {
      return resolve(start);
    }
    current = parent;
  }
}

export function isMissingFileError(error) {
  return error?.code === "ENOENT" || error?.code === "ENOTDIR";
}

export function topLevelRuntimeConfig(config) {
  const runtimeConfig = {};
  let found = false;
  for (const key of ["public", "cache", "bindings", "internal", "egress_allow_hosts"]) {
    if (Object.hasOwn(config, key)) {
      runtimeConfig[key] = config[key];
      found = true;
    }
  }
  return found ? runtimeConfig : undefined;
}

// Match the CLI: top-level runtime fields replace their nested counterparts.
// An explicit plugin config replaces the resolved project configuration.
export function resolveDeploymentRuntimeConfig(config, override) {
  return override ?? { ...config.config, ...topLevelRuntimeConfig(config) };
}

export function arrayOfStrings(value, path = "string array") {
  if (value === undefined) return [];
  validateConfigStringArray(value, path);
  return [...value];
}

export function arrayOfObjects(value) {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error("Invalid dd config: expected an array of objects");
  return value.map((entry) => {
    assertConfigObject(entry, "object array entry");
    return cloneJson(entry);
  });
}

export function uniqueStrings(values) {
  return [...new Set(values)];
}

export function uniquePaths(paths) {
  return [...new Set(paths.map((path) => normalizeConfigRelativePath(path, "asset_excludes")))];
}

export function normalizeOutputPath(value, label) {
  const normalized = normalizeConfigRelativePath(value, label).split("/").filter((part) => part !== ".").join("/");
  if (!normalized) {
    throw new Error(`${label} must be a file path`);
  }
  return normalized;
}

export function normalizeDeploymentAssetsDir(value, label) {
  const normalized = String(value).replaceAll("\\", "/").replace(/^\/+/, "");
  if (normalized === ".") {
    return ".";
  }
  const parts = normalized.split("/");
  if (
    normalized.length === 0 ||
    parts.some((part) => part.length === 0 || part === ".") ||
    isAbsolute(String(value))
  ) {
    throw new Error(`${label} must be a relative asset directory`);
  }
  return normalized;
}

export function normalizeConfigRelativePath(value, label) {
  const normalized = String(value).replaceAll("\\", "/").replace(/^\/+/, "");
  const parts = normalized.split("/");
  if (
    normalized.length === 0 ||
    parts.some((part) => part.length === 0 || part === "..") ||
    isAbsolute(String(value))
  ) {
    throw new Error(`${label} must be a relative path inside the Vite output directory`);
  }
  return normalized;
}

export function cloneJson(value) {
  return value == null ? {} : JSON.parse(JSON.stringify(value));
}

export function nonEmptyString(value) {
  if (typeof value !== "string") {
    return undefined;
  }
  const trimmed = value.trim();
  return trimmed.length === 0 ? undefined : trimmed;
}
