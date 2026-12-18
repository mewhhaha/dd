import {
  createFetchableDevEnvironment,
  createRunnableDevEnvironment,
  fetchModule,
  mergeConfig,
} from "vite";
import { spawn } from "node:child_process";
import { json as readJson } from "node:stream/consumers";
import { readFileSync } from "node:fs";
import { rm, stat } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { bundleWorkerEntry, createDdRuntime, formatInspectorEvent, formatWorkerConsole, printWorkerConsole } from "./runtime.js";
import { createWorkerTestRuntime } from "./vitest.js";
import {
  arrayOfStrings,
  assertSafeBuildOutputRoot,
  auxiliaryWorkerServiceConfig,
  buildAuxiliaryServiceDeploymentConfig,
  buildGeneratedDeploymentConfig,
  childBuildOutDir,
  cloneJson,
  directoryExists,
  isMissingFileError,
  loadSourceDeploymentConfig,
  nonEmptyString,
  normalizeConfigRelativePath,
  normalizeDeploymentAssetsDir,
  normalizeDeploymentConfigOptions,
  normalizeOutputPath,
  relativeDeploymentAssetsDir,
  stageDeploymentServerModules,
  resolveBuildOutputRoot,
  resolveDeploymentRuntimeConfig,
  uniqueStrings,
  validateRuntimeConfig,
  writeDdEnvTypes,
  writeGeneratedAssetPolicy,
  writeGeneratedStaticRoutes,
  writeOutputFile,
} from "./vite/config.js";
import {
  handleDdWebSocketUpgrade,
  isRecoverableRuntimeClientError,
  loadStaticRouting,
  matchesMount,
  normalizeHotReloadMode,
  normalizeMount,
  nodeRequestToWorkerRequest,
  optimizeDepsEntryForFile,
  clientDisconnected,
  shouldBypassStaticRoutingRequest,
  shouldBypassViteRequest,
  shouldInvalidateOnHotUpdate,
  viteRequestForFile,
  writeNodeResponse,
  writeStaticAssetResponse,
} from "./vite/dev.js";

const DEFAULT_MOUNT = "/";
const DEFAULT_DEPLOYMENT_CONFIG_FILE = "dd.deploy.json";
const DEFAULT_DEPLOYMENT_WORKER_FILE = "worker.js";
const DEFAULT_WORKERS_MANIFEST_FILE = "dd.workers.json";
const DEFAULT_CLIENT_OUTPUT_DIR = "client";
const DEFAULT_WORKER_NAME = "dev-worker";
const DD_VITE_FRAMEWORK_BUILD_ONLY_ENV = "DD_VITE_FRAMEWORK_BUILD_ONLY";
const DD_VITE_WORKER_BUNDLE_ENV = "DD_VITE_WORKER_BUNDLE";
const REACT_ROUTER_FRAMEWORK = "react-router";
const REACT_ROUTER_RSC_FRAMEWORK = "react-router-rsc";
const DEFAULT_REACT_ROUTER_WORKER_ENTRY = "src/worker.ts";
const DEFAULT_REACT_ROUTER_BUILD_DIRECTORY = "dist/react-router";
const DEFAULT_REACT_ROUTER_RSC_BUILD_DIRECTORY = "dist/react-router-rsc";
const DEFAULT_REACT_ROUTER_RSC_ENTRY = "app/entry.rsc.ts";
const DD_REACT_ROUTER_RSC_SERVER_MODULE = "virtual:dd-react-router-rsc-server";
const DD_REACT_ROUTER_RSC_SERVER_RESOLVED = "\0dd:react-router-rsc-server";
const DD_NODE_ASYNC_HOOKS_SHIM_MODULE = "virtual:dd-node-async-hooks";
const DD_NODE_ASYNC_HOOKS_SHIM_RESOLVED = "\0dd:node-async-hooks";
const DD_AUXILIARY_WORKERS_MODULE = "virtual:dd-auxiliary-workers";
const DD_AUXILIARY_WORKERS_RESOLVED = "\0dd:auxiliary-workers";
const DD_NODE_ASYNC_HOOKS_SHIM_SOURCE = readFileSync(
  new URL("./shims/node_async_hooks.js", import.meta.url), "utf8",
);
let workerBundleEnvDepth = 0;
let workerBundleEnvPrevious;

export function ddEnvironment(options = {}) {
  const environmentOptions = ddEnvironmentUserOptions(options);
  const runtimeOptions = ddEnvironmentRuntimeOptions(options);
  return mergeConfig(
    {
      ...ddEnvironmentBaseOptions(options),
      dev: {
        createEnvironment(name, config) {
          let runtimePromise;
          let closing;
          const getRuntime = () => {
            if (closing) throw new Error(`dd Vite environment ${name} is closed`);
            runtimePromise ??= createWorkerTestRuntime({
              ...runtimeOptions,
              name: runtimeOptions.name ?? name,
            });
            return runtimePromise;
          };
          const environment = createFetchableDevEnvironment(name, config, {
            async handleRequest(request) {
              const runtime = await getRuntime();
              return runtime.fetch(request);
            },
          });
          const closeEnvironment = environment.close.bind(environment);
          environment.close = () => closing ??= (async () => {
            try {
              const worker = await runtimePromise?.catch(() => undefined);
              await worker?.close();
            } finally {
              await closeEnvironment();
            }
          })();
          return environment;
        },
      },
    },
    environmentOptions,
  );
}

function ddSharedEnvironment(options, handleRequest) {
  return mergeConfig(
    {
      ...ddEnvironmentBaseOptions(options),
      dev: {
        createEnvironment(name, config) {
          return createFetchableDevEnvironment(name, config, { handleRequest });
        },
      },
    },
    ddEnvironmentUserOptions(options),
  );
}

function ddRunnableEnvironment(options = {}) {
  const environmentOptions = ddEnvironmentUserOptions(options);
  return mergeConfig(
    {
      ...ddEnvironmentBaseOptions(options),
      dev: {
        createEnvironment(name, config) {
          return createRunnableDevEnvironment(name, config);
        },
      },
    },
    environmentOptions,
  );
}

function ddEnvironmentUserOptions(options) {
  return mergeConfig(
    options.environmentOptions ?? {},
    options.viteEnvironment?.options ?? {},
  );
}

function ddEnvironmentRuntimeOptions(options) {
  return {
    name: options.name,
    entry: options.entry,
    source: options.source,
    config: options.config,
    runtime: options.runtime,
    runtimeOptions: options.runtimeOptions,
    autoDeploy: options.autoDeploy,
    viteConfig: options.viteConfig,
    target: options.target,
    sourcemap: options.sourcemap,
    minify: options.minify,
    logLevel: options.logLevel,
  };
}

function ddEnvironmentBaseOptions(options) {
  const optimizeDepsEntries = arrayOfStrings(options.optimizeDepsEntries);
  return {
    consumer: "server",
    resolve: {
      noExternal: true,
    },
    optimizeDeps: {
      noDiscovery: false,
      ignoreOutdatedRequests: true,
      ...(optimizeDepsEntries.length > 0 ? { entries: optimizeDepsEntries } : {}),
    },
  };
}

async function withWorkerBundleEnv(callback) {
  if (workerBundleEnvDepth === 0) {
    workerBundleEnvPrevious = process.env[DD_VITE_WORKER_BUNDLE_ENV];
    process.env[DD_VITE_WORKER_BUNDLE_ENV] = "1";
  }
  workerBundleEnvDepth += 1;
  try {
    return await callback();
  } finally {
    workerBundleEnvDepth -= 1;
    if (workerBundleEnvDepth === 0) {
      if (workerBundleEnvPrevious === undefined) {
        delete process.env[DD_VITE_WORKER_BUNDLE_ENV];
      } else {
        process.env[DD_VITE_WORKER_BUNDLE_ENV] = workerBundleEnvPrevious;
      }
      workerBundleEnvPrevious = undefined;
    }
  }
}

export function ddVitePlugin(options = {}) {
  if (
    process.env[DD_VITE_WORKER_BUNDLE_ENV] === "1" ||
    process.env[DD_VITE_FRAMEWORK_BUILD_ONLY_ENV] === "1"
  ) {
    return {
      name: "dd-vite",
    };
  }

  let viteCommand = "serve";
  let resolvedConfig;
  let rootHint;
  const framework = normalizeFrameworkOptions(options.framework);
  const viteEnvironment = mergeFrameworkViteEnvironment(framework, options.viteEnvironment);
  const auxiliaryWorkers = normalizeAuxiliaryWorkers(options.auxiliaryWorkers);
  const mount = normalizeMount(options.mount ?? DEFAULT_MOUNT);
  const ownsRuntime = options.runtime == null;
  let runtime = options.runtime;
  let runtimeClosed = false;
  let deployment;
  let deploymentRuntimeGeneration;
  let deploying;
  const hotReloadMode = normalizeHotReloadMode(options.reloadOnHotUpdate);
  const deploymentConfig = normalizeDeploymentConfigOptions(
    mergeFrameworkDeploymentConfig(framework, options.deploymentConfig),
  );
  let frameworkDevBuildComplete = false;
  let frameworkDevBuildPromise;
  let reactRouterRscClientUpdateTimer;
  let reactRouterRscClientUpdateFile;
  let sourceConfigRoot;
  let sourceConfigPromise;
  let resolvedWorkersRoot;
  let resolvedWorkersPromise;
  let resolvedWorkersSnapshot = [];
  let environmentWorkerEntry;
  let buildOutputRoot;
  let buildClientOutputDir = DEFAULT_CLIENT_OUTPUT_DIR;

  async function sourceConfig() {
    const root = resolve(resolvedConfig?.root ?? rootHint ?? process.cwd());
    if (!sourceConfigPromise || sourceConfigRoot !== root) {
      sourceConfigRoot = root;
      sourceConfigPromise = loadSourceDeploymentConfig(deploymentConfig, root);
    }
    return sourceConfigPromise;
  }

  async function effectiveWorkerName() {
    const source = await sourceConfig();
    return options.name ?? nonEmptyString(source.config.name) ?? DEFAULT_WORKER_NAME;
  }

  async function effectiveWorkerEntry() {
    if (options.entry) {
      return options.entry;
    }
    const source = await sourceConfig();
    const entrypoint = nonEmptyString(source.config.entrypoint);
    if (entrypoint) {
      return resolve(source.dir, entrypoint);
    }
    return framework ? resolveFrameworkPath(source.dir, framework.workerEntry) : undefined;
  }

  async function effectiveRuntimeConfig() {
    const source = await sourceConfig();
    const config = resolveDeploymentRuntimeConfig(source.config, options.config);
    validateRuntimeConfig(config, "runtime config");
    return withAuxiliaryRuntimeBindings(
      config,
      auxiliaryWorkers,
    );
  }

  async function resolvedWorkers() {
    const root = resolveFrameworkRoot();
    if (!resolvedWorkersPromise || resolvedWorkersRoot !== root) {
      resolvedWorkersRoot = root;
      resolvedWorkersPromise = createResolvedWorkers(root).then((workers) => {
        resolvedWorkersSnapshot = workers;
        return workers;
      });
    }
    return resolvedWorkersPromise;
  }

  async function createResolvedWorkers(root) {
    const source = await sourceConfig();
    const entryName = options.name ?? nonEmptyString(source.config.name) ?? DEFAULT_WORKER_NAME;
    const entryWorker = {
      role: "entry",
      kind: "entry",
      name: entryName,
      runtimeName: entryName,
      outputName: workerOutputName(entryName),
      environmentName: viteEnvironment?.name ?? defaultEntryWorkerEnvironmentName(framework, viteCommand, entryName),
      childEnvironmentNames: uniqueStrings([
        ...defaultEntryWorkerChildEnvironmentNames(framework, viteCommand),
        ...arrayOfStrings(viteEnvironment?.childEnvironments),
      ]),
      viteEnvironment,
      entry: await effectiveWorkerEntry(),
      source: options.source,
      config: await effectiveRuntimeConfig(),
      deploymentConfig,
      target: options.target,
      sourcemap: options.sourcemap,
      minify: options.minify,
      logLevel: options.logLevel,
      viteConfig: options.viteConfig,
    };
    const workers = [
      entryWorker,
      ...auxiliaryWorkers.map((worker) => {
        const workerViteEnvironment = worker.viteEnvironment;
        const runtimeName = worker.service;
        return {
          ...worker,
          role: "auxiliary",
          runtimeName,
          outputName: workerOutputName(worker.name),
          environmentName: workerViteEnvironment?.name ?? workerEnvironmentName(worker.name),
          childEnvironmentNames: arrayOfStrings(workerViteEnvironment?.childEnvironments),
          viteEnvironment: workerViteEnvironment,
          entry: worker.entry ? resolveFrameworkPath(root, worker.entry) : undefined,
          source: worker.source,
          config: auxiliaryWorkerServiceConfig(worker),
        };
      }),
    ];
    validateResolvedWorkers(workers);
    return workers;
  }

  async function resolvedEntryWorker() {
    return (await resolvedWorkers())[0];
  }

  function currentResolvedWorkerByEnvironment(name) {
    return resolvedWorkersSnapshot.find((worker) => worker.environmentName === name);
  }

  function currentResolvedWorkerByChildEnvironment(name) {
    return resolvedWorkersSnapshot.find((worker) => worker.childEnvironmentNames.includes(name));
  }

  async function workerSource(workerOrOptions = {}, maybeSourceOptions = {}) {
    const worker = workerOrOptions?.role ? workerOrOptions : await resolvedEntryWorker();
    const sourceOptions = workerOrOptions?.role ? maybeSourceOptions : workerOrOptions;
    const production = sourceOptions.production === true;
    if (typeof worker.source === "function") {
      return worker.source();
    }
    if (typeof worker.source === "string") {
      return worker.source;
    }
    const entry = worker.entry ?? (worker.role === "entry" ? await effectiveWorkerEntry() : undefined);
    if (!entry) {
      throw new Error(
        worker.role === "entry"
          ? "ddVitePlugin requires either source or entry"
          : `ddVitePlugin auxiliary worker "${worker.name}" requires source or entry`,
      );
    }
    if (framework && worker.role === "entry") {
      return bundleFrameworkWorkerSource(framework, entry, { production });
    }
    return bundleWorkerEntry(entry, {
      viteConfig: mergeConfig(workerBundleViteConfig(), worker.viteConfig ?? {}),
      target: worker.target ?? options.target,
      sourcemap: worker.sourcemap ?? options.sourcemap ?? false,
      minify: workerBundleMinify(worker.minify ?? options.minify, production),
      logLevel: worker.logLevel ?? options.logLevel,
    });
  }

  function workerBundleMinify(minify, production = false) {
    return minify ?? (production || viteCommand === "build");
  }

  function workerBundleViteConfig() {
    const projectConfig = {};
    if (resolvedConfig?.root) {
      projectConfig.root = resolvedConfig.root;
    }
    if (resolvedConfig?.configFile && options.viteConfig?.configFile !== false) {
      projectConfig.configFile = resolvedConfig.configFile;
    }
    const auxiliaryPlugin = auxiliaryWorkers.length > 0
      ? { plugins: [ddAuxiliaryWorkersVirtualPlugin(auxiliaryWorkersModuleSource)] }
      : {};
    return mergeConfig(mergeConfig(projectConfig, auxiliaryPlugin), options.viteConfig ?? {});
  }

  async function bundledWorkerSource(sourceOptions) {
    return withWorkerBundleEnv(() => workerSource(sourceOptions));
  }

  async function auxiliaryWorkersModuleSource() {
    const records = Object.fromEntries(
      await Promise.all(
        auxiliaryWorkers.map(async (worker) => [
          worker.name,
          {
            name: worker.name,
            kind: worker.kind,
            binding: worker.binding,
            service: worker.service,
            config: cloneJson(worker.config),
          },
        ]),
      ),
    );
    return `const workers = ${JSON.stringify(records)};\nexport { workers };\nexport default workers;\n`;
  }


  async function auxiliaryWorkerSource(worker) {
    const resolved = (await resolvedWorkers()).find((entry) => entry.role === "auxiliary" && entry.name === worker.name) ?? worker;
    return withWorkerBundleEnv(() => workerSource(resolved));
  }

  async function stopRuntime() {
    runtimeClosed = true;
    deployment = undefined;
    deploymentRuntimeGeneration = undefined;
    if (reactRouterRscClientUpdateTimer) {
      clearTimeout(reactRouterRscClientUpdateTimer);
      reactRouterRscClientUpdateTimer = undefined;
      reactRouterRscClientUpdateFile = undefined;
    }
    if (ownsRuntime) {
      const closingRuntime = runtime;
      runtime = undefined;
      await closingRuntime?.close();
    }
  }

  // Worker console output and DevTools hints go through Vite's logger once
  // Vite has resolved its config, so they share the terminal's formatting
  // with Vite's own lines.
  function runtimeOptions() {
    return {
      inspect: options.inspect,
      onInspector: (event) => {
        const text = formatInspectorEvent(event);
        const logger = resolvedConfig?.logger;
        if (logger) {
          logger.info(text, { timestamp: true });
        } else {
          process.stderr.write(`${text}\n`);
        }
      },
      onConsole: (event) => {
        const logger = resolvedConfig?.logger;
        if (!logger) {
          printWorkerConsole(event);
          return;
        }
        const text = formatWorkerConsole(event.worker, event.message);
        if (event.level === "error") {
          logger.error(text, { timestamp: true });
        } else if (event.level === "warn") {
          logger.warn(text, { timestamp: true });
        } else {
          logger.info(text, { timestamp: true });
        }
      },
      ...options.runtimeOptions,
    };
  }

  async function ensureDeployed() {
    if (runtimeClosed) throw new Error("dd Vite runtime is closed");
    runtime ??= createDdRuntime(runtimeOptions());
    const workers = await resolvedWorkers();
    if (deployment && deploymentRuntimeGeneration === runtime.generation) {
      return deployment;
    }
    deployment = undefined;
    deploymentRuntimeGeneration = undefined;
    const entryWorker = workers[0];
    const deployAll = async () => {
      await deployAuxiliaryServiceWorkers(runtime);
      return runtime.deploy(entryWorker.runtimeName, await bundledWorkerSource(), entryWorker.config);
    };
    deploying ??= deployAll()
      .catch(async (error) => {
        if (runtimeClosed || !isRecoverableRuntimeClientError(error)) {
          throw error;
        }
        if (ownsRuntime) {
          await runtime?.close().catch(() => {});
          runtime = createDdRuntime(runtimeOptions());
        }
        return deployAll();
      })
      .finally(() => {
        deploying = undefined;
      });
    deployment = await deploying;
    deploymentRuntimeGeneration = runtime.generation;
    return deployment;
  }

  async function deployAuxiliaryServiceWorkers(targetRuntime) {
    for (const worker of await resolvedWorkers()) {
      if (worker.kind !== "service") {
        continue;
      }
      await targetRuntime.deploy(
        worker.runtimeName,
        await workerSource(worker),
        worker.config,
      );
    }
  }

  async function invalidateDeployment() {
    frameworkDevBuildComplete = false;
    deployment = undefined;
    deploymentRuntimeGeneration = undefined;
    if (options.eager === true) {
      await ensureDeployed();
    }
  }

  function registeredWorkerEnvironmentOptions(workers, baseOutDir) {
    const entries = [];
    for (const worker of workers) {
      entries.push([worker.environmentName, workerBuildEnvironmentOptions(worker, baseOutDir)]);
      for (const childName of worker.childEnvironmentNames) {
        entries.push([childName, {}]);
      }
    }
    return Object.fromEntries(entries);
  }

  function splitPrivateChunks(worker) {
    return viteCommand === "build" && worker?.role === "entry" && deploymentConfig.enabled;
  }

  function workerBuildEnvironmentOptions(worker, baseOutDir) {
    const entry = worker.entry;
    if (viteCommand === "build" && !entry) {
      throw new Error(`ddVitePlugin worker "${worker.name}" requires an entry for production builds`);
    }
    const environmentBase = ddEnvironmentBaseOptions({
      optimizeDepsEntries: entry ? [optimizeDepsEntryForFile(entry, rootHint ?? process.cwd())] : [],
    });
    const { workerFile } = workerDeploymentFiles(worker);
    const output = {
      entryFileNames: workerFile,
      chunkFileNames: splitPrivateChunks(worker)
        ? join(dirname(workerFile), "server-modules/[name]-[hash].js").replaceAll("\\", "/")
        : "assets/[name]-[hash].js",
      assetFileNames: "assets/[name]-[hash][extname]",
      codeSplitting: splitPrivateChunks(worker),
    };
    return mergeConfig(
      {
        ...environmentBase,
        // Vite's dependency optimizer consumes the environment defines during
        // development. Using the production branch here makes React expose a
        // jsx-dev-runtime whose `jsxDEV` export is intentionally undefined.
        define: workerRuntimeDefines(viteCommand === "serve" ? "development" : "production"),
        build: {
          ssr: true,
          outDir: childBuildOutDir(baseOutDir, worker.outputName),
          emptyOutDir: true,
          copyPublicDir: false,
          sourcemap: worker.sourcemap ?? options.sourcemap ?? false,
          minify: workerBundleMinify(worker.minify ?? options.minify, true),
          rollupOptions: {
            input: entry ? { worker: entry } : undefined,
            output: {
              ...output,
              banner: workerRuntimeGlobalsBanner("production"),
            },
          },
        },
      },
      worker.viteEnvironment?.options ?? {},
    );
  }

  async function buildDdApp(builder) {
    if (options.environment === false) {
      return;
    }
    const workers = await resolvedWorkers();
    await emptyBuildOutputRoot(builder.config);
    if (framework) {
      await ensureFrameworkDevBuild(framework);
    } else if (builder.environments.client && !builder.environments.client.isBuilt) {
      await builder.build(builder.environments.client);
    }
    const buildOrder = [
      ...workers.filter((worker) => worker.role !== "entry"),
      ...workers.filter((worker) => worker.role === "entry"),
    ];
    for (const worker of buildOrder) {
      const environment = builder.environments[worker.environmentName];
      if (!environment) {
        throw new Error(`ddVitePlugin could not find Vite build environment "${worker.environmentName}"`);
      }
      if (!environment.isBuilt) {
        await builder.build(environment);
      }
    }
    await writeWorkerDeploymentArtifacts(workers);
  }

  async function emptyBuildOutputRoot(config) {
    if (config?.build?.emptyOutDir === false) {
      return;
    }
    const projectRoot = resolveFrameworkRoot();
    const outRoot = buildOutputRoot ?? resolveBuildOutputRoot(config, projectRoot);
    await assertSafeBuildOutputRoot(projectRoot, outRoot);
    await rm(outRoot, { recursive: true, force: true });
  }

  async function writeWorkerDeploymentArtifacts(workers) {
    if (viteCommand !== "build") {
      return;
    }
    const outRoot = buildOutputRoot ?? resolveBuildOutputRoot(resolvedConfig, resolveFrameworkRoot());
    const clientAssetsRel = await resolveClientAssetsDir(outRoot);
    const source = await sourceConfig();
    const manifestWorkers = [];
    for (const worker of workers) {
      const workerOutDir = join(outRoot, worker.outputName);
      const { workerFile, configFile } = workerDeploymentFiles(worker);
      let config;
      if (deploymentConfig.enabled) {
        config = await buildWorkerDeploymentConfig({
          worker,
          workerFile,
          configFile,
          clientAssetsRel,
        });
        if (worker.role === "entry" && deploymentConfig.runtime) {
          config.config.runtime = deploymentConfig.runtime;
        }
        const configOutDir = dirname(join(workerOutDir, configFile));
        await stageDeploymentServerModules(config, source.dir, configOutDir);
        // Rollup has already written private chunks beside the entry. Only
        // hand-authored modules need copying from the project directory.
        for (const file of worker.privateChunks ?? []) {
          const path = relative(dirname(workerFile), file).replaceAll("\\", "/");
          config.server_modules ??= [];
          config.server_modules.push({
            type: "ESModule",
            path: normalizeOutputPath(path, "private chunk"),
            file: relative(dirname(configFile), file).replaceAll("\\", "/"),
          });
        }
        await writeOutputFile(workerOutDir, configFile, `${JSON.stringify(config, null, 2)}\n`);
      }
      manifestWorkers.push({
        name: worker.name,
        role: worker.role,
        kind: worker.kind,
        service: worker.kind === "service" ? worker.service : undefined,
        binding: worker.binding,
        environment: worker.environmentName,
        outDir: worker.outputName,
        worker: joinConfigRelativePath(worker.outputName, workerFile),
        deployConfig: config ? joinConfigRelativePath(worker.outputName, configFile) : undefined,
      });
      if (worker.role === "entry" && config) {
        const generatedDeploymentConfig = {
          ...worker.deploymentConfig,
          assetsDir: config.assets_dir ?? false,
        };
        const configOutDir = dirname(join(workerOutDir, configFile));
        await writeGeneratedStaticRoutes(configOutDir, generatedDeploymentConfig);
        await writeGeneratedAssetPolicy(configOutDir, resolvedConfig, generatedDeploymentConfig.assetsDir);
      }
    }
    const entry = workers.find((worker) => worker.role === "entry");
    await writeOutputFile(
      outRoot,
      DEFAULT_WORKERS_MANIFEST_FILE,
      `${JSON.stringify({
        version: 1,
        entry: entry?.name,
        workers: manifestWorkers,
      }, null, 2)}\n`,
    );
  }

  async function resolveClientAssetsDir(outRoot) {
    if (deploymentConfig.assetsDir === false) {
      return false;
    }
    if (deploymentConfig.assetsDir != null) {
      return normalizeDeploymentAssetsDir(deploymentConfig.assetsDir, "deploymentConfig.assetsDir");
    }
    const candidate = framework
      ? frameworkClientAssetsDir(framework)
      : buildClientOutputDir;
    if (await directoryExists(join(outRoot, candidate))) {
      return candidate;
    }
    return false;
  }

  async function buildWorkerDeploymentConfig({ worker, workerFile, configFile, clientAssetsRel }) {
    const source = await sourceConfig();
    const configOutputName = dirname(joinConfigRelativePath(worker.outputName, configFile));
    const configWorkerFile = relativeDeploymentAssetsDir(configOutputName, joinConfigRelativePath(worker.outputName, workerFile));
    const configFileName = configFile.split("/").at(-1);
    if (worker.role === "entry") {
      return buildGeneratedDeploymentConfig({
        base: source.config,
        options,
        workerName: worker.runtimeName,
        workerFile: configWorkerFile,
        configFile: configFileName,
        assetsDir: clientAssetsRel === false ? false : relativeDeploymentAssetsDir(configOutputName, clientAssetsRel),
        assetExcludes: deploymentConfig.assetExcludes,
        extraAssetExcludes: [],
        serverModules: deploymentConfig.serverModules ?? deploymentConfig.server_modules,
        staticRoutes: deploymentConfig.staticRoutes,
      });
    }
    return buildAuxiliaryServiceDeploymentConfig({
      base: source.config,
      worker,
      workerFile: configWorkerFile,
    });
  }

  function workerDeploymentFiles(worker) {
    const settings = worker.role === "entry" ? deploymentConfig : worker.deployment ?? {};
    const workerFile = normalizeOutputPath(settings.entrypoint ?? DEFAULT_DEPLOYMENT_WORKER_FILE, "deploymentConfig.entrypoint");
    const configFile = normalizeOutputPath(settings.output ?? DEFAULT_DEPLOYMENT_CONFIG_FILE, "deploymentConfig.output");
    if (workerFile === configFile) {
      throw new Error("deploymentConfig.output and entrypoint must name different files");
    }
    return { workerFile, configFile };
  }

  return {
    name: "dd-vite",
    sharedDuringBuild: true,
    config: {
      order: "post",
      async handler(config, env) {
        viteCommand = env.command;
        if (options.environment === false) {
          return;
        }
        rootHint = resolve(config.root ?? process.cwd());
        const workers = await resolvedWorkers();
        const entryWorker = workers[0];
        environmentWorkerEntry = entryWorker.entry;
        const frameworkResolveAlias = await frameworkViteResolveAlias(framework, rootHint, viteCommand);
        buildOutputRoot = resolveBuildOutputRoot(config, rootHint);
        buildClientOutputDir = framework
          ? frameworkClientAssetsDir(framework)
          : DEFAULT_CLIENT_OUTPUT_DIR;
        await writeDdEnvTypes(rootHint, workers);
        return {
          builder: {
            sharedPlugins: true,
          },
          ...(env.command === "build" && !framework
            ? {
                build: {
                  outDir: childBuildOutDir(config.build?.outDir, DEFAULT_CLIENT_OUTPUT_DIR),
                },
              }
            : {}),
          ...(framework?.name === REACT_ROUTER_RSC_FRAMEWORK
            ? {
                rsc: {
                  loadModuleDevProxy: true,
                },
              }
            : {}),
          ...(frameworkResolveAlias
            ? {
                resolve: {
                  alias: frameworkResolveAlias,
                },
              }
            : {}),
          environments: registeredWorkerEnvironmentOptions(workers, config.build?.outDir),
        };
      },
    },
    configEnvironment(name) {
      if (options.environment === false) {
        return;
      }
      const worker = currentResolvedWorkerByEnvironment(name);
      if (worker) {
        return ddSharedEnvironment({
          ...options,
          ...worker,
          viteEnvironment: worker.viteEnvironment,
          name: worker.runtimeName,
          entry: worker.entry,
          config: worker.config,
          optimizeDepsEntries: worker.entry
            ? [optimizeDepsEntryForFile(worker.entry, resolveFrameworkRoot())]
            : [],
        }, async (request) => {
          await ensureDeployed();
          const current = (await resolvedWorkers()).find(worker => worker.environmentName === name);
          if (!current) throw new Error(`dd Vite environment ${name} has no active worker`);
          return runtime.fetch(current.runtimeName, request);
        });
      }
      const parentWorker = currentResolvedWorkerByChildEnvironment(name);
      if (parentWorker) {
        return ddRunnableEnvironment({
          ...options,
          viteEnvironment: { ...(parentWorker.viteEnvironment ?? {}), name },
          name: parentWorker.runtimeName,
        });
      }
    },
    configResolved(config) {
      resolvedConfig = config;
      if (viteCommand === "build") {
        isolateFrameworkPluginsForWorkerEnvironments(config, resolvedWorkersSnapshot);
      }
    },
    configureServer(viteServer) {
      runtimeClosed = false;
      deployment = undefined;
      deploymentRuntimeGeneration = undefined;
      const closeServer = viteServer.close.bind(viteServer);
      const restartServer = viteServer.restart.bind(viteServer);
      let closing;
      let restarting;
      viteServer.close = () => closing ??= (async () => {
        const results = await Promise.allSettled([
          stopRuntime(),
          (async () => closeServer())(),
        ]);
        const failure = results.find(result => result.status === "rejected");
        if (failure) throw failure.reason;
      })();
      viteServer.restart = (...args) => restarting ??= (async () => {
        const previousConfig = viteServer.config;
        try {
          await stopRuntime();
          return await restartServer(...args);
        } finally {
          // A failed config reload leaves the existing server available.
          if (!closing && viteServer.config === previousConfig) runtimeClosed = false;
          restarting = undefined;
        }
      })();
      if (options.middleware === false) {
        return;
      }
      const upgradeHandler = (req, socket, head) => {
        void handleDdWebSocketUpgrade(req, socket, head, {
          ensureDeployed,
          effectiveWorkerName,
          runtime: () => runtime,
          mount,
          viteBase: resolvedConfig?.base,
        });
      };
      viteServer.httpServer?.on("upgrade", upgradeHandler);
      viteServer.httpServer?.once("close", () => {
        viteServer.httpServer?.off("upgrade", upgradeHandler);
      });
      viteServer.middlewares.use(async (req, res, next) => {
        try {
          const originalUrl = req.url ?? "/";
          if (shouldBypassViteRequest(req, originalUrl, mount, resolvedConfig?.base)) {
            next();
            return;
          }
          if (!matchesMount(originalUrl, mount)) {
            next();
            return;
          }
          await ensureDeployed();
          const staticRouting = await loadStaticRouting(
            await sourceConfig(),
            resolvedConfig,
            deploymentConfig,
          );
          if (staticRouting && shouldBypassStaticRoutingRequest(req, originalUrl, mount, staticRouting)) {
            if (await writeStaticAssetResponse(req, res, originalUrl, mount, staticRouting)) {
              return;
            }
            next();
            return;
          }
          const workerName = await effectiveWorkerName();
          const request = await nodeRequestToWorkerRequest(req, originalUrl, mount, workerName, res);
          const response = await runtime.fetch(workerName, request);
          await writeNodeResponse(res, response);
        } catch (error) {
          // The abort that follows a client leaving is not a server error;
          // passing it on would log it and cover the page in Vite's overlay.
          if (clientDisconnected(req, res)) {
            return;
          }
          next(error);
        }
      });
    },
    async handleHotUpdate(context) {
      const source = await sourceConfig();
      if (source.path === context.file) {
        sourceConfigPromise = undefined;
        resolvedWorkersPromise = undefined;
        resolvedWorkersSnapshot = [];
        deployment = undefined;
        deploymentRuntimeGeneration = undefined;
      }
      if (shouldInvalidateOnHotUpdate(context, hotReloadMode, await resolvedWorkers())) {
        await invalidateDeployment();
        scheduleReactRouterRscClientUpdate(context);
      }
    },
    buildApp: {
      order: "post",
      async handler(builder) {
        await buildDdApp(builder);
      },
    },
    generateBundle(_output, bundle) {
      const worker = currentResolvedWorkerByEnvironment(this.environment?.name);
      if (!splitPrivateChunks(worker)) return;
      worker.privateChunks = Object.values(bundle)
        .filter(file => file.type === "chunk" && !file.isEntry)
        .map(file => file.fileName);
    },
    transform(code, id) {
      if (
        viteCommand !== "build" ||
        !framework ||
        currentResolvedWorkerByEnvironment(this.environment?.name)?.role !== "entry" ||
        !code.includes("getKeyedPrefetchLinks")
      ) {
        return;
      }
      const ssrEntry = resolve(dirname(frameworkServerEntry(framework, resolveFrameworkRoot())), "__ssr_build/index.js");
      if (!id.endsWith("/react-router/dist/production/lib/dom/ssr/components.js") &&
          (framework.name !== REACT_ROUTER_RSC_FRAMEWORK || resolve(id) !== ssrEntry)) {
        return;
      }
      return stripRoutePrefetchEffect(code, this.parse(code));
    },
    async closeBundle() {
      if (viteCommand === "serve") return;
      await stopRuntime();
    },
    resolveId(id) {
      if (id === DD_AUXILIARY_WORKERS_MODULE) {
        return DD_AUXILIARY_WORKERS_RESOLVED;
      }
      if (id === DD_NODE_ASYNC_HOOKS_SHIM_MODULE) {
        return DD_NODE_ASYNC_HOOKS_SHIM_RESOLVED;
      }
      if (
        viteCommand === "build" &&
        framework &&
        id === framework.serverBuildModule &&
        currentResolvedWorkerByEnvironment(this.environment?.name)
      ) {
        return frameworkServerEntry(framework, resolveFrameworkRoot());
      }
      if (viteCommand === "serve" && framework?.name === REACT_ROUTER_RSC_FRAMEWORK && id === DD_REACT_ROUTER_RSC_SERVER_MODULE) {
        return DD_REACT_ROUTER_RSC_SERVER_RESOLVED;
      }
    },
    async load(id) {
      if (id === DD_AUXILIARY_WORKERS_RESOLVED) {
        return auxiliaryWorkersModuleSource();
      }
      if (id === DD_NODE_ASYNC_HOOKS_SHIM_RESOLVED) {
        return DD_NODE_ASYNC_HOOKS_SHIM_SOURCE;
      }
      if (
        viteCommand !== "serve" ||
        id !== DD_REACT_ROUTER_RSC_SERVER_RESOLVED ||
        framework?.name !== REACT_ROUTER_RSC_FRAMEWORK
      ) {
        return;
      }
      const root = resolveFrameworkRoot();
      const entry = resolveFrameworkPath(root, framework.rscEntry);
      const specifier = viteRequestForFile(entry, root);
      return `export { default } from ${JSON.stringify(specifier)};\n`;
    },
  };

  async function bundleFrameworkWorkerSource(framework, entry, sourceOptions = {}) {
    if (viteCommand === "serve") {
      await ensureFrameworkDevBuild(framework);
    }
    return bundleWorkerEntry(entry, {
      viteConfig: mergeConfig(
        await frameworkWorkerViteConfig(framework),
        options.viteConfig ?? {},
      ),
      target: options.target,
      sourcemap: options.sourcemap ?? false,
      minify: workerBundleMinify(options.minify, sourceOptions.production === true),
      logLevel: options.logLevel,
    });
  }

  async function ensureFrameworkDevBuild(framework) {
    if (frameworkDevBuildComplete) {
      return;
    }
    frameworkDevBuildPromise ??= buildFramework(framework, resolveFrameworkRoot())
      .then(() => {
        frameworkDevBuildComplete = true;
      })
      .finally(() => {
        frameworkDevBuildPromise = undefined;
      });
    await frameworkDevBuildPromise;
  }

  async function frameworkWorkerViteConfig(framework) {
    const root = resolveFrameworkRoot();
    const alias = {
      [framework.serverBuildModule]: frameworkServerEntry(framework, root),
    };
    if (framework.asyncHooksShim !== false) {
      const asyncHooksShim = await resolveAsyncHooksShim(framework, root);
      if (asyncHooksShim) {
        alias["node:async_hooks"] = asyncHooksShim;
        alias.async_hooks = asyncHooksShim;
      }
    }
    return {
      define: workerRuntimeDefines("production"),
      resolve: {
        alias,
      },
      plugins: [
        ddNodeAsyncHooksShimPlugin(),
      ],
    };
  }

  function resolveFrameworkRoot() {
    return resolve(resolvedConfig?.root ?? rootHint ?? process.cwd());
  }

  function scheduleReactRouterRscClientUpdate(context) {
    if (framework?.name !== REACT_ROUTER_RSC_FRAMEWORK) {
      return;
    }
    reactRouterRscClientUpdateFile = context.file;
    if (reactRouterRscClientUpdateTimer) {
      clearTimeout(reactRouterRscClientUpdateTimer);
    }
    reactRouterRscClientUpdateTimer = setTimeout(() => {
      const file = reactRouterRscClientUpdateFile;
      reactRouterRscClientUpdateTimer = undefined;
      reactRouterRscClientUpdateFile = undefined;
      context.server?.environments?.client?.hot?.send?.({
        type: "custom",
        event: "rsc:update",
        data: file ? { file } : {},
      });
    }, 25);
  }
}

async function frameworkViteResolveAlias(framework, root, command) {
  if (!framework) {
    return undefined;
  }
  const alias = {};
  if (framework.asyncHooksShim !== false) {
    const asyncHooksShim = await resolveAsyncHooksShim(framework, root);
    if (asyncHooksShim) {
      alias["node:async_hooks"] = asyncHooksShim;
      alias.async_hooks = asyncHooksShim;
    }
  }
  return Object.keys(alias).length > 0 ? alias : undefined;
}

function normalizeFrameworkOptions(value) {
  if (value == null || value === false) {
    return undefined;
  }
  const options = typeof value === "string" ? { name: value } : value;
  const name = String(options.name ?? "");
  switch (name) {
    case REACT_ROUTER_FRAMEWORK:
      return {
        name,
        buildDirectory: options.buildDirectory ?? DEFAULT_REACT_ROUTER_BUILD_DIRECTORY,
        workerEntry: options.workerEntry ?? DEFAULT_REACT_ROUTER_WORKER_ENTRY,
        serverEntry: options.serverEntry,
        serverBuildModule: "virtual:react-router/server-build",
        asyncHooksShim: false,
        rscEntry: undefined,
      };
    case REACT_ROUTER_RSC_FRAMEWORK:
      return {
        name,
        buildDirectory: options.buildDirectory ?? DEFAULT_REACT_ROUTER_RSC_BUILD_DIRECTORY,
        workerEntry: options.workerEntry ?? DEFAULT_REACT_ROUTER_WORKER_ENTRY,
        serverEntry: options.serverEntry,
        serverBuildModule: DD_REACT_ROUTER_RSC_SERVER_MODULE,
        asyncHooksShim: options.asyncHooksShim ?? DD_NODE_ASYNC_HOOKS_SHIM_MODULE,
        rscEntry: options.rscEntry ?? DEFAULT_REACT_ROUTER_RSC_ENTRY,
      };
    default:
      throw new Error(
        `ddVitePlugin framework must be "${REACT_ROUTER_FRAMEWORK}" or "${REACT_ROUTER_RSC_FRAMEWORK}"`,
      );
  }
}

async function resolveAsyncHooksShim(framework, root) {
  if (!framework || framework.asyncHooksShim === false) {
    return undefined;
  }
  if (framework.asyncHooksShim === DD_NODE_ASYNC_HOOKS_SHIM_MODULE) {
    return DD_NODE_ASYNC_HOOKS_SHIM_MODULE;
  }
  const asyncHooksShim = resolveFrameworkPath(root, framework.asyncHooksShim);
  if (!(await fileExists(asyncHooksShim))) {
    return undefined;
  }
  return asyncHooksShim;
}

function ddNodeAsyncHooksShimPlugin() {
  return {
    name: "dd-node-async-hooks-shim",
    resolveId(id) {
      if (id === DD_NODE_ASYNC_HOOKS_SHIM_MODULE) {
        return DD_NODE_ASYNC_HOOKS_SHIM_RESOLVED;
      }
    },
    load(id) {
      if (id === DD_NODE_ASYNC_HOOKS_SHIM_RESOLVED) {
        return DD_NODE_ASYNC_HOOKS_SHIM_SOURCE;
      }
    },
  };
}

function isolateFrameworkPluginsForWorkerEnvironments(config, workers) {
  const workerEnvironmentNames = new Set(workers.map((worker) => worker.environmentName));
  if (workerEnvironmentNames.size === 0) {
    return;
  }
  for (const plugin of config.plugins ?? []) {
    if (!shouldSkipPluginInDdWorkerEnvironment(plugin)) {
      continue;
    }
    if (plugin.__ddViteWorkerIsolation === true) {
      continue;
    }
    const applyToEnvironment = plugin.applyToEnvironment?.bind(plugin);
    plugin.applyToEnvironment = async (environment) => {
      if (workerEnvironmentNames.has(environment.name)) {
        return false;
      }
      return applyToEnvironment ? applyToEnvironment(environment) : true;
    };
    Object.defineProperty(plugin, "__ddViteWorkerIsolation", {
      value: true,
      enumerable: false,
    });
  }
}

function shouldSkipPluginInDdWorkerEnvironment(plugin) {
  const name = String(plugin?.name ?? "");
  return name === "react-router" || name.startsWith("react-router:");
}

function mergeFrameworkViteEnvironment(framework, viteEnvironment) {
  return viteEnvironment;
}

function workerEnvironmentName(name) {
  return sanitizeViteEnvironmentIdentifier(name) || "dd";
}

function defaultEntryWorkerEnvironmentName(framework, command, workerName) {
  if (command === "serve" && framework?.name === REACT_ROUTER_FRAMEWORK) {
    return "ssr";
  }
  if (command === "serve" && framework?.name === REACT_ROUTER_RSC_FRAMEWORK) {
    return "rsc";
  }
  return workerEnvironmentName(workerName);
}

function defaultEntryWorkerChildEnvironmentNames(framework, command) {
  if (command === "serve" && framework?.name === REACT_ROUTER_RSC_FRAMEWORK) {
    return ["ssr"];
  }
  return [];
}

function workerOutputName(name) {
  return sanitizeWorkerIdentifier(name) || "worker";
}

function sanitizeViteEnvironmentIdentifier(name) {
  return String(name ?? "")
    .trim()
    .replace(/[^a-zA-Z0-9_$]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .toLowerCase();
}

function sanitizeWorkerIdentifier(name) {
  return String(name ?? "")
    .trim()
    .replace(/[^a-zA-Z0-9_-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .toLowerCase();
}

function validateResolvedWorkers(workers) {
  const names = new Set();
  const environments = new Set();
  const outputs = new Set();
  for (const worker of workers) {
    for (const [set, value, label] of [
      [names, worker.name, "worker name"],
      [environments, worker.environmentName, "Vite environment name"],
      [outputs, worker.outputName, "worker output directory"],
    ]) {
      if (set.has(value)) {
        throw new Error(`duplicate ddVitePlugin ${label}: ${value}`);
      }
      set.add(value);
    }
    for (const childName of worker.childEnvironmentNames) {
      if (environments.has(childName)) {
        throw new Error(`duplicate ddVitePlugin Vite environment name: ${childName}`);
      }
      environments.add(childName);
    }
  }
}

function normalizeAuxiliaryWorkers(value) {
  if (value == null) {
    return [];
  }
  if (!Array.isArray(value)) {
    throw new Error("ddVitePlugin auxiliaryWorkers must be an array");
  }
  const seen = new Set();
  return value.map((entry, index) => {
    const name = nonEmptyString(entry?.name);
    if (!name) {
      throw new Error(`ddVitePlugin auxiliaryWorkers[${index}].name must be a non-empty string`);
    }
    if (seen.has(name)) {
      throw new Error(`duplicate ddVitePlugin auxiliary worker name: ${name}`);
    }
    seen.add(name);
    const kind = normalizeAuxiliaryWorkerKind(entry?.kind);
    return {
      ...entry,
      kind,
      name,
      binding: nonEmptyString(entry?.binding) ?? auxiliaryBindingName(name),
      service: nonEmptyString(entry?.service) ?? nonEmptyString(entry?.workerName) ?? name,
      deployment: entry?.deployment && typeof entry.deployment === "object"
        ? cloneJson(entry.deployment)
        : undefined,
    };
  });
}

function normalizeAuxiliaryWorkerKind(value) {
  if (value == null) {
    return "service";
  }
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

function withAuxiliaryRuntimeBindings(config, auxiliaryWorkers) {
  if (auxiliaryWorkers.length === 0) {
    return config;
  }
  const runtimeConfig = cloneJson(config);
  const bindings = Array.isArray(runtimeConfig.bindings) ? [...runtimeConfig.bindings] : [];
  for (const worker of auxiliaryWorkers) {
    if (!bindings.some((binding) =>
      String(binding?.type ?? "").toLowerCase() === "service" && binding?.binding === worker.binding
    )) {
      bindings.push({ type: "service", binding: worker.binding, service: worker.service });
    }
  }
  runtimeConfig.bindings = bindings;
  return runtimeConfig;
}

function ddAuxiliaryWorkersVirtualPlugin(loadSource) {
  return {
    name: "dd-auxiliary-workers",
    resolveId(id) {
      if (id === DD_AUXILIARY_WORKERS_MODULE) {
        return DD_AUXILIARY_WORKERS_RESOLVED;
      }
    },
    load(id) {
      if (id === DD_AUXILIARY_WORKERS_RESOLVED) {
        return loadSource();
      }
    },
  };
}

function mergeFrameworkDeploymentConfig(framework, deploymentConfig) {
  if (!framework || deploymentConfig === false) {
    return deploymentConfig;
  }
  const defaults = {
    assetsDir: frameworkClientAssetsDir(framework),
    staticRoutes: {
      include: ["/*"],
      exclude:
        framework.name === REACT_ROUTER_RSC_FRAMEWORK
          ? ["/assets/*", "/__manifest"]
          : ["/assets/*"],
    },
  };
  if (!deploymentConfig) {
    return defaults;
  }
  return {
    ...defaults,
    ...deploymentConfig,
    staticRoutes:
      deploymentConfig.staticRoutes === undefined
        ? defaults.staticRoutes
        : deploymentConfig.staticRoutes,
  };
}

function frameworkClientAssetsDir(framework) {
  const buildDirectory = normalizeConfigRelativePath(
    framework.buildDirectory,
    "framework.buildDirectory",
  );
  const relativeBuildDirectory = buildDirectory === "dist"
    ? ""
    : buildDirectory.startsWith("dist/")
      ? buildDirectory.slice("dist/".length)
      : buildDirectory;
  return joinConfigRelativePath(relativeBuildDirectory, "client");
}

// React Router's prefetch hook loads browser chunks from the client manifest.
// Effects never run during SSR. Keep the hook call and dependencies intact
// and let the bundler remove the loader only if it has no other callers.
function stripRoutePrefetchEffect(code, program) {
  const hook = program.body.find(node =>
    node.type === "FunctionDeclaration" && node.id?.name === "useKeyedPrefetchLinks");
  if (!hook) return;
  for (const statement of hook.body.body) {
    const call = statement.expression;
    if (call?.type !== "CallExpression" || call.callee.property?.name !== "useEffect") continue;
    const callback = call.arguments[0];
    if (callback?.type !== "ArrowFunctionExpression" || callback.body.type !== "BlockStatement") continue;
    const { start, end, body } = callback.body;
    const prefetch = body[1]?.expression?.callee;
    if (body.length !== 3 || prefetch?.property?.name !== "then" ||
        prefetch.object?.callee?.name !== "getKeyedPrefetchLinks") continue;
    // Preserve offsets for source maps, including the braces.
    const empty = code.slice(start + 1, end - 1).replace(/[^\r\n]/g, " ");
    return { code: code.slice(0, start + 1) + empty + code.slice(end - 1), map: null };
  }
}

function frameworkServerEntry(framework, root) {
  return resolveFrameworkPath(
    root,
    framework.serverEntry ?? joinConfigRelativePath(framework.buildDirectory, "server/index.js"),
  );
}

async function buildFramework(framework, root) {
  const args = [viteBinPath(root), "build"];
  if (viteSupportsBypassLock(root)) {
    args.push("--bypass-lock");
  }
  await new Promise((resolveBuild, rejectBuild) => {
    const child = spawn(process.execPath, args, {
      cwd: root,
      env: {
        ...process.env,
        [DD_VITE_FRAMEWORK_BUILD_ONLY_ENV]: "1",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let output = "";
    child.stdout.on("data", (chunk) => {
      output += chunk;
    });
    child.stderr.on("data", (chunk) => {
      output += chunk;
    });
    child.on("error", rejectBuild);
    child.on("close", (code) => {
      if (code === 0) {
        resolveBuild();
        return;
      }
      rejectBuild(
        new Error(
          `${frameworkLabel(framework)} build failed with exit code ${code}\n${output}`,
        ),
      );
    });
  });
}

function frameworkLabel(framework) {
  return framework.name === REACT_ROUTER_RSC_FRAMEWORK
    ? "React Router RSC"
    : "React Router";
}

function viteBinPath(root) {
  const require = createRequire(join(root, "package.json"));
  try {
    return require.resolve("vite/bin/vite.js");
  } catch {
    return resolve(root, "node_modules/vite/bin/vite.js");
  }
}

function viteSupportsBypassLock(root) {
  const require = createRequire(join(root, "package.json"));
  let pkgPath;
  try {
    pkgPath = require.resolve("vite/package.json");
  } catch {
    pkgPath = resolve(root, "node_modules/vite/package.json");
  }
  try {
    const { version } = JSON.parse(readFileSync(pkgPath, "utf8"));
    const match = /^(\d+)\.(\d+)\./.exec(String(version ?? ""));
    if (!match) {
      return false;
    }
    const major = Number(match[1]);
    const minor = Number(match[2]);
    return major > 8 || (major === 8 && minor >= 4);
  } catch {
    return false;
  }
}

function resolveFrameworkPath(root, value) {
  if (value instanceof URL) {
    return fileURLToPath(value);
  }
  return isAbsolute(String(value)) ? String(value) : resolve(root, String(value));
}

function joinConfigRelativePath(...parts) {
  return parts.filter((part) => String(part).length > 0).join("/");
}

async function fileExists(path) {
  try {
    return (await stat(path)).isFile();
  } catch (error) {
    if (isMissingFileError(error)) {
      return false;
    }
    throw error;
  }
}

function workerRuntimeDefines(nodeEnv) {
  return {
    "process.env.NODE_ENV": JSON.stringify(nodeEnv),
  };
}

function workerRuntimeGlobalsBanner(nodeEnv) {
  return [
    "globalThis.process ??= { env: {}, emit() { return false; } };",
    "globalThis.process.env ??= {};",
    `globalThis.process.env.NODE_ENV ??= ${JSON.stringify(nodeEnv)};`,
    "globalThis.process.emit ??= function () { return false; };",
  ].join("\n");
}
