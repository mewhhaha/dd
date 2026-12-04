import type { EnvironmentOptions, InlineConfig } from "vite";
import type { DdRuntimeClient } from "./runtime.js";
import type { DdRuntimeWorkerStats, DdRuntimeAdminSnapshot } from "./runtime-contract.js";

export type * from "./runtime-contract.js";

export interface DdCacheConfig {
  enabled?: boolean;
}

export interface DdTraceDestination {
  worker: string;
  path?: `/${string}`;
}

export interface DdInternalConfig {
  trace?: DdTraceDestination | null;
}

export type DdBinding =
  | { type: "kv"; binding: string }
  | { type: "memory"; binding: string }
  | { type: "service"; binding: string; service: string };

export interface DdDeployConfig {
  egress_allow_hosts?: string[];
  public?: boolean;
  cache?: DdCacheConfig;
  bindings?: DdBinding[];
  internal?: DdInternalConfig;
}

export type DdServerModuleKind = "ESModule" | "CompiledWasm" | "Text" | "Data" | "Json";

export type DdServerModuleConfig = {
  path: string;
  file?: string | null;
} & (
  | { type: DdServerModuleKind; kind?: never }
  | { kind: DdServerModuleKind; type?: never }
);

export interface DdProjectConfig {
  $schema?: string;
  schema_version: 1;
  name: string;
  entrypoint: string;
  base_url?: string;
  baseUrl?: string;
  assets_dir?: string | null;
  temporary?: boolean;
  asset_excludes?: string[];
  server_modules?: DdServerModuleConfig[];
  config?: DdDeployConfig;
  egress_allow_hosts?: string[];
  public?: boolean;
  cache?: DdCacheConfig;
  bindings?: DdBinding[];
  internal?: DdInternalConfig;
}

export interface DdKvNamespace {
  get<T = unknown>(key: string): Promise<T | null>;
  put(key: string, value: unknown): Promise<void>;
  delete(key: string): Promise<void>;
  list<T = unknown>(options?: { prefix?: string; limit?: number }): Promise<Array<{ key: string; value: T }>>;
}

export interface DdCacheNamespace {
  match(request: RequestInfo | URL): Promise<Response | undefined>;
  put(request: RequestInfo | URL, response: Response): Promise<void>;
  delete(request: RequestInfo | URL): Promise<boolean>;
}

export interface DdMemoryId {
  readonly __dd_memory_binding: string;
  readonly __dd_memory_key: string;
  toString(): string;
}

export interface DdMemoryListEntry<T = unknown> {
  key: string;
  value: T;
}

export interface DdMemorySnapshot {
  get<T = unknown>(key: string): T | null;
  list<T = unknown>(options?: { prefix?: string; limit?: number }): Array<DdMemoryListEntry<T>>;
}

export interface DdMemoryTransaction extends DdMemorySnapshot {
  readonly id: DdMemoryId;
  put(key: string, value: unknown): void;
  delete(key: string): boolean;
  emit(kind: string, payload?: unknown): void;
  accept(request: Request): { handle: string; response: Response };
  readonly sockets: {
    values(): string[];
    send(handle: string, payload: string | Uint8Array): void;
    close(handle: string, code?: number, reason?: string): void;
  };
}

export interface DdMemoryStub {
  readonly id: DdMemoryId;
  readonly binding: string;
  readonly sockets: { values(): Promise<string[]> };
  read<T>(
    callback: (snapshot: DdMemorySnapshot) => T & (T extends { then: (...args: never[]) => unknown } ? never : unknown),
  ): Promise<T>;
  atomic<T>(
    callback: (tx: DdMemoryTransaction) => T & (T extends { then: (...args: never[]) => unknown } ? never : unknown),
    options?: { idempotencyKey?: string },
  ): Promise<T>;
}

export interface DdMemoryNamespace {
  idFromName(name: string): DdMemoryId;
  get(id: string | DdMemoryId): DdMemoryStub;
}

export interface DdServiceBinding {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
}

export interface DdRuntimeDeployResult {
  type: "deploy";
  worker: string;
  deployment_id: string;
  url: string;
}

export interface DdRuntimeStatsResult {
  type: "stats";
  stats: DdRuntimeWorkerStats | null;
}

export interface DdAdminStatusResponse {
  ok: boolean;
  ready: boolean;
  draining: boolean;
  shutting_down: boolean;
  active_requests: number;
  active_control_operations: number;
  active_deployments: number;
  restoration_failures: string[];
  runtime: DdRuntimeAdminSnapshot;
  trace_exporter: {
    compiled: boolean;
    configured: boolean;
    enabled: boolean;
    state: "disabled" | "unverified" | "pending" | "healthy" | "error";
    verified: boolean;
    export_successes: number;
    export_failures: number;
  };
}

export interface DdApiError {
  ok: false;
  error: string;
  code: string;
  trace_id: string | null;
  retryable: boolean;
}

export type DdRuntimeCommandResult =
  | DdRuntimeDeployResult
  | DdRuntimeStatsResult
  | { type: "shutdown" };

export interface DdRuntimeOptions {
  binary?: string;
  cwd?: string;
  env?: Record<string, string>;
  timeoutMs?: number;
  closeTimeoutMs?: number;
  allowCodeGeneration?: boolean;
  /** Maximum nested JS source-body call depth per isolate (1..=16384, default 1024). */
  maxCallStackDepth?: number;
  /** Per-function x86-64 AOT basic-block cap for wtime (default 262144). */
  wtimeMaxBlocksPerFn?: number;
  /** Per-function x86-64 AOT SSA IR value cap for wtime (default 1048576). */
  wtimeMaxIrValsPerFn?: number;
  /** Per-function x86-64 AOT SSA value-pool cap for wtime (default 2097152). */
  wtimeMaxValPoolPerFn?: number;
  /** Serves Chrome DevTools for every worker isolate: `true` on
   * 127.0.0.1:9229, or a `"host:port"` (a host name must be loopback). */
  inspect?: DdInspectOption;
  /** Receives every worker `console` call. Defaults to printing it on this
   * process's stdout (stderr for warnings and errors). */
  onConsole?: (event: DdWorkerConsoleEvent) => void;
  /** Receives where DevTools attaches: once for the listener, then once per
   * worker isolate. Defaults to printing it on this process's stderr. */
  onInspector?: (event: DdInspectorEvent) => void;
}

export type DdInspectOption = boolean | string;

export interface DdInspectorEvent {
  event: "inspector";
  /** The inspector's `host:port`. */
  address: string;
  /** Set for a worker isolate, with the URLs that debug it. */
  worker?: string;
  isolate?: number;
  /** Paste into Chrome's address bar to open DevTools on the isolate. */
  devtools?: string;
  websocket?: string;
}

export interface DdWorkerConsoleEvent {
  event: "console";
  worker: string;
  /** The runtime request the call ran under; empty outside a request. */
  request_id: string;
  level: "debug" | "info" | "warn" | "error";
  message: string;
}

export interface DdWorkerBundleOptions {
  viteConfig?: InlineConfig;
  target?: string;
  sourcemap?: boolean | "inline" | "hidden";
  minify?: boolean;
  logLevel?: "silent" | "error" | "warn" | "info";
}

export interface DdWorkerRuntimeOptions extends DdWorkerBundleOptions {
  name?: string;
  entry?: string | URL;
  source?: string | (() => string | Promise<string>);
  config?: DdDeployConfig;
  runtime?: DdRuntimeClient;
  runtimeOptions?: DdRuntimeOptions;
  autoDeploy?: boolean;
}

export interface DdAuxiliaryWorkerOptions extends DdWorkerBundleOptions {
  name: string;
  kind?: "service";
  binding?: string;
  service?: string;
  viteEnvironment?: DdViteEnvironmentOptions;
  entry?: string | URL;
  source?: string | (() => string | Promise<string>);
  config?: DdDeployConfig;
  deployment?: {
    entrypoint?: string;
    output?: string;
  };
}

export interface DdAuxiliaryWorkerRecord {
  name: string;
  kind: "service";
  binding: string;
  service?: string;
  config: DdDeployConfig;
}

export interface DdViteEnvironmentOptions {
  name?: string;
  childEnvironments?: string[];
  options?: EnvironmentOptions;
}

export interface DdStaticRoutesOptions {
  version?: number;
  include?: string[];
  exclude?: string[];
}

export type DdFrameworkName = "react-router" | "react-router-rsc";

export interface DdFrameworkOptions {
  name: DdFrameworkName;
  buildDirectory?: string;
  workerEntry?: string | URL;
  serverEntry?: string | URL;
  rscEntry?: string | URL;
  asyncHooksShim?: string | URL | false;
}

export interface DdGeneratedDeploymentConfigOptions {
  enabled?: boolean;
  input?: string | URL | Partial<DdProjectConfig> | (() => Partial<DdProjectConfig> | Promise<Partial<DdProjectConfig>>);
  output?: string;
  entrypoint?: string;
  assetsDir?: string | false;
  assetExcludes?: string[];
  serverModules?: DdServerModuleConfig[];
  staticRoutes?: DdStaticRoutesOptions | false;
}

export interface DdVitePluginOptions extends DdWorkerRuntimeOptions {
  /** Debug workers in Chrome DevTools: `true` serves the inspector on
   * 127.0.0.1:9229, a `"host:port"` string elsewhere. Ignored with a
   * `runtime` of your own. */
  inspect?: DdInspectOption;
  mount?: string;
  middleware?: boolean;
  environment?: boolean;
  viteEnvironment?: DdViteEnvironmentOptions;
  environmentOptions?: EnvironmentOptions;
  reloadOnHotUpdate?: boolean | "all" | "entry";
  deploymentConfig?: false | DdGeneratedDeploymentConfigOptions;
  auxiliaryWorkers?: DdAuxiliaryWorkerOptions[];
  eager?: boolean;
}
