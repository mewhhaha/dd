//! Isolate construction and worker execution (Scriptw + wtime x64 AOT).

mod loader;

use loader::*;

use crate::RuntimeConfig;
use crate::assets::{
    BOOTSTRAP_JS, BOOTSTRAP_SPECIFIER, EXECUTE_WORKER_JS, EXECUTE_WORKER_SPECIFIER,
    WORKER_SPECIFIER,
};
use crate::module_registry::{ModuleRegistry, RuntimeModuleKind, normalize_module_path};
use crate::ops::{
    WorkerDeploymentPayload, WorkerRequestPayload, WorkerSource, clear_request_invocation,
    clear_worker_deployment_config, register_request_invocation, register_worker_deployment_config,
};
use crate::service::MemoryExecutionCall;
use base64::Engine;
use common::server_modules::resolve_module_path;
use common::{PlatformError, Result, WorkerInvocation};
use dd_v8::{
    HttpRequestArguments, HttpRequestEntry, JsRuntime, JsValue, ModuleCode, ModuleId, ModuleLoader,
    ModuleSource, ModuleType, OpDecl, RuntimeOptions,
};
use std::borrow::Cow;
use std::future::poll_fn;
use std::mem;
use std::rc::Rc;
use std::sync::OnceLock;
use std::task::{Context, Poll, Waker};
use url::Url;

const PRIMORDIALS_JS: &str = include_str!("../js/core/00_primordials.js");
const CORE_JS: &str = include_str!("../js/core/core.js");
const WEB_INIT_JS: &str = include_str!("../js/web/init.js");
const NODE_ASYNC_HOOKS_SOURCE: &str =
    include_str!("../../../packages/dd-vite/src/shims/node_async_hooks.js");

static BOOTSTRAP_SNAPSHOT: OnceLock<Result<Box<[u8]>>> = OnceLock::new();

/// Every op, in the order the bootstrap snapshot and the runtimes restored
/// from it both create them.
fn runtime_ops() -> Vec<OpDecl> {
    let mut ops = dd_v8::builtins::ops();
    ops.extend(crate::web::ops());
    ops.extend(crate::ops::runtime_ops());
    ops
}

fn record_bootstrap_runtime(ops: Vec<OpDecl>) -> Result<JsRuntime> {
    let mut runtime = JsRuntime::new_for_snapshot(RuntimeOptions {
        ops,
        ext_scripts: crate::web::EXT_SCRIPTS,
        ..Default::default()
    })
    .map_err(runtime_error)?;
    runtime
        .execute_script("ext:core/00_primordials.js", PRIMORDIALS_JS)
        .map_err(runtime_error)?;
    let bootstrap = runtime
        .execute_with_ops("ext:core/core.js", CORE_JS)
        .map_err(runtime_error)?;
    for (name, source) in [
        ("ext:web/init.js", WEB_INIT_JS),
        (BOOTSTRAP_SPECIFIER, BOOTSTRAP_JS),
        (EXECUTE_WORKER_SPECIFIER, EXECUTE_WORKER_JS),
    ] {
        runtime
            .execute_function(
                name,
                source,
                &["__bootstrap"],
                std::slice::from_ref(&bootstrap),
            )
            .map_err(runtime_error)?;
    }
    runtime.set_internals(bootstrap);
    Ok(runtime)
}

/// Builds (once per process) the AOT-compiled snapshot every isolate starts from:
/// all 20 Web Platform scripts, primordials, core, web/init, dd bootstrap, and
/// execute_worker compiled directly into native machine code by Scriptw + wtime.
///
/// For build-time precompiled bootstrap images (`dd_bootstrap.wtmn`), this loads
/// the native program synchronously (~2 ms) and captures the compacted GC heap
/// snapshot on a background thread so process startup binds TCP without waiting
/// for bootstrap execution or compression.
pub async fn build_bootstrap_snapshot() -> Result<&'static [u8]> {
    tokio::task::spawn_blocking(build_bootstrap_snapshot_sync)
        .await
        .map_err(|error| {
            PlatformError::internal(format!("bootstrap snapshot task failed: {error}"))
        })?
}

fn build_bootstrap_snapshot_sync() -> Result<&'static [u8]> {
    crate::ops::init_process_clock();
    BOOTSTRAP_SNAPSHOT
        .get_or_init(|| {
            crate::external_assets::register_bootstrap_bundle()?;
            record_bootstrap_runtime(runtime_ops())?
                .snapshot_with_background_prewarm(runtime_ops)
                .map_err(runtime_error)
        })
        .as_deref()
        .map_err(Clone::clone)
}

/// What a worker's isolate may do beyond the defaults.
#[derive(Clone, Copy, Debug)]
pub struct IsolatePolicy {
    /// Allow `eval` and `new Function`.
    pub allow_code_generation: bool,
    /// Expose `globalThis.__dd_raw_host_fetch`, a fetch outside any request
    /// and egress rule. For the local development runtime only.
    pub unscoped_fetch: bool,
    /// Expose `globalThis.__dd_internals`, the bootstrap object with every
    /// op. For the runtime's own tests and benchmarks only.
    pub expose_internals: bool,
    /// The most one op argument may copy out of JavaScript.
    pub max_op_argument_bytes: usize,
    /// Maximum nested JS source-body call depth for this isolate.
    pub max_call_stack_depth: u32,
}

impl Default for IsolatePolicy {
    fn default() -> Self {
        Self {
            allow_code_generation: false,
            unscoped_fetch: false,
            expose_internals: false,
            max_op_argument_bytes: 0,
            max_call_stack_depth: dd_v8::DEFAULT_MAX_SOURCE_CALL_DEPTH,
        }
    }
}

impl IsolatePolicy {
    pub fn for_config(config: &RuntimeConfig) -> Self {
        Self {
            allow_code_generation: config.debug_code_generation,
            unscoped_fetch: config.dev_unscoped_fetch,
            expose_internals: config.expose_internals,
            max_op_argument_bytes: op_argument_budget(
                config.max_request_body_bytes,
                config.max_response_body_bytes,
            ),
            max_call_stack_depth: config.max_call_stack_depth,
        }
    }
}

fn op_argument_budget(max_request_body_bytes: usize, max_response_body_bytes: usize) -> usize {
    dd_v8::serde_v8::DEFAULT_MAX_OP_ARGUMENT_BYTES
        .max(max_request_body_bytes)
        .max(max_response_body_bytes)
        .saturating_add(1024 * 1024)
}

pub fn ensure_v8_flags(flags: &[String]) -> Result<()> {
    dd_v8::set_flags(flags).map_err(PlatformError::internal)
}

#[cfg(all(test, feature = "js-compiler"))]
async fn validate_worker(
    bootstrap_snapshot: &'static [u8],
    source: &str,
    allow_code_generation: bool,
) -> Result<()> {
    let policy = IsolatePolicy {
        allow_code_generation,
        ..IsolatePolicy::default()
    };
    let mut runtime = new_runtime(bootstrap_snapshot, policy, 0, ModuleRegistry::default())?;
    load_worker(&mut runtime, source).await
}

#[cfg(all(test, feature = "js-compiler"))]
fn new_runtime_from_snapshot(
    startup_snapshot: &'static [u8],
    allow_code_generation: bool,
    module_registry: ModuleRegistry,
) -> Result<JsRuntime> {
    let policy = IsolatePolicy {
        allow_code_generation,
        ..IsolatePolicy::default()
    };
    new_runtime(startup_snapshot, policy, 0, module_registry)
}

pub fn new_runtime_from_snapshot_with_heap_limit(
    startup_snapshot: &'static [u8],
    policy: IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: ModuleRegistry,
) -> Result<JsRuntime> {
    new_runtime(startup_snapshot, policy, max_heap_bytes, module_registry)
}

/// Restores a fresh isolate directly from a warm per-worker post-init
/// [`dd_v8::WorkerHeapSnapshot`], skipping worker module evaluation and
/// deployment config installation. Returns `Ok(None)` if the warm snapshot was
/// evicted so the caller can fall back to standard bootstrap + module load.
pub fn new_runtime_from_worker_snapshot(
    startup_snapshot: &'static [u8],
    worker_snapshot: &dd_v8::WorkerHeapSnapshot,
    policy: IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: ModuleRegistry,
) -> Result<Option<JsRuntime>> {
    let Some(mut runtime) = JsRuntime::from_worker_snapshot(
        RuntimeOptions {
            ops: runtime_ops(),
            module_loader: Some(Rc::new(RuntimeModuleLoader {
                module_registry: module_registry.clone(),
            })),
            startup_snapshot: Some(startup_snapshot),
            max_heap_bytes,
            max_op_argument_bytes: policy.max_op_argument_bytes,
            max_call_stack_depth: Some(policy.max_call_stack_depth),
            ext_scripts: &[],
        },
        worker_snapshot,
    )
    .map_err(runtime_error)?
    else {
        return Ok(None);
    };
    {
        let op_state = runtime.op_state();
        let mut op_state = op_state.borrow_mut();
        op_state.put(module_registry);
        if let Some(worker) = worker_snapshot.precompiled_worker() {
            op_state.put(worker);
        }
    }
    runtime.set_allow_code_generation(policy.allow_code_generation);
    cache_runtime_entrypoints(&mut runtime, !policy.expose_internals)?;
    sync_isolate_clock(&mut runtime)?;
    Ok(Some(runtime))
}

/// Captures a reusable post-init [`dd_v8::WorkerHeapSnapshot`] if top-level
/// module initialization was deterministic and left no native host handles or
/// pending async I/O.
pub fn try_capture_worker_snapshot(
    runtime: &mut JsRuntime,
    policy: IsolatePolicy,
) -> Option<dd_v8::WorkerHeapSnapshot> {
    if policy.unscoped_fetch || policy.expose_internals || runtime.pending_io_count() > 0 {
        return None;
    }
    let clean = {
        let op_state = runtime.op_state();
        let op_state = op_state.borrow();
        !op_state
            .try_borrow::<crate::ops::WorkerSnapshotTaint>()
            .is_some_and(|taint| taint.0)
            && !op_state.has::<crate::web::CryptoKeys>()
            && !op_state.has::<crate::web::BlobStore>()
            && !op_state.has::<crate::web::Decoders>()
            && !op_state.has::<crate::web::StreamBuffers>()
            && !op_state.has::<crate::ops::PreparedFetches>()
            && !op_state.has::<crate::ops::Uploads>()
            && !op_state.has::<crate::ops::HttpResponseBodies>()
    };
    if !clean {
        return None;
    }
    runtime.capture_worker_snapshot().ok().flatten()
}

/// Clears cached JS runtime entrypoints from `OpState` before hibernating so no
/// stale `JsValue` handle outlives the dropped Wasm `Store`.
pub fn clear_runtime_entrypoints(runtime: &mut JsRuntime) {
    let op_state = runtime.op_state();
    let _ = op_state.borrow_mut().try_take::<RuntimeEntrypoints>();
}

/// Restores a hibernated worker isolate from portable `dd_v8` hibernation bytes
/// (`DDHB0001`), re-caching `dd`'s runtime entrypoints and syncing the isolate
/// clock to the current host time boundary.
#[cfg(test)]
pub fn wake_runtime_from_hibernation(
    startup_snapshot: &'static [u8],
    policy: IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: ModuleRegistry,
    bytes: &[u8],
) -> Result<dd_v8::WokenRuntime> {
    let mut woken = JsRuntime::wake(
        RuntimeOptions {
            ops: runtime_ops(),
            module_loader: Some(Rc::new(RuntimeModuleLoader {
                module_registry: module_registry.clone(),
            })),
            startup_snapshot: Some(startup_snapshot),
            max_heap_bytes,
            max_op_argument_bytes: policy.max_op_argument_bytes,
            max_call_stack_depth: Some(policy.max_call_stack_depth),
            ext_scripts: &[],
        },
        bytes,
    )
    .map_err(runtime_error)?;
    woken.runtime.op_state().borrow_mut().put(module_registry);
    woken
        .runtime
        .set_allow_code_generation(policy.allow_code_generation);
    cache_runtime_entrypoints(&mut woken.runtime, !policy.expose_internals)?;
    sync_isolate_clock(&mut woken.runtime)?;
    if policy.unscoped_fetch {
        woken
            .runtime
            .op_state()
            .borrow_mut()
            .put(crate::ops::UnscopedFetch);
    }
    Ok(woken)
}

/// Like [`wake_runtime_from_hibernation`], reusing the existing host `OpState`
/// so all host resource tables and concurrently in-flight `DetachedPendingOp`
/// futures stay bound to the same live `OpState` across sleep/wake cycles.
pub fn wake_runtime_from_hibernation_with_op_state(
    startup_snapshot: &'static [u8],
    policy: IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: ModuleRegistry,
    bytes: &[u8],
    op_state: Rc<std::cell::RefCell<dd_v8::OpState>>,
) -> Result<dd_v8::WokenRuntime> {
    let worker = op_state
        .borrow()
        .try_borrow::<std::sync::Arc<dd_v8::CompiledPrecompiledWorker>>()
        .cloned();
    let mut woken = JsRuntime::wake_with_op_state(
        RuntimeOptions {
            ops: runtime_ops(),
            module_loader: Some(Rc::new(RuntimeModuleLoader { module_registry })),
            startup_snapshot: Some(startup_snapshot),
            max_heap_bytes,
            max_op_argument_bytes: policy.max_op_argument_bytes,
            max_call_stack_depth: Some(policy.max_call_stack_depth),
            ext_scripts: &[],
        },
        bytes,
        op_state,
    )
    .map_err(runtime_error)?;
    if let Some(worker) = worker {
        woken
            .runtime
            .install_precompiled_worker(&worker)
            .map_err(runtime_error)?;
    }
    woken
        .runtime
        .set_allow_code_generation(policy.allow_code_generation);
    cache_runtime_entrypoints(&mut woken.runtime, !policy.expose_internals)?;
    sync_isolate_clock(&mut woken.runtime)?;
    Ok(woken)
}

/// Transfers live host-side I/O handle tables (such as in-flight HTTP response
/// bodies and active request contexts) from a hibernated isolate's `OpState`
/// into a freshly woken isolate's `OpState`.
#[allow(dead_code)]
pub fn transfer_hibernated_host_state(
    from: &Rc<std::cell::RefCell<dd_v8::OpState>>,
    to: &Rc<std::cell::RefCell<dd_v8::OpState>>,
) {
    fn move_if_present<T: 'static>(src: &mut dd_v8::OpState, dst: &mut dd_v8::OpState) {
        if let Some(value) = src.try_take::<T>() {
            dst.put(value);
        }
    }
    let mut src = from.borrow_mut();
    let mut dst = to.borrow_mut();
    move_if_present::<crate::web::StreamBuffers>(&mut src, &mut dst);
    move_if_present::<crate::web::CryptoKeys>(&mut src, &mut dst);
    move_if_present::<crate::web::BlobStore>(&mut src, &mut dst);
    move_if_present::<crate::web::Decoders>(&mut src, &mut dst);
    move_if_present::<crate::ops::Uploads>(&mut src, &mut dst);
    move_if_present::<crate::ops::PreparedFetches>(&mut src, &mut dst);
    move_if_present::<crate::ops::HttpResponseBodies>(&mut src, &mut dst);
    move_if_present::<crate::ops::HttpPreparedBodies>(&mut src, &mut dst);
    move_if_present::<crate::ops::HttpPreparedHeaders>(&mut src, &mut dst);
    move_if_present::<crate::ops::PreparedCacheHits>(&mut src, &mut dst);
    move_if_present::<crate::ops::FrozenClockBoundary>(&mut src, &mut dst);
    move_if_present::<crate::ops::RequestInvocationHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::WorkerDeploymentHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::RequestBodyStreams>(&mut src, &mut dst);
    move_if_present::<crate::ops::ActiveRequestContextHandles>(&mut src, &mut dst);
    move_if_present::<crate::service::direct::DirectRequestReplies>(&mut src, &mut dst);
    move_if_present::<crate::ops::RequestExecutionContext>(&mut src, &mut dst);
    move_if_present::<std::sync::Arc<crate::ops::IsolateByteBudget>>(&mut src, &mut dst);
    move_if_present::<crate::ops::RequestSecretContexts>(&mut src, &mut dst);
    move_if_present::<crate::ops::RuntimeExecutionLimits>(&mut src, &mut dst);
    move_if_present::<crate::ops::IsolateEventSender>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryRequestScopes>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryCommandHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryByteHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryBatchHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryReadHandles>(&mut src, &mut dst);
    move_if_present::<crate::ops::ActiveFastMemoryRead>(&mut src, &mut dst);
    move_if_present::<crate::ops::MemoryHandlesTouched>(&mut src, &mut dst);
    move_if_present::<crate::ops::ServiceFetchAborts>(&mut src, &mut dst);
    move_if_present::<crate::ops::SharedEgressPool>(&mut src, &mut dst);
    move_if_present::<crate::ops::UnscopedFetch>(&mut src, &mut dst);
}

async fn load_worker(runtime: &mut JsRuntime, source: &str) -> Result<()> {
    let module_id = runtime
        .load_side_module(WORKER_SPECIFIER, Some(source.to_string()))
        .map_err(runtime_error)?;
    evaluate_and_install_worker(runtime, module_id).await
}

async fn evaluate_and_install_worker(runtime: &mut JsRuntime, module_id: ModuleId) -> Result<()> {
    let probe_active = runtime
        .op_state()
        .borrow()
        .has::<crate::ops::WorkerSnapshotTaint>();
    if probe_active {
        let begin = cached_entrypoint(runtime, |entrypoints| entrypoints.begin_init_probe.clone());
        let _ = runtime.call_function(&begin, &[]);
    }

    let result = async {
        evaluate_module(runtime, module_id).await?;
        let namespace = runtime.module_namespace(module_id).map_err(runtime_error)?;
        let install = cached_entrypoint(runtime, |entrypoints| entrypoints.install_worker.clone());
        let proof = runtime.take_module_fetch_projection_source(module_id);
        let proof = proof
            .as_deref()
            .and_then(|text| runtime.string_value(text).ok());
        match proof {
            Some(proof) => runtime.call_function(&install, &[namespace, proof]),
            None => runtime.call_function(&install, &[namespace]),
        }
        .map_err(runtime_error)?;
        Ok(())
    }
    .await;

    if probe_active {
        let end = cached_entrypoint(runtime, |entrypoints| entrypoints.end_init_probe.clone());
        let tainted = runtime
            .call_function(&end, &[])
            .ok()
            .and_then(|value| runtime.value_to_string(&value).ok())
            .is_none_or(|flag| flag != "0");
        if tainted {
            crate::ops::mark_worker_snapshot_tainted(&mut runtime.op_state().borrow_mut());
        }
    }

    result
}

pub async fn load_worker_source(runtime: &mut JsRuntime, source: &WorkerSource) -> Result<()> {
    if let WorkerSource::PrecompiledWorker(bytes) = source {
        let worker = dd_v8::prepare_precompiled_worker(bytes).map_err(runtime_error)?;
        let id = runtime
            .load_precompiled_worker_module(&worker)
            .map_err(runtime_error)?;
        evaluate_and_install_worker(runtime, id).await?;
        runtime.op_state().borrow_mut().put(worker);
        return Ok(());
    }
    let module_registry = runtime
        .op_state()
        .borrow()
        .borrow::<ModuleRegistry>()
        .clone();
    let source_text = worker_source_text(source, &module_registry)?;
    // Synchronous in-memory AOT precompilation pays off for small raw-source
    // production workers (e.g. <= 64 KiB) that scale across multiple isolates,
    // while large dev/framework bundles (e.g. 394 KiB Effect.ts in
    // `dd_dev_runtime` or multi-module raw uploads) should start immediately
    // via `load_worker` instead of blocking deploy on full AOT compilation.
    #[cfg(feature = "js-compiler")]
    let auto_precompile_eligible = {
        const AUTO_PRECOMPILE_MAX_SOURCE_BYTES: usize = 64 * 1024;
        let is_dev_runtime = runtime
            .op_state()
            .borrow()
            .has::<crate::ops::UnscopedFetch>();
        let total_source_bytes = match source {
            WorkerSource::Inline(code) => code.len(),
            WorkerSource::Module { graph_id, .. } => module_registry.graph_total_bytes(graph_id),
            WorkerSource::Wasm(_) | WorkerSource::PrecompiledWorker(_) => usize::MAX,
        };
        !runtime.has_inspector()
            && !is_dev_runtime
            && total_source_bytes <= AUTO_PRECOMPILE_MAX_SOURCE_BYTES
    };
    #[cfg(feature = "js-compiler")]
    if auto_precompile_eligible {
        use sha2::{Digest, Sha256};

        let mut hasher = Sha256::new();
        match source {
            WorkerSource::Inline(code) => {
                hasher.update(b"dd-source-inline-v1\0");
                hasher.update(code.as_bytes());
            }
            WorkerSource::Module {
                graph_id,
                entrypoint,
            } => {
                hasher.update(b"dd-source-module-v1\0");
                hasher.update(graph_id.as_bytes());
                hasher.update([0]);
                hasher.update(entrypoint.as_bytes());
            }
            WorkerSource::Wasm(_) | WorkerSource::PrecompiledWorker(_) => {}
        }
        let cache_key: [u8; 32] = hasher.finalize().into();
        let loader = RuntimeModuleLoader {
            module_registry: module_registry.clone(),
        };
        if let Ok(worker) = dd_v8::prepare_precompiled_source_worker(
            cache_key,
            WORKER_SPECIFIER,
            source_text.as_ref(),
            &loader,
        ) {
            let id = runtime
                .load_precompiled_worker_module(&worker)
                .map_err(runtime_error)?;
            evaluate_and_install_worker(runtime, id).await?;
            runtime.op_state().borrow_mut().put(worker);
            return Ok(());
        }
    }
    load_worker(runtime, source_text.as_ref()).await
}

/// The functions on the runtime's internals (`__bootstrap.dd`) the host calls.
struct RuntimeEntrypoints {
    install_worker: JsValue,
    install_worker_deployment_handle: JsValue,
    execute_worker_handle: JsValue,
    execute_worker_direct: JsValue,
    execute_worker_packed: Option<HttpRequestEntry>,
    request_metadata: RequestMetadata,
    abort_worker_request_handle: JsValue,
    set_time: JsValue,
    begin_init_probe: JsValue,
    end_init_probe: JsValue,
}

type CachedRequestHeaders = (Vec<(String, String)>, Option<JsValue>);

const REQUEST_METADATA_URL_SLOTS: usize = 4;

/// Only immutable string values are shared. Every dispatch constructs its own
/// branded Request and mutable Headers. Both roots belong to these entrypoints
/// and are dropped before the Store can hibernate.
#[derive(Default)]
struct RequestMetadata {
    urls: Vec<(String, Option<JsValue>)>,
    headers: Option<CachedRequestHeaders>,
}

impl RequestMetadata {
    fn find_url(&self, url: &str) -> Option<&Option<JsValue>> {
        self.urls
            .iter()
            .find(|(key, _)| key == url)
            .map(|(_, value)| value)
    }

    fn record_url(&mut self, url: String, guest: Option<JsValue>) {
        if let Some(pos) = self.urls.iter().position(|(key, _)| key == &url) {
            self.urls[pos].1 = guest;
            if pos != 0 {
                let entry = self.urls.remove(pos);
                self.urls.insert(0, entry);
            }
            return;
        }
        if self.urls.len() >= REQUEST_METADATA_URL_SLOTS {
            self.urls.pop();
        }
        self.urls.insert(0, (url, guest));
    }
}

fn reusable_headers(headers: &Vec<(String, String)>) -> bool {
    !headers.is_empty()
        && headers.capacity() <= 8
        && headers.iter().all(|(name, value)| {
            value.capacity() <= 256
                && name.capacity() <= 32
                && matches!(
                    name.as_str(),
                    "host"
                        | "accept"
                        | "accept-encoding"
                        | "accept-language"
                        | "content-type"
                        | "user-agent"
                )
        })
}

pub fn install_worker_deployment_config(
    runtime: &mut JsRuntime,
    payload: WorkerDeploymentPayload,
) -> Result<()> {
    let deployment_handle = {
        let op_state = runtime.op_state();
        let mut op_state = op_state.borrow_mut();
        register_worker_deployment_config(&mut op_state, payload)
    };

    match call_cached_u32_function(
        runtime,
        "installWorkerDeploymentHandle",
        deployment_handle,
        |entrypoints| entrypoints.install_worker_deployment_handle.clone(),
    ) {
        Ok(()) => Ok(()),
        Err(error) => {
            let op_state = runtime.op_state();
            let mut op_state = op_state.borrow_mut();
            clear_worker_deployment_config(&mut op_state, deployment_handle);
            Err(error)
        }
    }
}

fn cache_runtime_entrypoints(runtime: &mut JsRuntime, allow_packed: bool) -> Result<()> {
    let internals = runtime
        .internals()
        .ok_or_else(|| PlatformError::runtime("the bootstrap snapshot has no runtime internals"))?;
    let dd = runtime
        .get_property(&internals, "dd")
        .map_err(|_| PlatformError::runtime("the runtime internals have no dd object"))?;
    if dd.is_undefined() {
        return Err(PlatformError::runtime(
            "the runtime internals have no dd object",
        ));
    }
    let execute_worker_packed = if allow_packed {
        let callable = runtime
            .get_property(&dd, "executeWorkerPacked")
            .map_err(runtime_error)?;
        if callable.is_undefined() {
            None
        } else {
            runtime
                .prepare_http_request_entry(&callable)
                .map_err(runtime_error)?
        }
    } else {
        None
    };
    if execute_worker_packed.is_none() {
        let configure_text = internal_function(runtime, &dd, "configurePackedDefaultText")?;
        runtime
            .call_function_with_host_arguments(
                &configure_text,
                &[dd_v8::HostArgument::Boolean(false)],
            )
            .map_err(runtime_error)?;
    }
    let entrypoints = RuntimeEntrypoints {
        install_worker: internal_function(runtime, &dd, "installWorker")?,
        install_worker_deployment_handle: internal_function(
            runtime,
            &dd,
            "installWorkerDeploymentHandle",
        )?,
        execute_worker_handle: internal_function(runtime, &dd, "executeWorkerHandle")?,
        execute_worker_direct: internal_function(runtime, &dd, "executeWorkerDirect")?,
        execute_worker_packed,
        request_metadata: RequestMetadata::default(),
        abort_worker_request_handle: internal_function(runtime, &dd, "abortWorkerRequestHandle")?,
        set_time: internal_function(runtime, &dd, "setTime")?,
        begin_init_probe: internal_function(runtime, &dd, "beginInitProbe")?,
        end_init_probe: internal_function(runtime, &dd, "endInitProbe")?,
    };
    let op_state = runtime.op_state();
    op_state.borrow_mut().put(entrypoints);
    Ok(())
}

pub struct WorkerDispatchRequest<'a> {
    pub request_id: &'a str,
    pub request_context_handle: u32,
    pub completion_handle: u32,
    pub memory_request_scope_handle: u32,
    pub request_body_stream_handle: u32,
    pub stream_response: bool,
    pub memory_call: Option<&'a MemoryExecutionCall>,
    pub dispatched_at: Option<std::time::Instant>,
    pub request: WorkerInvocation,
}

fn direct_method_code(method: &str) -> Option<u32> {
    match method {
        "GET" => Some(0),
        "POST" => Some(1),
        "HEAD" => Some(2),
        "PUT" => Some(3),
        "DELETE" => Some(4),
        "PATCH" => Some(5),
        "OPTIONS" => Some(6),
        _ => None,
    }
}

pub fn dispatch_worker_request(
    runtime: &mut JsRuntime,
    dispatch: WorkerDispatchRequest<'_>,
) -> Result<()> {
    let WorkerDispatchRequest {
        request_id,
        request_context_handle,
        completion_handle,
        memory_request_scope_handle,
        request_body_stream_handle,
        stream_response,
        memory_call,
        dispatched_at,
        mut request,
    } = dispatch;

    let cache_bypass_stale = request.headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("x-dd-cache-bypass-stale")
            && (value == "1"
                || value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("yes"))
    });
    let mut guest_url = None;
    let mut guest_headers = None;
    let mut seen_url = false;
    let mut seen_headers = false;
    let mut remember_url = false;
    let op_state = runtime.op_state();
    const MAX_DIRECT_BUFFERED_BODY_BYTES: usize = 64 * 1024;
    const MAX_PACKED_BODY_HANDLE: u32 = (1u32 << 29) - 1;
    let can_direct_dispatch = memory_call.is_none()
        && (request.body.is_empty()
            || (request_body_stream_handle == 0
                && request.body.len() <= MAX_DIRECT_BUFFERED_BODY_BYTES));
    let cache_enabled = can_direct_dispatch;
    if cache_enabled {
        let state = op_state.borrow();
        let cache = &state.borrow::<RuntimeEntrypoints>().request_metadata;
        if let Some(value) = cache.find_url(&request.url) {
            seen_url = true;
            guest_url = value.clone();
        }
        if let Some((_, value)) = cache
            .headers
            .as_ref()
            .filter(|(key, _)| key == &request.headers)
        {
            seen_headers = true;
            guest_headers = value.clone();
        }
    }
    // URL entries are only retained after HTTP(S) normalization.
    let mut http_url = seen_url;
    if memory_call.is_none() {
        if !seen_url {
            if let Some(parts) = crate::web::scan_canonical_http_url_fast(&request.url) {
                http_url = true;
                remember_url = cache_enabled
                    && request.url.len() <= 512
                    && parts.p3 == parts.p4
                    && parts.p4 == request.url.len()
                    && request.url.capacity() <= 1024;
            } else {
                let url = Url::parse(&request.url).map_err(|_| {
                    PlatformError::runtime(format!("Invalid URL: '{}'", request.url))
                })?;
                http_url = matches!(url.scheme(), "http" | "https");
                remember_url = cache_enabled
                    && url.as_str().len() <= 512
                    && http_url
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none();
                request.url = url.into();
                remember_url &= request.url.capacity() <= 1024;
            }
        }
        if !seen_headers {
            crate::web::normalize_headers(&mut request.headers)
                .map_err(|error| PlatformError::runtime(error.to_string()))?;
        }
    }

    const MAX_INLINE_PACKED_REQUEST_TEXT_BYTES: usize = 16 * 1024;
    let mut packed_body_handle = 0u32;
    let mut packed_body_text: Option<String> = None;
    if can_direct_dispatch && !request.body.is_empty() {
        if request.body.len() <= MAX_INLINE_PACKED_REQUEST_TEXT_BYTES
            && !request.body.starts_with(&[0xEF, 0xBB, 0xBF])
            && std::str::from_utf8(&request.body).is_ok()
        {
            packed_body_text =
                Some(String::from_utf8(mem::take(&mut request.body)).expect("validated utf-8"));
        } else {
            let mut state = op_state.borrow_mut();
            let handle = state
                .borrow_mut::<crate::ops::HttpPreparedBodies>()
                .try_insert_owned(mem::take(&mut request.body))
                .map_err(|error| PlatformError::runtime(error.to_string()))?;
            if handle <= MAX_PACKED_BODY_HANDLE {
                packed_body_handle = handle;
            } else if let Some(bytes) = state
                .borrow_mut::<crate::ops::HttpPreparedBodies>()
                .take(handle)
            {
                request.body = Vec::from(bytes);
            }
        }
    }

    if can_direct_dispatch && request.body.is_empty() {
        use dd_v8::HostArgument::{Null, Number, String as Text};

        let cleanup_packed_body = |op_state: &Rc<std::cell::RefCell<dd_v8::OpState>>,
                                   handle: u32| {
            if handle > 0 {
                op_state
                    .borrow_mut()
                    .borrow_mut::<crate::ops::HttpPreparedBodies>()
                    .take(handle);
            }
        };

        let method_code = direct_method_code(&request.method);
        let (response_limit, request_limit, direct, packed) = {
            let state = op_state.borrow();
            let limits = state.borrow::<crate::ops::RuntimeExecutionLimits>();
            let entrypoints = state.borrow::<RuntimeEntrypoints>();
            let packed = if http_url
                && request_body_stream_handle == 0
                && memory_request_scope_handle == 0
                && method_code.is_some()
            {
                entrypoints.execute_worker_packed.clone()
            } else {
                None
            };
            (
                limits.max_response_body_bytes,
                limits.max_request_body_bytes,
                entrypoints.execute_worker_direct.clone(),
                packed,
            )
        };
        let time = match dispatched_at {
            Some(now) => crate::ops::current_time_boundary_at(now),
            None => crate::ops::current_time_boundary(),
        };
        let project_request_url = http_url
            && request_body_stream_handle == 0
            && packed_body_handle == 0
            && packed_body_text.is_none()
            && matches!(method_code, Some(0 | 2));
        let packed_flags = u32::from(stream_response)
            | (u32::from(cache_bypass_stale) << 1)
            | (u32::from(project_request_url) << 2);
        let mut flags = packed_flags | (packed_body_handle << 3);
        let headers = match (guest_headers.is_none() && !request.headers.is_empty())
            .then(|| serde_json::to_string(&request.headers))
            .transpose()
            .map_err(runtime_error)
        {
            Ok(headers) => headers,
            Err(error) => {
                cleanup_packed_body(&op_state, packed_body_handle);
                return Err(error);
            }
        };
        let promote_url = seen_url && guest_url.is_none();
        let promote_headers = seen_headers && guest_headers.is_none();
        let remember_headers = !seen_headers && cache_enabled && reusable_headers(&request.headers);
        if promote_url {
            match runtime.string_value(&request.url).map_err(runtime_error) {
                Ok(value) => guest_url = Some(value),
                Err(error) => {
                    cleanup_packed_body(&op_state, packed_body_handle);
                    return Err(error);
                }
            }
        }
        if promote_headers {
            match runtime
                .string_value(headers.as_deref().expect("nonempty encoded headers"))
                .map_err(runtime_error)
            {
                Ok(value) => guest_headers = Some(value),
                Err(error) => {
                    cleanup_packed_body(&op_state, packed_body_handle);
                    return Err(error);
                }
            }
        }
        let url_argument = match &guest_url {
            Some(value) => match value.as_host_argument().map_err(runtime_error) {
                Ok(arg) => arg,
                Err(error) => {
                    cleanup_packed_body(&op_state, packed_body_handle);
                    return Err(error);
                }
            },
            None => Text(request.url.as_str()),
        };
        let headers_argument = match &guest_headers {
            Some(value) => match value.as_host_argument().map_err(runtime_error) {
                Ok(arg) => arg,
                Err(error) => {
                    cleanup_packed_body(&op_state, packed_body_handle);
                    return Err(error);
                }
            },
            None => headers.as_deref().map_or(Null, Text),
        };
        let input_request_id = (!request.request_id.is_empty() && request.request_id != request_id)
            .then_some(request.request_id.as_str());
        let used_packed = match (
            packed.as_ref(),
            method_code,
            u32::try_from(response_limit),
            u32::try_from(request_limit),
        ) {
            (
                Some(entry),
                Some(method_code),
                Ok(max_response_body_bytes),
                Ok(max_request_body_bytes),
            ) => {
                let staged_pending = packed_body_text.is_some() || packed_body_handle > 0;
                if staged_pending {
                    let mut state = op_state.borrow_mut();
                    if !state.has::<crate::ops::PendingPackedRequestBody>() {
                        state.put(crate::ops::PendingPackedRequestBody::default());
                    }
                    let slot = state.borrow::<crate::ops::PendingPackedRequestBody>();
                    if let Some(text) = packed_body_text.take() {
                        slot.set_text(text);
                    } else if packed_body_handle > 0 {
                        slot.set_handle(packed_body_handle);
                    }
                }
                let call_result = runtime.try_call_http_request_entry(
                    entry,
                    HttpRequestArguments {
                        request_id,
                        url: url_argument,
                        input_request_id,
                        headers: headers_argument,
                        request_context_handle,
                        completion_handle,
                        max_response_body_bytes,
                        max_request_body_bytes,
                        flags: packed_flags,
                        method_code,
                        now_ms: time.now_ms as f64,
                        perf_ms: time.perf_ms,
                    },
                );
                let leftover = if staged_pending {
                    op_state
                        .borrow()
                        .try_borrow::<crate::ops::PendingPackedRequestBody>()
                        .map(|slot| slot.take_slot())
                        .unwrap_or_default()
                } else {
                    crate::ops::PendingPackedRequestBodySlot::Empty
                };
                match call_result {
                    Ok(true) => {
                        if let crate::ops::PendingPackedRequestBodySlot::Handle(handle) = leftover {
                            cleanup_packed_body(&op_state, handle);
                        }
                        true
                    }
                    Ok(false) => {
                        if let crate::ops::PendingPackedRequestBodySlot::Text(text) = leftover {
                            packed_body_text = Some(text);
                        }
                        false
                    }
                    Err(error) => {
                        if let crate::ops::PendingPackedRequestBodySlot::Handle(handle) = leftover {
                            cleanup_packed_body(&op_state, handle);
                        }
                        return Err(runtime_error(error));
                    }
                }
            }
            _ => false,
        };
        if !used_packed {
            if let Some(text) = packed_body_text.take() {
                let mut state = op_state.borrow_mut();
                let handle = state
                    .borrow_mut::<crate::ops::HttpPreparedBodies>()
                    .try_insert_owned(text.into_bytes())
                    .map_err(|error| PlatformError::runtime(error.to_string()))?;
                if handle > MAX_PACKED_BODY_HANDLE {
                    state
                        .borrow_mut::<crate::ops::HttpPreparedBodies>()
                        .take(handle);
                    return Err(PlatformError::runtime(
                        "prepared request body handle overflow",
                    ));
                }
                packed_body_handle = handle;
                flags = packed_flags | (packed_body_handle << 3);
            }
            if let Err(error) = runtime
                .call_function_with_host_arguments(
                    &direct,
                    &[
                        Text(request_id),
                        Number(f64::from(request_context_handle)),
                        Number(f64::from(completion_handle)),
                        Number(f64::from(memory_request_scope_handle)),
                        Number(f64::from(request_body_stream_handle)),
                        Number(f64::from(flags)),
                        Number(response_limit as f64),
                        Number(request_limit as f64),
                        Number(time.now_ms as f64),
                        Number(time.perf_ms),
                        Number(f64::from(method_code.unwrap_or(u32::MAX))),
                        url_argument,
                        input_request_id.map_or(Null, Text),
                        if method_code.is_some() {
                            Null
                        } else {
                            Text(request.method.as_str())
                        },
                        headers_argument,
                    ],
                )
                .map_err(runtime_error)
            {
                cleanup_packed_body(&op_state, packed_body_handle);
                return Err(error);
            }
        }
        // A first observation retains only the already-validated host data. A
        // repeated value earns a guest root; unique inputs use ordinary copying.
        let mut recycle_url = true;
        if remember_url || remember_headers || promote_url || promote_headers {
            let mut state = op_state.borrow_mut();
            let cache = &mut state.borrow_mut::<RuntimeEntrypoints>().request_metadata;
            if promote_url || remember_url {
                cache.record_url(mem::take(&mut request.url), guest_url);
                recycle_url = false;
            }
            if promote_headers || remember_headers {
                cache.headers = Some((mem::take(&mut request.headers), guest_headers));
            }
        }
        crate::service::local_execution::recycle_request_buffers(
            request.method,
            if recycle_url {
                request.url
            } else {
                String::new()
            },
            request.request_id,
            request.headers,
        );
        return Ok(());
    }

    let request_handle = {
        let op_state = runtime.op_state();
        let mut op_state = op_state.borrow_mut();
        let request_body_handle = op_state
            .borrow_mut::<crate::ops::HttpPreparedBodies>()
            .try_insert(mem::take(&mut request.body))
            .map_err(|error| PlatformError::runtime(error.to_string()))?;
        let request_headers_handle = op_state
            .borrow_mut::<crate::ops::HttpPreparedHeaders>()
            .insert(mem::take(&mut request.headers));
        let payload = WorkerRequestPayload {
            request_id: request_id.to_string(),
            request_context_handle,
            completion_handle,
            memory_request_scope_handle,
            memory_call: memory_call.cloned(),
            request_body_stream_handle,
            request_headers_handle,
            request_body_handle,
            stream_response,
            max_response_body_bytes: op_state
                .borrow::<crate::ops::RuntimeExecutionLimits>()
                .max_response_body_bytes,
            max_request_body_bytes: op_state
                .borrow::<crate::ops::RuntimeExecutionLimits>()
                .max_request_body_bytes,
            method: mem::take(&mut request.method),
            url: mem::take(&mut request.url),
            input_request_id: mem::take(&mut request.request_id),
            cache_bypass_stale,
        };
        register_request_invocation(&mut op_state, payload)
    };

    match call_cached_u32_function(
        runtime,
        "executeWorkerHandle",
        request_handle,
        |entrypoints| entrypoints.execute_worker_handle.clone(),
    ) {
        Ok(()) => Ok(()),
        Err(error) => {
            let op_state = runtime.op_state();
            let mut op_state = op_state.borrow_mut();
            clear_request_invocation(&mut op_state, request_handle);
            Err(error)
        }
    }
}

pub fn abort_worker_request_handle(
    runtime: &mut JsRuntime,
    request_context_handle: u32,
) -> Result<()> {
    call_cached_u32_function(
        runtime,
        "abortWorkerRequestHandle",
        request_context_handle,
        |entrypoints| entrypoints.abort_worker_request_handle.clone(),
    )
}

pub fn pump_event_loop_once(runtime: &mut JsRuntime, waker: &Waker) -> Result<()> {
    match runtime.try_pump_microtasks_local(waker) {
        Ok(true) => return Ok(()),
        Ok(false) => {}
        Err(error) => return Err(runtime_error(error)),
    }
    let mut cx = Context::from_waker(waker);
    match runtime.poll_event_loop(&mut cx) {
        Poll::Ready(Ok(())) | Poll::Pending => Ok(()),
        Poll::Ready(Err(error)) => Err(runtime_error(error)),
    }
}

fn new_runtime(
    startup_snapshot: &'static [u8],
    policy: IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: ModuleRegistry,
) -> Result<JsRuntime> {
    let mut runtime = JsRuntime::new(RuntimeOptions {
        ops: runtime_ops(),
        module_loader: Some(Rc::new(RuntimeModuleLoader {
            module_registry: module_registry.clone(),
        })),
        startup_snapshot: Some(startup_snapshot),
        max_heap_bytes,
        max_op_argument_bytes: policy.max_op_argument_bytes,
        max_call_stack_depth: Some(policy.max_call_stack_depth),
        ext_scripts: &[],
    })
    .map_err(runtime_error)?;
    runtime.op_state().borrow_mut().put(module_registry);
    runtime.set_allow_code_generation(policy.allow_code_generation);
    cache_runtime_entrypoints(&mut runtime, !policy.expose_internals)?;
    sync_isolate_clock(&mut runtime)?;
    if policy.unscoped_fetch {
        runtime
            .op_state()
            .borrow_mut()
            .put(crate::ops::UnscopedFetch);
        expose_global(
            &mut runtime,
            "<dd:unscoped-fetch>",
            "__dd_raw_host_fetch",
            "__bootstrap.dd.unscopedFetch",
        )?;
    }
    if policy.expose_internals {
        // Guest code can call the worker installer with arbitrary arguments
        // once the bootstrap object is exposed. Discard its proof authority.
        expose_global(
            &mut runtime,
            "<dd:internals>",
            "__dd_internals",
            "(__bootstrap.dd.disableRequestProjection?.(), __bootstrap)",
        )?;
    }
    Ok(runtime)
}

fn sync_isolate_clock(runtime: &mut JsRuntime) -> Result<()> {
    let boundary = crate::ops::current_time_boundary();
    let set_time = cached_entrypoint(runtime, |entrypoints| entrypoints.set_time.clone());
    runtime
        .call_function_f64_2(&set_time, boundary.now_ms as f64, boundary.perf_ms)
        .map_err(|e| PlatformError::runtime(format!("runtime entrypoint setTime threw: {e}")))?;
    Ok(())
}

fn expose_global(runtime: &mut JsRuntime, script: &str, name: &str, value: &str) -> Result<()> {
    let internals = runtime
        .internals()
        .ok_or_else(|| PlatformError::runtime("the bootstrap snapshot has no runtime internals"))?;
    let source = format!(
        "Object.defineProperty(globalThis, {name:?}, {{ value: {value}, configurable: true, writable: true }});"
    );
    runtime
        .execute_function(script, &source, &["__bootstrap"], &[internals])
        .map_err(runtime_error)?;
    Ok(())
}

fn call_cached_u32_function(
    runtime: &mut JsRuntime,
    name: &str,
    arg: u32,
    select: impl FnOnce(&RuntimeEntrypoints) -> JsValue,
) -> Result<()> {
    let function = cached_entrypoint(runtime, select);
    runtime
        .call_function_u32(&function, arg)
        .map_err(|e| PlatformError::runtime(format!("runtime entrypoint {name} threw: {e}")))?;
    Ok(())
}

fn cached_entrypoint(
    runtime: &mut JsRuntime,
    select: impl FnOnce(&RuntimeEntrypoints) -> JsValue,
) -> JsValue {
    let op_state = runtime.op_state();
    let op_state = op_state.borrow();
    select(op_state.borrow::<RuntimeEntrypoints>())
}

fn internal_function(runtime: &mut JsRuntime, dd: &JsValue, name: &str) -> Result<JsValue> {
    let value = runtime.get_property(dd, name).map_err(|_| {
        PlatformError::runtime(format!("runtime entrypoint {name} is not a function"))
    })?;
    if value.is_undefined() {
        return Err(PlatformError::runtime(format!(
            "runtime entrypoint {name} is not a function"
        )));
    }
    Ok(value)
}

async fn evaluate_module(runtime: &mut JsRuntime, module_id: ModuleId) -> Result<()> {
    runtime
        .evaluate_module(module_id)
        .await
        .map_err(runtime_error)?;
    poll_fn(|cx| match runtime.poll_event_loop(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => Poll::Ready(Ok(())),
    })
    .await
    .map_err(runtime_error)?;
    Ok(())
}

fn runtime_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::runtime(error.to_string())
}

#[cfg(all(test, feature = "js-compiler"))]
mod tests;

#[cfg(test)]
#[test]
fn precompiled_bootstrap_matches_runtime_bundle() {
    use crate::external_assets::{PRECOMPILED_BOOTSTRAP_SHA256, register_bootstrap_bundle};

    register_bootstrap_bundle().expect("register precompiled bootstrap");
    let source = record_bootstrap_runtime(Vec::new())
        .expect("record bootstrap")
        .snapshot_bundle_source()
        .expect("render bootstrap bundle source");
    assert_eq!(
        dd_v8::bundle_source_sha256(&source),
        *PRECOMPILED_BOOTSTRAP_SHA256,
        "build.rs precompiled bootstrap SHA-256 must match runtime bootstrap bundle"
    );
    assert!(dd_v8::has_precompiled_bundle(*PRECOMPILED_BOOTSTRAP_SHA256));
}
