//! Portable worker graphs with Scriptw NativeHost Wasm function templates.

use crate::Error;
use crate::modules::{
    CompiledPayload, MAX_FETCH_PROJECTION_SOURCE_BYTES, ModuleId, ModuleMap, ModuleRecord,
    ModuleType,
};
use crate::runtime::shared_engine;
use scriptw_engine::{DynamicFunctionKind, EmbeddedRuntime, PrecompiledDynamicFunction};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(feature = "js-compiler")]
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::{Arc, Condvar, LazyLock, Mutex};

/// Version marker for a precompiled worker deployment.
pub const PRECOMPILED_WORKER_MAGIC: &[u8; 8] = b"DDPW0001";
/// Maximum encoded size of a precompiled worker deployment.
pub const MAX_PRECOMPILED_WORKER_BYTES: usize = 32 * 1024 * 1024;

const MAX_DECODED_BYTES: usize = 64 * 1024 * 1024;
const MAX_MANIFEST_BYTES: usize = 2 * 1024 * 1024;
const MAX_MODULES: usize = 513; // 512 packaged modules (including the worker), plus the node shim.
const MAX_SPECIFIER_BYTES: usize = 8192;
const MAX_DEPENDENCIES: usize = 8192;
const MAX_CACHED_WORKERS: usize = 4096;
const MAX_CACHED_BYTES: usize = 128 * 1024 * 1024;
const FACTORY_PARAMS: [&str; 5] = [
    "__dd_imp",
    "__dd_exp",
    "__dd_exp_star",
    "__dd_meta",
    "__dd_dyn_import",
];

/// Exact method source proven by the worker projection analyzer. The guest
/// installer matches this against the installed method's Function source.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct WorkerFetchProjection(String);

// DDPW0001: magic, then a single zstd frame containing the little-endian u32
// manifest length, the UTF-8 JSON manifest, and each module's payload in order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PrecompiledWorkerBundle {
    entrypoint: String,
    modules: Vec<PrecompiledModuleEntry>,
    fetch_projection: Option<WorkerFetchProjection>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PrecompiledModuleEntry {
    specifier: String,
    module_type: ModuleType,
    deps: Vec<(String, ModuleType)>,
    compact_key: Option<String>,
    payload_bytes: usize,
}

/// Validated module graph with shared, native-compiled function templates.
pub struct CompiledPrecompiledWorker {
    pub(crate) modules: ModuleMap,
    pub(crate) entrypoint: ModuleId,
    pub(crate) functions: Vec<PrecompiledDynamicFunction>,
    pub(crate) sealed_graph: bool,
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Computes the deployment graph identity from normalized paths, protocol
/// kind tags and decoded source bytes. The identity is part of module URLs.
#[doc(hidden)]
pub fn server_module_graph_id<'a>(
    entries: impl IntoIterator<Item = (&'a str, u8, &'a [u8])>,
) -> String {
    let mut entries: Vec<_> = entries.into_iter().collect();
    entries.sort_unstable_by_key(|(path, _, _)| *path);
    let mut digest = Sha256::new();
    for (path, kind, code) in entries {
        digest.update((path.len() as u64).to_le_bytes());
        digest.update(path.as_bytes());
        digest.update([0, kind]);
        digest.update((code.len() as u64).to_le_bytes());
        digest.update(code);
        digest.update([0xff]);
    }
    hex_lower(&digest.finalize())
}

#[cfg(feature = "js-compiler")]
/// Compiles the entrypoint, its static dependencies, and the extra modules
/// that the deployed worker can reach through dynamic imports. The runtime
/// must use the same specifier resolution rules as the compiler's loader.
pub fn precompile_worker_bundle(
    entrypoint: &str,
    entrypoint_source: &str,
    loader: &dyn crate::ModuleLoader,
    extra_specifiers: &[(String, ModuleType)],
) -> Result<Vec<u8>, Error> {
    use crate::ModuleCode;
    use crate::modules::load_module_payload;
    use scriptw_engine::compile_precompiled_dynamic_function_wasm;

    if extra_specifiers.len() >= MAX_MODULES || entrypoint_source.len() > MAX_DECODED_BYTES {
        return Err(Error::new("precompiled worker input exceeds bundle limits"));
    }
    let root = (entrypoint.to_string(), ModuleType::JavaScript);
    let mut pending = VecDeque::new();
    let mut seen = HashSet::new();
    let mut enqueue = |entry: &(String, ModuleType), pending: &mut VecDeque<_>| {
        validate_specifier(&entry.0)?;
        if seen.insert(entry.clone()) {
            if seen.len() > MAX_MODULES {
                return Err(Error::new("too many precompiled worker modules"));
            }
            pending.push_back(entry.clone());
        }
        Ok(())
    };
    enqueue(&root, &mut pending)?;
    for extra in extra_specifiers {
        enqueue(extra, &mut pending)?;
    }

    let mut manifest = PrecompiledWorkerBundle {
        entrypoint: entrypoint.to_string(),
        modules: Vec::new(),
        fetch_projection: None,
    };
    let mut payloads = Vec::new();
    let mut dependency_count = 0;
    while let Some((name, module_type)) = pending.pop_front() {
        let is_entrypoint = manifest.modules.is_empty();
        let code = is_entrypoint.then(|| ModuleCode::String(entrypoint_source.to_string()));
        let (payload, parsed) = load_module_payload(loader, &name, module_type, code, None)?;
        let mut deps = Vec::new();
        if let Some(parsed) = parsed {
            dependency_count += parsed.requests.len();
            if dependency_count > MAX_DEPENDENCIES {
                return Err(Error::new("too many precompiled worker dependencies"));
            }
            for (specifier, kind) in &parsed.requests {
                let dependency = (loader.resolve(specifier, &name).map_err(Error::new)?, *kind);
                enqueue(&dependency, &mut pending)?;
                deps.push(dependency);
            }
            if is_entrypoint {
                manifest.fetch_projection = parsed
                    .fetch_projection_source
                    .as_deref()
                    .map(|source| WorkerFetchProjection(source.to_string()));
            }
        }

        let (compact_key, payload) = match (module_type, payload) {
            (ModuleType::JavaScript, CompiledPayload::String(body)) => {
                let mut digest = Sha256::new();
                digest.update(name.as_bytes());
                digest.update([0]);
                digest.update(body.as_bytes());
                let key = format!("ddpw#{}", hex_lower(&digest.finalize()));
                let mut arguments = ["", "", "", "", "", ""];
                arguments[..5].copy_from_slice(&FACTORY_PARAMS);
                let mut key_arguments = arguments;
                arguments[5] = &body;
                key_arguments[5] = &key;
                let template = compile_precompiled_dynamic_function_wasm(
                    DynamicFunctionKind::Async,
                    &arguments,
                    Some(&key_arguments),
                )
                .map_err(|error| Error::new(format!("precompile worker module {name}: {error}")))?;
                (Some(key), template)
            }
            (_, CompiledPayload::String(text)) => (None, text.as_bytes().to_vec()),
            (_, CompiledPayload::Bytes(bytes)) => (None, bytes),
        };
        if payloads.len().saturating_add(payload.len()) > MAX_DECODED_BYTES {
            return Err(Error::new(
                "precompiled worker payload exceeds decoded size limit",
            ));
        }
        manifest.modules.push(PrecompiledModuleEntry {
            specifier: name,
            module_type,
            deps,
            compact_key,
            payload_bytes: payload.len(),
        });
        payloads.extend_from_slice(&payload);
    }

    let json = serde_json::to_vec(&manifest).map_err(|error| Error::new(error.to_string()))?;
    if json.len() > MAX_MANIFEST_BYTES || 4 + json.len() + payloads.len() > MAX_DECODED_BYTES {
        return Err(Error::new(
            "precompiled worker manifest or payload exceeds size limit",
        ));
    }
    let mut frame = Vec::with_capacity(4 + json.len() + payloads.len());
    frame.extend_from_slice(&(json.len() as u32).to_le_bytes());
    frame.extend_from_slice(&json);
    frame.extend_from_slice(&payloads);
    let mut bundle = PRECOMPILED_WORKER_MAGIC.to_vec();
    zstd::stream::copy_encode(&frame[..], &mut bundle, 3)
        .map_err(|error| Error::new(format!("compress precompiled worker bundle: {error}")))?;
    if bundle.len() > MAX_PRECOMPILED_WORKER_BYTES {
        return Err(Error::new(
            "precompiled worker bundle exceeds encoded size limit",
        ));
    }
    Ok(bundle)
}

struct CachedWorkerEntry {
    seq: u64,
    cost: usize,
    worker: Arc<CompiledPrecompiledWorker>,
}

enum InflightState {
    Compiling,
    Ready(Result<Arc<CompiledPrecompiledWorker>, String>),
}

struct InflightCompile {
    state: Mutex<InflightState>,
    ready: Condvar,
}

impl InflightCompile {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InflightState::Compiling),
            ready: Condvar::new(),
        })
    }

    fn wait(&self) -> Result<Arc<CompiledPrecompiledWorker>, Error> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match &*guard {
                InflightState::Compiling => {
                    guard = self.ready.wait(guard).unwrap_or_else(|e| e.into_inner());
                }
                InflightState::Ready(Ok(worker)) => return Ok(Arc::clone(worker)),
                InflightState::Ready(Err(message)) => return Err(Error::new(message.clone())),
            }
        }
    }

    fn finish(&self, result: Result<Arc<CompiledPrecompiledWorker>, String>) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*guard, InflightState::Compiling) {
            *guard = InflightState::Ready(result);
            self.ready.notify_all();
        }
    }
}

#[derive(Default)]
struct PrecompiledWorkerCache {
    next_seq: u64,
    total_bytes: usize,
    entries: HashMap<[u8; 32], CachedWorkerEntry>,
    lru: BTreeMap<u64, [u8; 32]>,
    inflight: HashMap<[u8; 32], Arc<InflightCompile>>,
}

impl PrecompiledWorkerCache {
    fn touch_and_get(&mut self, digest: &[u8; 32]) -> Option<Arc<CompiledPrecompiledWorker>> {
        let entry = self.entries.get_mut(digest)?;
        self.lru.remove(&entry.seq);
        self.next_seq = self.next_seq.wrapping_add(1);
        entry.seq = self.next_seq;
        self.lru.insert(entry.seq, *digest);
        Some(Arc::clone(&entry.worker))
    }

    fn insert(&mut self, digest: [u8; 32], cost: usize, worker: Arc<CompiledPrecompiledWorker>) {
        if let Some(existing) = self.entries.remove(&digest) {
            self.lru.remove(&existing.seq);
            self.total_bytes = self.total_bytes.saturating_sub(existing.cost);
        }
        while (self.entries.len() >= MAX_CACHED_WORKERS
            || self.total_bytes.saturating_add(cost) > MAX_CACHED_BYTES)
            && let Some((oldest_seq, oldest_digest)) = self.lru.pop_first()
        {
            if let Some(evicted) = self.entries.remove(&oldest_digest) {
                debug_assert_eq!(evicted.seq, oldest_seq);
                self.total_bytes = self.total_bytes.saturating_sub(evicted.cost);
            }
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        let seq = self.next_seq;
        self.lru.insert(seq, digest);
        self.entries
            .insert(digest, CachedWorkerEntry { seq, cost, worker });
        self.total_bytes = self.total_bytes.saturating_add(cost);
    }
}

static CACHE: LazyLock<Mutex<PrecompiledWorkerCache>> =
    LazyLock::new(|| Mutex::new(PrecompiledWorkerCache::default()));

struct InflightGuard {
    digest: [u8; 32],
    inflight: Arc<InflightCompile>,
    finished: bool,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
            cache.inflight.remove(&self.digest);
            drop(cache);
            self.inflight
                .finish(Err("precompiled worker preparation aborted".to_string()));
        }
    }
}

/// Validates a portable bundle and prepares its Wasm for the shared native
/// engine. The bounded process cache shares the result across isolates,
/// releasing the cache lock during decompression and compilation with
/// per-digest single-flight deduplication.
pub fn prepare_precompiled_worker(bytes: &[u8]) -> Result<Arc<CompiledPrecompiledWorker>, Error> {
    let frame = bytes
        .strip_prefix(PRECOMPILED_WORKER_MAGIC)
        .ok_or_else(|| Error::new("invalid precompiled worker magic (expected DDPW0001)"))?;
    if bytes.len() > MAX_PRECOMPILED_WORKER_BYTES {
        return Err(Error::new(
            "precompiled worker bundle exceeds encoded size limit",
        ));
    }
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let inflight = {
        let mut cache = CACHE.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(worker) = cache.touch_and_get(&digest) {
            return Ok(worker);
        }
        if let Some(existing) = cache.inflight.get(&digest).cloned() {
            drop(cache);
            return existing.wait();
        }
        let handle = InflightCompile::new();
        cache.inflight.insert(digest, Arc::clone(&handle));
        handle
    };

    let mut guard = InflightGuard {
        digest,
        inflight: Arc::clone(&inflight),
        finished: false,
    };

    // Perform zstd decompression and native Wasm compilation outside the
    // global cache mutex so distinct workers compile in parallel.
    let compiled = (|| -> Result<(Arc<CompiledPrecompiledWorker>, usize), Error> {
        let mut decoder = zstd::stream::Decoder::new(frame)
            .map_err(|error| {
                Error::new(format!("invalid precompiled worker compression: {error}"))
            })?
            .single_frame();
        decoder
            .window_log_max(26)
            .map_err(|error| Error::new(error.to_string()))?;
        let mut decoded = Vec::new();
        decoder
            .by_ref()
            .take(MAX_DECODED_BYTES as u64 + 1)
            .read_to_end(&mut decoded)
            .map_err(|error| {
                Error::new(format!("decompress precompiled worker bundle: {error}"))
            })?;
        let remaining = decoder.finish();
        if decoded.len() > MAX_DECODED_BYTES
            || !remaining.buffer().is_empty()
            || !remaining.get_ref().is_empty()
        {
            return Err(Error::new(
                "precompiled worker frame exceeds size limit or has trailing data",
            ));
        }
        let cost = decoded.len();
        let worker = Arc::new(decode_worker(&decoded)?);
        Ok((worker, cost))
    })();

    let mut cache = CACHE.lock().unwrap_or_else(|error| error.into_inner());
    cache.inflight.remove(&digest);
    match compiled {
        Ok((worker, cost)) => {
            cache.insert(digest, cost, Arc::clone(&worker));
            drop(cache);
            guard.finished = true;
            inflight.finish(Ok(Arc::clone(&worker)));
            Ok(worker)
        }
        Err(error) => {
            drop(cache);
            guard.finished = true;
            inflight.finish(Err(error.to_string()));
            Err(error)
        }
    }
}

/// Compiles a plain JavaScript worker graph directly into shared native
/// `PrecompiledDynamicFunction` templates and caches it under `cache_key` in
/// the process-wide precompiled-worker cache. Subsequent isolate spawns,
/// scale-outs, and cold restarts reuse the compiled native code in O(1) without
/// re-parsing JS or re-running Cranelift codegen.
#[cfg(feature = "js-compiler")]
pub fn prepare_precompiled_source_worker(
    cache_key: [u8; 32],
    entrypoint: &str,
    entrypoint_source: &str,
    loader: &dyn crate::ModuleLoader,
) -> Result<Arc<CompiledPrecompiledWorker>, Error> {
    if entrypoint_source.len() > MAX_DECODED_BYTES {
        return Err(Error::new("source worker input exceeds size limit"));
    }
    let inflight = {
        let mut cache = CACHE.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(worker) = cache.touch_and_get(&cache_key) {
            return Ok(worker);
        }
        if let Some(existing) = cache.inflight.get(&cache_key).cloned() {
            drop(cache);
            return existing.wait();
        }
        let handle = InflightCompile::new();
        cache.inflight.insert(cache_key, Arc::clone(&handle));
        handle
    };

    let mut guard = InflightGuard {
        digest: cache_key,
        inflight: Arc::clone(&inflight),
        finished: false,
    };

    let compiled = compile_source_worker_in_memory(entrypoint, entrypoint_source, loader);

    let mut cache = CACHE.lock().unwrap_or_else(|error| error.into_inner());
    cache.inflight.remove(&cache_key);
    match compiled {
        Ok((worker, cost)) => {
            let worker = Arc::new(worker);
            cache.insert(cache_key, cost, Arc::clone(&worker));
            drop(cache);
            guard.finished = true;
            inflight.finish(Ok(Arc::clone(&worker)));
            Ok(worker)
        }
        Err(error) => {
            drop(cache);
            guard.finished = true;
            inflight.finish(Err(error.to_string()));
            Err(error)
        }
    }
}

#[cfg(feature = "js-compiler")]
fn compile_source_worker_in_memory(
    entrypoint: &str,
    entrypoint_source: &str,
    loader: &dyn crate::ModuleLoader,
) -> Result<(CompiledPrecompiledWorker, usize), Error> {
    use crate::ModuleCode;
    use crate::modules::load_module_payload;
    use scriptw_engine::compile_precompiled_dynamic_function_wasm;

    validate_specifier(entrypoint)?;
    let root = (entrypoint.to_string(), ModuleType::JavaScript);
    let mut pending = VecDeque::new();
    let mut seen = HashSet::new();
    seen.insert(root.clone());
    pending.push_back(root);

    struct RawModuleEntry {
        name: String,
        module_type: ModuleType,
        deps: Vec<(String, ModuleType)>,
        payload: CompiledPayload,
        fetch_projection_source: Option<Arc<str>>,
        template: Option<Vec<u8>>,
    }

    let mut entries: Vec<RawModuleEntry> = Vec::new();
    let mut dependency_count = 0usize;
    let mut total_bytes = 0usize;

    while let Some((name, module_type)) = pending.pop_front() {
        let is_entrypoint = entries.is_empty();
        let code = is_entrypoint.then(|| ModuleCode::String(entrypoint_source.to_string()));
        let (payload, parsed) = load_module_payload(loader, &name, module_type, code, None)?;
        let mut deps = Vec::new();
        let fetch_projection_source = parsed
            .as_ref()
            .and_then(|entry| entry.fetch_projection_source.clone());
        if let Some(parsed) = parsed {
            dependency_count += parsed.requests.len();
            if dependency_count > MAX_DEPENDENCIES {
                return Err(Error::new("too many worker module dependencies"));
            }
            for (specifier, kind) in &parsed.requests {
                let resolved = loader.resolve(specifier, &name).map_err(Error::new)?;
                validate_specifier(&resolved)?;
                let dependency = (resolved, *kind);
                if seen.insert(dependency.clone()) {
                    if seen.len() > MAX_MODULES {
                        return Err(Error::new("too many worker modules"));
                    }
                    pending.push_back(dependency.clone());
                }
                deps.push(dependency);
            }
        }

        let (compiled_payload, template, entry_bytes) = match (module_type, payload) {
            (ModuleType::JavaScript, CompiledPayload::String(body)) => {
                let mut digest = Sha256::new();
                digest.update(name.as_bytes());
                digest.update([0]);
                digest.update(body.as_bytes());
                let key = format!("ddpw#{}", hex_lower(&digest.finalize()));
                let mut arguments = ["", "", "", "", "", ""];
                arguments[..5].copy_from_slice(&FACTORY_PARAMS);
                let mut key_arguments = arguments;
                arguments[5] = &body;
                key_arguments[5] = &key;
                let template = compile_precompiled_dynamic_function_wasm(
                    DynamicFunctionKind::Async,
                    &arguments,
                    Some(&key_arguments),
                )
                .map_err(|error| Error::new(format!("precompile worker module {name}: {error}")))?;
                let bytes = template.len();
                (
                    CompiledPayload::String(Arc::from(key)),
                    Some(template),
                    bytes,
                )
            }
            (_, CompiledPayload::String(text)) => {
                let bytes = text.len();
                (CompiledPayload::String(text), None, bytes)
            }
            (_, CompiledPayload::Bytes(bytes)) => {
                let len = bytes.len();
                (CompiledPayload::Bytes(bytes), None, len)
            }
        };
        total_bytes = total_bytes.saturating_add(entry_bytes);
        if total_bytes > MAX_DECODED_BYTES {
            return Err(Error::new("compiled worker payload exceeds size limit"));
        }
        entries.push(RawModuleEntry {
            name,
            module_type,
            deps,
            payload: compiled_payload,
            fetch_projection_source,
            template,
        });
    }

    let mut modules = ModuleMap::default();
    for (id, entry) in entries.iter().enumerate() {
        modules
            .ids
            .insert((entry.name.clone(), entry.module_type), id);
    }
    let engine = shared_engine()?;
    let mut functions = Vec::new();
    for entry in entries {
        let dep_ids = entry
            .deps
            .iter()
            .map(|dep| {
                modules
                    .ids
                    .get(dep)
                    .copied()
                    .ok_or_else(|| Error::new(format!("missing worker module {}", dep.0)))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(template) = entry.template {
            let compiled = EmbeddedRuntime::precompile_dynamic_function_wasm(engine, &template)
                .map_err(|error| {
                    Error::new(format!(
                        "precompile native module template {}: {error}",
                        entry.name
                    ))
                })?;
            functions.push(compiled);
        }
        let id = modules.modules.len();
        modules.modules.push(ModuleRecord {
            id,
            name: entry.name,
            module_type: entry.module_type,
            is_main: false,
            payload: entry.payload,
            fetch_projection_source: entry.fetch_projection_source,
            dep_ids,
            registered_in_js: false,
        });
    }

    Ok((
        CompiledPrecompiledWorker {
            modules,
            entrypoint: 0,
            functions,
            sealed_graph: false,
        },
        total_bytes.max(1024),
    ))
}

fn decode_worker(mut bytes: &[u8]) -> Result<CompiledPrecompiledWorker, Error> {
    let manifest_size = take_u32(&mut bytes).ok_or_else(invalid_bundle)?;
    if manifest_size > MAX_MANIFEST_BYTES {
        return Err(invalid_bundle());
    }
    let manifest: PrecompiledWorkerBundle =
        serde_json::from_slice(take(&mut bytes, manifest_size).ok_or_else(invalid_bundle)?)
            .map_err(|error| Error::new(format!("invalid precompiled worker manifest: {error}")))?;
    validate_specifier(&manifest.entrypoint)?;
    if manifest.modules.is_empty()
        || manifest.modules.len() > MAX_MODULES
        || manifest.fetch_projection.as_ref().is_some_and(|proof| {
            proof.0.is_empty() || proof.0.len() > MAX_FETCH_PROJECTION_SOURCE_BYTES
        })
        || manifest
            .modules
            .iter()
            .map(|entry| entry.deps.len())
            .sum::<usize>()
            > MAX_DEPENDENCIES
    {
        return Err(invalid_bundle());
    }

    let mut modules = ModuleMap::default();
    for (id, entry) in manifest.modules.iter().enumerate() {
        validate_specifier(&entry.specifier)?;
        if modules
            .ids
            .insert((entry.specifier.clone(), entry.module_type), id)
            .is_some()
        {
            return Err(Error::new(format!(
                "duplicate precompiled worker module: {}",
                entry.specifier
            )));
        }
    }
    let entrypoint = *modules
        .ids
        .get(&(manifest.entrypoint, ModuleType::JavaScript))
        .ok_or_else(|| Error::new("precompiled worker entrypoint must be a JavaScript module"))?;
    let projection = manifest.fetch_projection.map(|proof| Arc::from(proof.0));
    let mut templates = Vec::new();
    let mut keys = HashSet::new();
    for (id, entry) in manifest.modules.into_iter().enumerate() {
        let payload = take(&mut bytes, entry.payload_bytes).ok_or_else(invalid_bundle)?;
        let dep_ids = entry
            .deps
            .iter()
            .map(|dependency| {
                modules.ids.get(dependency).copied().ok_or_else(|| {
                    Error::new(format!(
                        "precompiled worker module {} is missing dependency {}",
                        entry.specifier, dependency.0,
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let payload = match (entry.module_type, entry.compact_key) {
            (ModuleType::JavaScript, Some(key)) => {
                if !valid_template_key(payload, &key) || !keys.insert(key.clone()) {
                    return Err(Error::new(format!(
                        "invalid template key for {}",
                        entry.specifier
                    )));
                }
                templates.push((id, payload));
                CompiledPayload::String(Arc::from(key))
            }
            (ModuleType::Json | ModuleType::Text, None) if dep_ids.is_empty() => {
                CompiledPayload::String(Arc::from(
                    std::str::from_utf8(payload).map_err(|_| invalid_bundle())?,
                ))
            }
            (ModuleType::Bytes, None) if dep_ids.is_empty() => {
                CompiledPayload::Bytes(payload.to_vec())
            }
            _ => return Err(invalid_bundle()),
        };
        modules.modules.push(ModuleRecord {
            id,
            name: entry.specifier,
            module_type: entry.module_type,
            // Deployed workers are side modules, as in the raw-source loader.
            is_main: false,
            payload,
            fetch_projection_source: if id == entrypoint {
                projection.clone()
            } else {
                None
            },
            dep_ids,
            registered_in_js: false,
        });
    }
    if !bytes.is_empty() {
        return Err(invalid_bundle());
    }

    let engine = shared_engine()?;
    let functions = templates
        .into_iter()
        .map(|(id, template)| {
            EmbeddedRuntime::precompile_dynamic_function_wasm(engine, template).map_err(|error| {
                Error::new(format!(
                    "invalid precompiled template for {}: {error}",
                    modules.modules[id].name
                ))
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(CompiledPrecompiledWorker {
        modules,
        entrypoint,
        functions,
        sealed_graph: true,
    })
}

fn validate_specifier(specifier: &str) -> Result<(), Error> {
    if specifier.is_empty() || specifier.len() > MAX_SPECIFIER_BYTES || specifier.contains('\0') {
        return Err(Error::new("invalid precompiled worker module specifier"));
    }
    Ok(())
}

fn invalid_bundle() -> Error {
    Error::new("invalid precompiled worker bundle size or payload")
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
    let (value, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(value)
}

fn take_u32(bytes: &mut &[u8]) -> Option<usize> {
    Some(u32::from_le_bytes(take(bytes, 4)?.try_into().ok()?) as usize)
}

// Check the SCRWDF01 constructor lookup prefix before running the native
// compiler. Scriptw validates the full envelope, checksum, and Wasm.
fn valid_template_key(template: &[u8], key: &str) -> bool {
    let Some(hex) = key.strip_prefix("ddpw#") else {
        return false;
    };
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return false;
    }
    let Some(mut bytes) = template.strip_prefix(b"SCRWDF01") else {
        return false;
    };
    if take(&mut bytes, 64).is_none()
        || take(&mut bytes, 1) != Some(&[DynamicFunctionKind::Async.wire()])
        || take(&mut bytes, 32).is_none()
        || take_u32(&mut bytes) != Some(FACTORY_PARAMS.len() + 1)
    {
        return false;
    }
    FACTORY_PARAMS.into_iter().chain([key]).all(|arg| {
        take_u32(&mut bytes) == Some(arg.len())
            && take(&mut bytes, 2 * arg.len()).is_some_and(|utf16| {
                arg.encode_utf16()
                    .flat_map(u16::to_le_bytes)
                    .eq(utf16.iter().copied())
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "js-compiler")]
    #[tokio::test]
    async fn precompiled_fetch_retains_its_projection_witness() {
        let bytes = precompile_worker_bundle(
            "file:///worker.js",
            include_str!("../../../benchmarks/worker-http/worker.js"),
            &crate::NoModules,
            &[],
        )
        .expect("compile benchmark worker");
        let worker = prepare_precompiled_worker(&bytes).expect("prepare benchmark worker");
        let mut runtime = crate::JsRuntime::new(crate::RuntimeOptions::default()).expect("kernel");
        let id = runtime
            .load_precompiled_worker_module(&worker)
            .expect("load worker");
        runtime.evaluate_module(id).await.expect("evaluate worker");
        let namespace = runtime.module_namespace(id).unwrap();
        let exported = runtime.get_property(&namespace, "default").unwrap();
        let fetch = runtime.get_property(&exported, "fetch").unwrap();
        let method_source = runtime.value_to_string(&fetch).unwrap();
        let projection = runtime
            .take_module_fetch_projection_source(id)
            .expect("projection witness");
        assert_eq!(method_source, &*projection);
    }

    #[test]
    fn rejects_trailing_frames_and_oversized_manifest_before_aot() {
        let mut bytes = PRECOMPILED_WORKER_MAGIC.to_vec();
        let size = (MAX_MANIFEST_BYTES as u32 + 1).to_le_bytes();
        let frame = zstd::stream::encode_all(&size[..], 1).unwrap();
        bytes.extend_from_slice(&frame);
        assert!(
            prepare_precompiled_worker(&bytes)
                .err()
                .unwrap()
                .message()
                .contains("size or payload")
        );

        bytes.extend_from_slice(&frame);
        assert!(
            prepare_precompiled_worker(&bytes)
                .err()
                .unwrap()
                .message()
                .contains("trailing data")
        );
    }
}
