//! Native AOT WebAssembly engine for `dd_v8`, powered by `wtime-aot-host`.
//!
//! Serves two roles using one shared process-wide `wtime-aot-host` `Engine` and
//! SHA-256 compiled module cache (zero duplicate native code across isolates):
//!
//! 1. **JavaScript `WebAssembly` API (`WasmHostState`)**: exposes native x64/AArch64
//!    AOT execution for `WebAssembly.{validate, compile, instantiate, Module,
//!    Instance, Memory, compileStreaming, instantiateStreaming}`. Exported and imported
//!    memories support live JS buffer views and growth. Instances can hibernate once
//!    JS releases external memory views.
//! 2. **First-class pure-Wasm workers (`PureWasmModule` / `PureWasmInstance`)**:
//!    executes non-JS Rust/C/Zig/Goose `.wasm` workers directly on `dd` without
//!    `scriptw`, JS GC, or Web-API bootstrap overhead, with fault-based
//!    termination (`RuntimeHandle`) and zstd `StoreSnapshot` hibernation.

use crate::error::Error;
use crate::ops::OpError;
use crate::runtime::{RuntimeHandle, reclaim_process_allocator_pages, sha256_bytes};
use crate::serde_v8::{WireValue, decode_wire_args, encode_err_envelope, encode_ok_envelope};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use wasmtime::{
    Caller, Config, Engine, Extern, ExternType, Instance, Linker, Memory, Module, Mutability,
    OptLevel, SharedMemory, Store, StoreLimits, StoreLimitsBuilder, StoreSnapshot, Val, ValType,
};

const MAX_CACHED_GUEST_MODULES: usize = 256;
const MAX_GUEST_WASM_HANDLES: usize = 1024;
const DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES: usize = 256 * 1024 * 1024;
const MAX_PURE_WASM_FRAME_BYTES: usize = 64 * 1024 * 1024;
const PURE_WASM_HIBERNATION_MAGIC: &[u8; 8] = b"DDPW0001";
const PURE_WASM_HIBERNATION_VERSION_ZSTD: u32 = 1;
const MAX_PURE_WASM_DECOMPRESSED_BYTES: usize = 256 * 1024 * 1024;
const MAX_LOG_MESSAGE_BYTES: usize = 16 * 1024;

static GUEST_WASM_ENGINE: OnceLock<Result<Engine, String>> = OnceLock::new();
static GUEST_WASM_CACHE: LazyLock<Mutex<GuestWasmCache>> =
    LazyLock::new(|| Mutex::new(GuestWasmCache::default()));

fn guest_wasm_engine() -> Result<&'static Engine, Error> {
    crate::platform::init();
    GUEST_WASM_ENGINE
        .get_or_init(|| {
            let mut config = Config::new();
            config.cranelift_opt_level(OptLevel::Speed);
            config.wasm_memory_views(true);
            // Keep GC heap reservation minimal for linear-memory Wasm modules
            // while still allowing Wasm-GC modules to grow on demand.
            config.gc_heap_initial_size(64 * 1024);
            config.memory_reservation(1u64 << 32);
            config.memory_guard_size(32 << 20);
            crate::runtime::apply_wtime_compile_limits(&mut config).map_err(|e| e.to_string())?;
            Engine::new(&config).map_err(|e| format!("wtime guest wasm engine init failed: {e}"))
        })
        .as_ref()
        .map_err(|e| Error::new(e.clone()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GuestExportKind {
    Func,
    Table,
    Memory,
    Global,
    Tag,
}

impl GuestExportKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Func => "function",
            Self::Table => "table",
            Self::Memory => "memory",
            Self::Global => "global",
            Self::Tag => "tag",
        }
    }

    fn from_extern_type(ty: &ExternType) -> Self {
        match ty {
            ExternType::Func(_) => Self::Func,
            ExternType::Table(_) => Self::Table,
            ExternType::Memory(_) => Self::Memory,
            ExternType::Global(_) => Self::Global,
            ExternType::Tag(_) => Self::Tag,
        }
    }
}

struct CompiledGuestWasm {
    sha256: [u8; 32],
    wasm_bytes: Arc<[u8]>,
    module: Module,
    exports: Vec<(String, GuestExportKind)>,
}

#[derive(Default)]
struct GuestWasmCache {
    entries: HashMap<[u8; 32], Arc<CompiledGuestWasm>>,
    order: VecDeque<[u8; 32]>,
}

impl GuestWasmCache {
    fn get(&self, key: &[u8; 32]) -> Option<Arc<CompiledGuestWasm>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, compiled: Arc<CompiledGuestWasm>) {
        if self.entries.contains_key(&compiled.sha256) {
            return;
        }
        while self.entries.len() >= MAX_CACHED_GUEST_MODULES {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
        self.order.push_back(compiled.sha256);
        self.entries.insert(compiled.sha256, compiled);
    }
}

fn compile_cached_guest_wasm(bytes: &[u8]) -> Result<Arc<CompiledGuestWasm>, Error> {
    let key = sha256_bytes(bytes);
    if let Some(hit) = GUEST_WASM_CACHE
        .lock()
        .expect("guest wasm cache mutex poisoned")
        .get(&key)
    {
        return Ok(hit);
    }
    let engine = guest_wasm_engine()?;
    let module = Module::new(engine, bytes)
        .map_err(|e| Error::new(format!("WebAssembly AOT compile failed: {e}")))?;
    let exports = module
        .exports()
        .map(|exp| {
            (
                exp.name().to_string(),
                GuestExportKind::from_extern_type(&exp.ty()),
            )
        })
        .collect();
    let compiled = Arc::new(CompiledGuestWasm {
        sha256: key,
        wasm_bytes: Arc::from(bytes),
        module,
        exports,
    });
    GUEST_WASM_CACHE
        .lock()
        .expect("guest wasm cache mutex poisoned")
        .insert(Arc::clone(&compiled));
    Ok(compiled)
}

/// Pre-compiles a Wasm binary into the process-wide `wtime-aot-host` native
/// code cache and returns its SHA-256 digest.
///
/// Subsequent `new WebAssembly.Module(bytes)` calls or pure-Wasm worker boots
/// with the same bytes hit the shared read-only native code immediately.
pub fn precompile_wasm_module(bytes: &[u8]) -> Result<[u8; 32], Error> {
    let compiled = compile_cached_guest_wasm(bytes)?;
    Ok(compiled.sha256)
}

// =========================================================================
// JavaScript WebAssembly API Host Backing (AOT + StoreSnapshot Hibernation)
// =========================================================================

struct GuestStoreState {
    limits: StoreLimits,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct GuestInstancePlan {
    module: usize,
    realm: usize,
    // A failed start can have populated an imported resource before trapping.
    #[serde(default)]
    failed: bool,
    // An import can require a size reached by JS or by an earlier guest call.
    imports: Vec<(usize, u64)>,
}

struct GuestInstanceRec {
    plan: GuestInstancePlan,
    instance: Option<Instance>,
}

struct CreatedGuest {
    id: usize,
    // Pairs the module export index with its stable native memory ID.
    memories: Vec<(usize, usize)>,
}

type GuestExecution<'a> = (&'a AtomicBool, &'a Mutex<Option<wasmtime::InterruptHandle>>);

#[derive(Clone)]
enum GuestMemory {
    Private(Memory),
    Shared(SharedMemory),
}

impl GuestMemory {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Private(a), Self::Private(b)) => a == b,
            (Self::Shared(a), Self::Shared(b)) => a == b,
            _ => false,
        }
    }

    fn size(&self, store: &Store<GuestStoreState>) -> u64 {
        match self {
            Self::Private(m) => m.size(store),
            Self::Shared(m) => m.size(),
        }
    }

    fn grow(&self, store: &mut Store<GuestStoreState>, delta: u64) -> Result<u64, OpError> {
        let pages = self.size(store);
        if pages
            .checked_add(delta)
            .is_none_or(|n| n > (DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES / 65536) as u64)
        {
            return Err(OpError::range_error(
                "WebAssembly memory exceeds worker capacity",
            ));
        }
        match self {
            Self::Private(m) => m.grow(store, delta),
            Self::Shared(m) => m.grow_with_limit(delta, DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES),
        }
        .map_err(|e| OpError::range_error(format!("WebAssembly.Memory.grow failed: {e}")))
    }

    fn as_extern(&self) -> Extern {
        match self {
            Self::Private(m) => Extern::Memory(*m),
            Self::Shared(m) => Extern::SharedMemory(m.clone()),
        }
    }
}

pub(crate) struct WasmHostState {
    memory_budget: wasmtime::LinearMemoryBudget,
    modules: Vec<Arc<CompiledGuestWasm>>,
    stores: Vec<Store<GuestStoreState>>,
    instances: Vec<GuestInstanceRec>,
    memories: Vec<(usize, GuestMemory)>,
}

impl WasmHostState {
    pub(crate) fn new(max_heap_bytes: usize) -> Self {
        let limit = if max_heap_bytes == 0 {
            DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES
        } else {
            max_heap_bytes.min(DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES)
        };
        Self {
            memory_budget: wasmtime::LinearMemoryBudget::new(limit),
            modules: Vec::new(),
            stores: Vec::new(),
            instances: Vec::new(),
            memories: Vec::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.modules.is_empty() && self.stores.is_empty()
    }

    pub(crate) fn encode_snapshot(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
        out.extend_from_slice(&(self.modules.len() as u32).to_le_bytes());
        for compiled in &self.modules {
            out.extend_from_slice(&(compiled.wasm_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&compiled.wasm_bytes);
        }
        // Earlier payloads contain an instance count in this position. Each
        // Store now has one snapshot so re-exported memories retain identity.
        out.extend_from_slice(&u32::MAX.to_le_bytes());
        let plans: Vec<_> = self.instances.iter().map(|i| &i.plan).collect();
        let plan_bytes = serde_json::to_vec(&plans).map_err(|e| Error::new(e.to_string()))?;
        out.extend_from_slice(&(plan_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&plan_bytes);
        out.extend_from_slice(&(self.stores.len() as u32).to_le_bytes());
        for store in &mut self.stores {
            let snapshot = store
                .capture_snapshot::<wasmtime::Rooted<wasmtime::EqRef>>(&[])
                .map_err(|e| {
                    Error::new(format!("guest WebAssembly capture_snapshot failed: {e}"))
                })?;
            let bytes = snapshot.to_bytes();
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&bytes);
        }
        Ok(())
    }

    pub(crate) fn decode_snapshot(
        buf: &[u8],
        pos: &mut usize,
        max_heap_bytes: usize,
    ) -> Result<Self, Error> {
        let mut host = Self::new(max_heap_bytes);
        let modules = read_u32_err(buf, pos)? as usize;
        if modules > MAX_GUEST_WASM_HANDLES {
            return Err(Error::new("guest WebAssembly module limit exceeded"));
        }
        for _ in 0..modules {
            let len = read_u32_err(buf, pos)? as usize;
            host.modules
                .push(compile_cached_guest_wasm(read_exact_err(buf, pos, len)?)?);
        }
        let marker = read_u32_err(buf, pos)?;
        if marker == u32::MAX {
            let size = read_u32_err(buf, pos)? as usize;
            let plans: Vec<GuestInstancePlan> =
                serde_json::from_slice(read_exact_err(buf, pos, size)?).map_err(|e| {
                    Error::new(format!("invalid guest WebAssembly creation plan: {e}"))
                })?;
            let store_count = read_u32_err(buf, pos)? as usize;
            if store_count > buf.len().saturating_sub(*pos) / 4 {
                return Err(Error::new("invalid guest WebAssembly Store count"));
            }
            for plan in plans {
                host.instantiate(plan, None)
                    .map_err(|e| Error::new(e.to_string()))?;
            }
            if host.stores.len() != store_count {
                return Err(Error::new("guest WebAssembly Store topology mismatch"));
            }
            for store in &mut host.stores {
                restore_guest_store(store, buf, pos)?;
            }
        } else {
            // Old images captured a separate Store per instance.
            for realm in 0..marker as usize {
                let module = read_u32_err(buf, pos)? as usize;
                host.instantiate(
                    GuestInstancePlan {
                        module,
                        realm,
                        failed: false,
                        imports: Vec::new(),
                    },
                    None,
                )
                .map_err(|e| Error::new(e.to_string()))?;
                restore_guest_store(&mut host.stores[realm], buf, pos)?;
            }
        }
        Ok(host)
    }

    fn lookup_instance(
        &mut self,
        id: usize,
    ) -> Result<(Instance, &mut Store<GuestStoreState>), OpError> {
        let rec = self
            .instances
            .get(id)
            .ok_or_else(|| OpError::type_error("unknown WebAssembly.Instance handle"))?;
        let instance = rec
            .instance
            .ok_or_else(|| OpError::type_error("invalid WebAssembly.Instance handle"))?;
        Ok((instance, &mut self.stores[rec.plan.realm]))
    }

    fn lookup_memory(&self, id: usize) -> Result<&(usize, GuestMemory), OpError> {
        self.memories
            .get(id)
            .ok_or_else(|| OpError::type_error("unknown WebAssembly.Memory handle"))
    }

    pub(crate) fn dispatch(
        &mut self,
        kind: u32,
        payload: &[u8],
        max_bytes: usize,
        terminated: &AtomicBool,
        active_guest_interrupt: &Mutex<Option<wasmtime::InterruptHandle>>,
    ) -> Vec<u8> {
        let args = match decode_wire_args(payload, max_bytes) {
            Ok(v) => v,
            Err(e) => return encode_err_envelope(&OpError::from(e)),
        };
        let result = match kind {
            0 => self.op_validate(&args),
            1 => self.op_compile(&args),
            2 => self.op_instantiate(&args, terminated, active_guest_interrupt),
            3 => self.op_call(&args, terminated, active_guest_interrupt),
            4 => self.op_read_global(&args),
            5..=8 => self.legacy_memory_op(kind, args, max_bytes),
            9 => self.op_write_global(&args),
            10 => self.op_create_memory(&args, terminated, active_guest_interrupt),
            11 => self.op_memory_details(&args),
            12 => self.op_memory_grow(&args),
            13 => self.op_read_memory_id(&args, max_bytes),
            14 => self.op_write_memory_id(&args),
            _ => Err(OpError::type_error(format!("unknown wasm_op kind {kind}"))),
        };
        match result {
            Ok(v) => encode_ok_envelope(&v),
            Err(e) => encode_err_envelope(&e),
        }
    }

    fn op_validate(&self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let Some(WireValue::Bytes(bytes)) = args.first() else {
            return Err(OpError::type_error(
                "WebAssembly.validate requires a BufferSource",
            ));
        };
        let engine = guest_wasm_engine().map_err(|e| OpError::new(e.to_string()))?;
        Ok(WireValue::Bool(Module::validate(engine, bytes).is_ok()))
    }

    fn op_compile(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let Some(WireValue::Bytes(bytes)) = args.first() else {
            return Err(OpError::type_error(
                "WebAssembly.Module requires a BufferSource",
            ));
        };
        let compiled = compile_cached_guest_wasm(bytes)
            .map_err(|e| OpError::custom("WebAssemblyCompileError", e.to_string()))?;
        let exports = encode_export_list(&compiled.exports);
        let imports = compiled
            .module
            .imports()
            .map(|i| {
                WireValue::Object(vec![
                    ("module".into(), WireValue::String(i.module().into())),
                    ("name".into(), WireValue::String(i.name().into())),
                    (
                        "kind".into(),
                        WireValue::String(
                            GuestExportKind::from_extern_type(&i.ty()).as_str().into(),
                        ),
                    ),
                ])
            })
            .collect();
        let id = self.register_module(compiled)?;
        Ok(WireValue::Object(vec![
            ("id".into(), WireValue::I32(id as i32)),
            ("exports".into(), WireValue::Array(exports)),
            ("imports".into(), WireValue::Array(imports)),
        ]))
    }

    fn register_module(&mut self, module: Arc<CompiledGuestWasm>) -> Result<usize, OpError> {
        if let Some(id) = self.modules.iter().position(|m| m.sha256 == module.sha256) {
            return Ok(id);
        }
        if self.modules.len() >= MAX_GUEST_WASM_HANDLES {
            return Err(OpError::range_error(
                "guest WebAssembly module limit exceeded",
            ));
        }
        self.modules.push(module);
        Ok(self.modules.len() - 1)
    }

    fn op_create_memory(
        &mut self,
        args: &[WireValue],
        terminated: &AtomicBool,
        slot: &Mutex<Option<wasmtime::InterruptHandle>>,
    ) -> Result<WireValue, OpError> {
        let initial = parse_handle_arg(args.first(), "invalid initial memory size")?;
        let maximum = match args.get(1) {
            Some(WireValue::Undefined) | None => None,
            arg => Some(parse_handle_arg(arg, "invalid maximum memory size")?),
        };
        let shared = matches!(args.get(2), Some(WireValue::Bool(true)));
        if initial > DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES / 65536
            || maximum.is_some_and(|m| m < initial || m > 65536)
        {
            return Err(OpError::range_error("invalid WebAssembly.Memory bounds"));
        }
        if shared && maximum.is_none() {
            return Err(OpError::type_error(
                "shared WebAssembly.Memory requires a maximum",
            ));
        }
        // A tiny module gives standalone memories the same native allocation,
        // linking, serialization and restore path as module-defined memories.
        let mut descriptor = vec![
            1,
            if shared {
                3
            } else {
                u8::from(maximum.is_some())
            },
        ];
        push_leb(&mut descriptor, initial as u32);
        if let Some(m) = maximum {
            push_leb(&mut descriptor, m as u32);
        }
        let mut bytes = b"\0asm\x01\0\0\0".to_vec();
        bytes.extend([5, descriptor.len() as u8]);
        bytes.extend(descriptor);
        bytes.extend_from_slice(b"\x07\x0a\x01\x06memory\x02\x00");
        let module =
            compile_cached_guest_wasm(&bytes).map_err(|e| OpError::range_error(e.to_string()))?;
        let id = self.register_module(module)?;
        let created = self
            .instantiate(
                GuestInstancePlan {
                    module: id,
                    realm: 0,
                    failed: false,
                    imports: Vec::new(),
                },
                Some((terminated, slot)),
            )
            .map_err(|e| OpError::range_error(e.to_string()))?;
        Ok(WireValue::F64(created.memories[0].1 as f64))
    }

    fn op_memory_details(&self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let (realm, m) =
            self.lookup_memory(parse_handle_arg(args.first(), "invalid memory handle")?)?;
        let pages = m.size(&self.stores[*realm]);
        let mut fields = vec![
            ("byteLength".into(), WireValue::F64((pages * 65536) as f64)),
            ("pages".into(), WireValue::F64(pages as f64)),
            (
                "shared".into(),
                WireValue::Bool(matches!(m, GuestMemory::Shared(_))),
            ),
        ];
        if let GuestMemory::Shared(memory) = m {
            let generation = memory.growth_generation();
            fields.push((
                "generationLo".into(),
                WireValue::F64(f64::from(generation as u32)),
            ));
            fields.push((
                "generationHi".into(),
                WireValue::F64(f64::from((generation >> 32) as u32)),
            ));
        }
        Ok(WireValue::Object(fields))
    }

    pub(crate) fn private_buffer(
        &mut self,
        id: usize,
    ) -> Result<wasmtime::PrivateMemoryView, OpError> {
        let (realm, memory) = self.lookup_memory(id)?.clone();
        let GuestMemory::Private(memory) = memory else {
            return Err(OpError::type_error("expected private WebAssembly.Memory"));
        };
        // SAFETY: guest calls and JS view access are serialized on the isolate thread.
        // Private ArrayBuffers have a detach key preventing transfer to other agents.
        // Hibernation is disabled while the guest mapping has a JS view.
        let view = unsafe { memory.private_buffer_view(&mut self.stores[realm]) }
            .map_err(|e| OpError::new(e.to_string()))?;
        Ok(view)
    }

    pub(crate) fn shared_buffer(&mut self, id: usize) -> Result<SharedMemory, OpError> {
        match self.lookup_memory(id)?.1.clone() {
            GuestMemory::Shared(m) => Ok(m),
            GuestMemory::Private(_) => {
                Err(OpError::type_error("expected shared WebAssembly.Memory"))
            }
        }
    }

    fn op_read_memory_id(
        &self,
        args: &[WireValue],
        max_bytes: usize,
    ) -> Result<WireValue, OpError> {
        let (realm, memory) =
            self.lookup_memory(parse_handle_arg(args.first(), "invalid memory handle")?)?;
        let offset = parse_handle_arg(args.get(1), "invalid memory offset")?;
        let size = memory.size(&self.stores[*realm]) as usize * 65536;
        let len = match args.get(2) {
            None | Some(WireValue::Undefined) => size.saturating_sub(offset),
            arg => parse_handle_arg(arg, "invalid memory length")?,
        };
        if max_bytes > 0 && len > max_bytes {
            return Err(OpError::range_error(
                "WebAssembly memory read exceeds operation limit",
            ));
        }
        let range = checked_memory_range(offset, len, size)?;
        let bytes = match memory {
            GuestMemory::Private(m) => m.data(&self.stores[*realm])[range].to_vec(),
            GuestMemory::Shared(m) => m.data()[range]
                .iter()
                .map(|cell| {
                    // Shared Wasm memory is accessed one atomic byte at a time.
                    unsafe { std::sync::atomic::AtomicU8::from_ptr(cell.get()) }
                        .load(Ordering::Relaxed)
                })
                .collect(),
        };
        Ok(WireValue::Bytes(bytes.into()))
    }

    fn op_write_memory_id(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let (realm, memory) = self
            .lookup_memory(parse_handle_arg(args.first(), "invalid memory handle")?)?
            .clone();
        let offset = parse_handle_arg(args.get(1), "invalid memory offset")?;
        let Some(WireValue::Bytes(bytes)) = args.get(2) else {
            return Err(OpError::type_error("expected memory contents"));
        };
        match memory {
            GuestMemory::Private(m) => m
                .write(&mut self.stores[realm], offset, bytes)
                .map_err(|e| OpError::custom("WebAssemblyRuntimeError", e.to_string()))?,
            GuestMemory::Shared(m) => {
                let data = m.data();
                let range = checked_memory_range(offset, bytes.len(), data.len())?;
                for (cell, &byte) in data[range].iter().zip(bytes) {
                    // The SharedMemory handle keeps the mapped range live through this store.
                    unsafe { std::sync::atomic::AtomicU8::from_ptr(cell.get()) }
                        .store(byte, Ordering::Relaxed);
                }
            }
        }
        Ok(WireValue::Undefined)
    }

    fn op_memory_grow(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let (realm, m) = self
            .lookup_memory(parse_handle_arg(args.first(), "invalid memory handle")?)?
            .clone();
        let delta = parse_handle_arg(args.get(1), "invalid memory growth")?;
        Ok(WireValue::F64(
            m.grow(&mut self.stores[realm], delta as u64)? as f64,
        ))
    }

    fn op_instantiate(
        &mut self,
        args: &[WireValue],
        terminated: &AtomicBool,
        slot: &Mutex<Option<wasmtime::InterruptHandle>>,
    ) -> Result<WireValue, OpError> {
        let module = parse_handle_arg(args.first(), "invalid WebAssembly.Module handle")?;
        let mut imports = Vec::new();
        let mut realm = None;
        if let Some(WireValue::Array(ids)) = args.get(1) {
            for value in ids {
                let id = parse_handle_arg(Some(value), "invalid WebAssembly.Memory import")?;
                let (owner, memory) = self.lookup_memory(id)?;
                if realm.is_some_and(|r| r != *owner) {
                    return Err(OpError::custom(
                        "WebAssemblyLinkError",
                        "memory imports belong to different legacy Stores",
                    ));
                }
                realm = Some(*owner);
                imports.push((id, memory.size(&self.stores[*owner])));
            }
        }
        let created = self.instantiate(
            GuestInstancePlan {
                module,
                realm: realm.unwrap_or(0),
                failed: false,
                imports,
            },
            Some((terminated, slot)),
        )?;
        let mut exports = encode_export_list(&self.modules[module].exports);
        for (index, memory_id) in created.memories {
            if let WireValue::Object(fields) = &mut exports[index] {
                fields.push(("memoryId".into(), WireValue::F64(memory_id as f64)));
            }
        }
        Ok(WireValue::Object(vec![
            ("id".into(), WireValue::F64(created.id as f64)),
            ("exports".into(), WireValue::Array(exports)),
        ]))
    }

    fn instantiate(
        &mut self,
        mut plan: GuestInstancePlan,
        execution: Option<GuestExecution<'_>>,
    ) -> Result<CreatedGuest, OpError> {
        if self.instances.len() >= MAX_GUEST_WASM_HANDLES {
            return Err(OpError::range_error(
                "guest WebAssembly instance limit exceeded",
            ));
        }
        let compiled = self
            .modules
            .get(plan.module)
            .cloned()
            .ok_or_else(|| OpError::type_error("unknown WebAssembly.Module handle"))?;
        if compiled.module.imports().len() != plan.imports.len() {
            return Err(OpError::custom(
                "WebAssemblyLinkError",
                "missing WebAssembly imports",
            ));
        }
        let mut imports = Vec::with_capacity(plan.imports.len());
        for &(id, pages) in &plan.imports {
            let (realm, memory) = self.lookup_memory(id)?.clone();
            if realm != plan.realm {
                return Err(OpError::type_error("invalid WebAssembly import realm"));
            }
            if execution.is_none() {
                let store = &mut self.stores[realm];
                let current = memory.size(store);
                if current < pages {
                    memory.grow(store, pages - current)?;
                }
            }
            imports.push(memory.as_extern());
        }
        let new_realm = plan.realm == self.stores.len();
        if new_realm {
            let engine = guest_wasm_engine().map_err(|e| OpError::new(e.to_string()))?;
            let limits = StoreLimitsBuilder::new()
                .memory_size(DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES)
                .memories(MAX_GUEST_WASM_HANDLES)
                .linear_memory_budget(self.memory_budget.clone())
                .build();
            let mut store = Store::new(engine, GuestStoreState { limits });
            store.limiter(|s| &mut s.limits);
            self.stores.push(store);
        }
        let store = self
            .stores
            .get_mut(plan.realm)
            .ok_or_else(|| OpError::type_error("invalid WebAssembly realm"))?;
        let before = store.instance_count();
        let result = if let Some((terminated, slot)) = execution {
            let _guard = GuestInterruptGuard::enter(slot, terminated, store.interrupt_handle())?;
            Instance::new(&mut *store, &compiled.module, &imports)
        } else {
            Instance::new_for_snapshot_restore(&mut *store, &compiled.module, &imports)
        };
        let id = self.instances.len();
        let allocated = store.instance_count() > before;
        if execution.is_none() && plan.failed && allocated {
            self.instances.push(GuestInstanceRec {
                instance: None,
                plan,
            });
            return Ok(CreatedGuest {
                id,
                memories: Vec::new(),
            });
        }
        let instance = match result {
            Ok(instance) => instance,
            Err(e) => {
                let class = if allocated {
                    "WebAssemblyRuntimeError"
                } else {
                    "WebAssemblyLinkError"
                };
                if allocated {
                    plan.failed = true;
                    self.instances.push(GuestInstanceRec {
                        instance: None,
                        plan,
                    });
                } else if new_realm {
                    self.stores.pop();
                }
                return Err(OpError::custom(class, e.to_string()));
            }
        };
        let mut exported_memories = Vec::new();
        for (index, (name, kind)) in compiled.exports.iter().enumerate() {
            if *kind != GuestExportKind::Memory {
                continue;
            }
            let memory = match instance.get_export(&mut *store, name) {
                Some(Extern::Memory(m)) => {
                    store
                        .interrupt_on_memory(&m)
                        .map_err(|e| OpError::new(e.to_string()))?;
                    GuestMemory::Private(m)
                }
                Some(Extern::SharedMemory(m)) => GuestMemory::Shared(m),
                _ => return Err(OpError::type_error("missing WebAssembly memory export")),
            };
            let id = self
                .memories
                .iter()
                .position(|(_, m)| m.same(&memory))
                .unwrap_or_else(|| {
                    self.memories.push((plan.realm, memory));
                    self.memories.len() - 1
                });
            exported_memories.push((index, id));
        }
        self.instances.push(GuestInstanceRec {
            instance: Some(instance),
            plan,
        });
        Ok(CreatedGuest {
            id,
            memories: exported_memories,
        })
    }

    fn op_call(
        &mut self,
        args: &[WireValue],
        terminated: &AtomicBool,
        active_guest_interrupt: &Mutex<Option<wasmtime::InterruptHandle>>,
    ) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing export name"));
        };
        let call_args = match args.get(2) {
            Some(WireValue::Array(arr)) => arr.as_slice(),
            _ => &[],
        };
        if terminated.load(Ordering::Acquire) {
            return Err(OpError::custom(
                "WebAssemblyRuntimeError",
                "execution terminated",
            ));
        }
        let (instance, store) = self.lookup_instance(inst_id)?;
        let Some(func) = instance.get_func(&mut *store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a function"
            )));
        };
        let func_ty = func.ty(&*store);
        let params: Vec<ValType> = func_ty.params().collect();
        let results_ty: Vec<ValType> = func_ty.results().collect();
        let mut wasm_args = Vec::with_capacity(params.len());
        for (i, param_ty) in params.iter().enumerate() {
            let js_val = call_args.get(i).unwrap_or(&WireValue::Undefined);
            wasm_args.push(wire_to_wasm(js_val, param_ty)?);
        }
        let _guard = GuestInterruptGuard::enter(
            active_guest_interrupt,
            terminated,
            store.interrupt_handle(),
        )?;
        let mut results = vec![Val::I32(0); results_ty.len()];
        func.call(&mut *store, &wasm_args, &mut results)
            .map_err(|e| OpError::custom("WebAssemblyRuntimeError", e.to_string()))?;
        match results.len() {
            0 => Ok(WireValue::Undefined),
            1 => Ok(wasm_to_wire(&results[0])),
            _ => Ok(WireValue::Array(results.iter().map(wasm_to_wire).collect())),
        }
    }

    fn op_read_global(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing global name"));
        };
        let (instance, store) = self.lookup_instance(inst_id)?;
        let Some(global) = instance.get_global(&mut *store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a global"
            )));
        };
        let val = global.get(&mut *store);
        Ok(wasm_to_wire(&val))
    }

    fn op_write_global(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing global name"));
        };
        let value = args.get(2).unwrap_or(&WireValue::Undefined);
        let (instance, store) = self.lookup_instance(inst_id)?;
        let Some(global) = instance.get_global(&mut *store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a global"
            )));
        };
        let gty = global.ty(&*store);
        if gty.mutability() != Mutability::Var {
            return Err(OpError::type_error(format!(
                "WebAssembly global {name} is immutable"
            )));
        }
        let wasm_val = wire_to_wasm(value, gty.content())?;
        global
            .set(&mut *store, wasm_val)
            .map_err(|e| OpError::custom("WebAssemblyRuntimeError", e.to_string()))?;
        Ok(WireValue::Undefined)
    }

    // Snapshots of the older kernel call the memory ops using (instance, export name).
    fn legacy_memory_op(
        &mut self,
        kind: u32,
        mut args: Vec<WireValue>,
        max_bytes: usize,
    ) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing memory name"));
        };
        let (inst, store) = self.lookup_instance(inst_id)?;
        let memory = match inst.get_export(store, name) {
            Some(Extern::Memory(m)) => GuestMemory::Private(m),
            Some(Extern::SharedMemory(m)) => GuestMemory::Shared(m),
            _ => return Err(OpError::type_error("unknown memory export")),
        };
        let id = self
            .memories
            .iter()
            .position(|(_, m)| m.same(&memory))
            .ok_or_else(|| OpError::type_error("missing memory handle"))?;
        args.remove(0);
        args[0] = WireValue::F64(id as f64);
        match kind {
            5 => self.op_read_memory_id(&args, max_bytes),
            6 => self.op_write_memory_id(&args),
            7 => self.op_memory_details(&args),
            8 => self.op_memory_grow(&args),
            _ => unreachable!(),
        }
    }
}

struct GuestInterruptGuard<'a>(&'a Mutex<Option<wasmtime::InterruptHandle>>);

impl<'a> GuestInterruptGuard<'a> {
    fn enter(
        slot: &'a Mutex<Option<wasmtime::InterruptHandle>>,
        terminated: &AtomicBool,
        handle: wasmtime::InterruptHandle,
    ) -> Result<Self, OpError> {
        let mut active = slot.lock().unwrap_or_else(|e| e.into_inner());
        if terminated.load(Ordering::Acquire) {
            return Err(OpError::new("execution terminated"));
        }
        *active = Some(handle);
        Ok(Self(slot))
    }
}

impl Drop for GuestInterruptGuard<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
            && handle.is_interrupted()
        {
            handle.cancel();
        }
    }
}

fn checked_memory_range(
    offset: usize,
    length: usize,
    size: usize,
) -> Result<std::ops::Range<usize>, OpError> {
    let end = offset
        .checked_add(length)
        .filter(|end| *end <= size)
        .ok_or_else(|| OpError::custom("WebAssemblyRuntimeError", "memory access out of bounds"))?;
    Ok(offset..end)
}

fn restore_guest_store(
    store: &mut Store<GuestStoreState>,
    buf: &[u8],
    pos: &mut usize,
) -> Result<(), Error> {
    let len = read_u32_err(buf, pos)? as usize;
    let snap = StoreSnapshot::from_bytes(read_exact_err(buf, pos, len)?)
        .map_err(|e| Error::new(e.to_string()))?;
    store
        .restore_snapshot(&snap)
        .map_err(|e| Error::new(format!("guest WebAssembly restore_snapshot failed: {e}")))?;
    Ok(())
}

fn push_leb(out: &mut Vec<u8>, mut value: u32) {
    loop {
        let byte = (value & 127) as u8;
        value >>= 7;
        out.push(if value == 0 { byte } else { byte | 128 });
        if value == 0 {
            break;
        }
    }
}

fn encode_export_list(exports: &[(String, GuestExportKind)]) -> Vec<WireValue> {
    exports
        .iter()
        .map(|(name, kind)| {
            WireValue::Object(vec![
                ("name".to_string(), WireValue::String(name.clone())),
                (
                    "kind".to_string(),
                    WireValue::String(kind.as_str().to_string()),
                ),
            ])
        })
        .collect()
}

fn parse_handle_arg(arg: Option<&WireValue>, msg: &str) -> Result<usize, OpError> {
    match arg {
        Some(WireValue::I32(n)) if *n >= 0 => Ok(*n as usize),
        Some(WireValue::F64(n)) if (0.0..=f64::from(u32::MAX)).contains(n) && n.fract() == 0.0 => {
            Ok(*n as usize)
        }
        _ => Err(OpError::type_error(msg)),
    }
}

// =========================================================================
// First-Class Pure-Wasm Workers (Zero JS / Zero Scriptw / Native AOT)
// =========================================================================

/// Host log callback for pure-Wasm workers importing `("dd", "log")`.
pub type PureWasmLogFn = Arc<dyn Fn(&str) + Send + Sync>;

/// Which ABI entrypoint a compiled pure-Wasm worker exports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PureWasmEntrypoint {
    /// Full HTTP worker ABI:
    /// `dd_fetch(req_ptr: i32, req_len: i32) -> i64` with binary request/response
    /// frames containing method, URL, headers, status, and body.
    Fetch,
    /// Zero-boilerplate compute ABI:
    /// `dd_handle(body_ptr: i32, body_len: i32) -> i64` taking raw request body
    /// bytes and returning raw `200 OK` response body bytes.
    Handle,
}

/// Request passed into a [`PureWasmInstance`].
pub struct PureWasmRequest<'a> {
    pub method: &'a str,
    pub url: &'a str,
    pub headers: &'a [(String, String)],
    pub body: &'a [u8],
}

/// Response returned from a [`PureWasmInstance`].
#[derive(Debug, Clone)]
pub struct PureWasmResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// A validated, AOT-compiled pure-Wasm worker module (shared read-only native
/// machine code across all isolates).
pub struct PureWasmModule {
    compiled: Arc<CompiledGuestWasm>,
    entrypoint: PureWasmEntrypoint,
    has_dealloc: bool,
    imports_log: bool,
    imports_now_ms: bool,
}

impl PureWasmModule {
    /// Validates and AOT-compiles a pure-Wasm worker binary (`\0asm...`),
    /// sharing native code across isolates via the process-wide SHA-256 cache.
    ///
    /// Required exports:
    /// - `memory` (linear memory)
    /// - `dd_alloc(len: i32) -> i32`
    /// - `dd_fetch(req_ptr: i32, req_len: i32) -> i64` **or**
    ///   `dd_handle(body_ptr: i32, body_len: i32) -> i64`
    ///
    /// Optional exports:
    /// - `dd_dealloc(ptr: i32, len: i32)`
    ///
    /// Optional host imports:
    /// - `("dd", "log"): (i32, i32) -> ()`
    /// - `("dd", "now_ms"): () -> i64`
    pub fn compile(bytes: &[u8]) -> Result<Arc<Self>, Error> {
        if bytes.len() < 8 || &bytes[..4] != b"\0asm" {
            return Err(Error::new(
                "pure-Wasm worker must start with valid WebAssembly magic header",
            ));
        }
        let compiled = compile_cached_guest_wasm(bytes)?;
        let module = &compiled.module;

        let mut imports_log = false;
        let mut imports_now_ms = false;
        for imp in module.imports() {
            match (imp.module(), imp.name(), imp.ty()) {
                ("dd", "log", ExternType::Func(ft))
                    if ft.params().eq([ValType::I32, ValType::I32]) && ft.results().len() == 0 =>
                {
                    imports_log = true;
                }
                ("dd", "now_ms", ExternType::Func(ft))
                    if ft.params().len() == 0 && ft.results().eq([ValType::I64]) =>
                {
                    imports_now_ms = true;
                }
                (m, n, _) => {
                    return Err(Error::new(format!(
                        "pure-Wasm worker imports unsupported host symbol {m}::{n} \
                         (supported: dd::log(i32,i32), dd::now_ms()->i64)"
                    )));
                }
            }
        }

        match module.get_export("memory") {
            Some(ExternType::Memory(_)) => {}
            _ => {
                return Err(Error::new(
                    "pure-Wasm worker must export linear memory named `memory`",
                ));
            }
        }

        match module.get_export("dd_alloc") {
            Some(ExternType::Func(ft))
                if ft.params().eq([ValType::I32]) && ft.results().eq([ValType::I32]) => {}
            _ => {
                return Err(Error::new(
                    "pure-Wasm worker must export `dd_alloc(i32) -> i32`",
                ));
            }
        }

        let entrypoint = match (
            module.get_export("dd_fetch"),
            module.get_export("dd_handle"),
        ) {
            (Some(ExternType::Func(ft)), _)
                if ft.params().eq([ValType::I32, ValType::I32])
                    && ft.results().eq([ValType::I64]) =>
            {
                PureWasmEntrypoint::Fetch
            }
            (Some(_), _) => {
                return Err(Error::new(
                    "pure-Wasm worker export `dd_fetch` must have signature `(i32, i32) -> i64`",
                ));
            }
            (None, Some(ExternType::Func(ft)))
                if ft.params().eq([ValType::I32, ValType::I32])
                    && ft.results().eq([ValType::I64]) =>
            {
                PureWasmEntrypoint::Handle
            }
            (None, Some(_)) => {
                return Err(Error::new(
                    "pure-Wasm worker export `dd_handle` must have signature `(i32, i32) -> i64`",
                ));
            }
            (None, None) => {
                return Err(Error::new(
                    "pure-Wasm worker must export `dd_fetch(i32, i32) -> i64` or `dd_handle(i32, i32) -> i64`",
                ));
            }
        };

        let has_dealloc = match module.get_export("dd_dealloc") {
            Some(ExternType::Func(ft))
                if ft.params().eq([ValType::I32, ValType::I32]) && ft.results().len() == 0 =>
            {
                true
            }
            Some(_) => {
                return Err(Error::new(
                    "pure-Wasm worker optional export `dd_dealloc` must have signature `(i32, i32) -> ()`",
                ));
            }
            None => false,
        };

        Ok(Arc::new(Self {
            compiled,
            entrypoint,
            has_dealloc,
            imports_log,
            imports_now_ms,
        }))
    }

    pub fn entrypoint(&self) -> PureWasmEntrypoint {
        self.entrypoint
    }

    pub fn sha256(&self) -> [u8; 32] {
        self.compiled.sha256
    }
}

/// Cancellation of one invocation, including time spent waiting for its input.
#[derive(Clone)]
pub struct PureWasmCancellation {
    state: tokio::sync::watch::Sender<InvocationState>,
}

enum InvocationState {
    Waiting,
    Running(wasmtime::InterruptHandle),
    Canceled,
}

impl Default for PureWasmCancellation {
    fn default() -> Self {
        Self {
            state: tokio::sync::watch::channel(InvocationState::Waiting).0,
        }
    }
}

impl PureWasmCancellation {
    /// Interrupts the active guest call or prevents it from starting.
    pub fn cancel(&self) {
        self.state.send_modify(|state| {
            if let InvocationState::Running(handle) = state {
                handle.interrupt();
            }
            *state = InvocationState::Canceled;
        });
    }

    /// Resolves when the caller withdraws the request.
    pub async fn cancelled(&self) {
        let mut rx = self.state.subscribe();
        let _ = rx
            .wait_for(|state| matches!(state, InvocationState::Canceled))
            .await;
    }

    fn call<T>(
        &self,
        interrupt: wasmtime::InterruptHandle,
        call: impl FnOnce() -> wasmtime::Result<T>,
    ) -> wasmtime::Result<T> {
        let mut active = false;
        self.state.send_if_modified(|state| {
            if matches!(state, InvocationState::Waiting) {
                *state = InvocationState::Running(interrupt.clone());
                active = true;
            }
            false
        });
        if !active {
            return Err(wasmtime::Error::msg("request was aborted"));
        }
        let result = call();
        self.state.send_if_modified(|state| {
            if matches!(state, InvocationState::Canceled) {
                interrupt.cancel();
                active = false;
            } else {
                *state = InvocationState::Waiting;
            }
            false
        });
        if active {
            result
        } else {
            Err(wasmtime::Error::msg("request was aborted"))
        }
    }
}

struct PureWasmStoreData {
    active: Arc<Mutex<Option<wasmtime::InterruptHandle>>>,
    terminated: Arc<AtomicBool>,
    request_cancel: Option<PureWasmCancellation>,
    limits: StoreLimits,
    now_ms: i64,
    log_cb: Option<PureWasmLogFn>,
}

/// One isolated native AOT pure-Wasm worker instance.
pub struct PureWasmInstance {
    module: Arc<PureWasmModule>,
    store: Store<PureWasmStoreData>,
    memory: Memory,
    alloc_fn: wasmtime::TypedFunc<i32, i32>,
    dealloc_fn: Option<wasmtime::TypedFunc<(i32, i32), ()>>,
    entry_fn: wasmtime::TypedFunc<(i32, i32), i64>,
    terminated: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
}

impl Drop for PureWasmInstance {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
    }
}

impl PureWasmInstance {
    /// Instantiates a compiled pure-Wasm worker in a lightweight Store with
    /// fault-based interruption and strict memory bounds.
    pub fn new(
        module: Arc<PureWasmModule>,
        max_memory_bytes: usize,
        log_cb: Option<PureWasmLogFn>,
    ) -> Result<Self, Error> {
        let engine = guest_wasm_engine()?;
        let mem_limit = if max_memory_bytes == 0 {
            DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES
        } else {
            max_memory_bytes
        };
        let limits = StoreLimitsBuilder::new().memory_size(mem_limit).build();
        let terminated = Arc::new(AtomicBool::new(false));
        let mut store = Store::new(
            engine,
            PureWasmStoreData {
                active: Arc::default(),
                terminated: terminated.clone(),
                request_cancel: None,
                limits,
                now_ms: 0,
                log_cb,
            },
        );
        store.limiter(|data| &mut data.limits);

        let mut linker: Linker<PureWasmStoreData> = Linker::new(engine);
        if module.imports_log {
            linker
                .func_wrap(
                    "dd",
                    "log",
                    |mut caller: Caller<'_, PureWasmStoreData>, ptr: i32, len: i32| {
                        let Some(cb) = caller.data().log_cb.clone() else {
                            return;
                        };
                        let Ok(ptr) = usize::try_from(ptr) else {
                            return;
                        };
                        let Ok(len) = usize::try_from(len) else {
                            return;
                        };
                        let len = len.min(MAX_LOG_MESSAGE_BYTES);
                        let Some(wasmtime::Extern::Memory(mem)) = caller.get_export("memory")
                        else {
                            return;
                        };
                        // The logger reads the same pages protected by a guest interrupt.
                        // Hold both admission locks until we have copied the message.
                        let host = caller.data();
                        let active = host.active.lock().unwrap_or_else(|e| e.into_inner());
                        let request = host.request_cancel.as_ref().map(|c| c.state.borrow());
                        if host.terminated.load(Ordering::Acquire)
                            || request
                                .as_deref()
                                .is_some_and(|s| matches!(s, InvocationState::Canceled))
                        {
                            return;
                        }
                        let data = mem.data(&caller);
                        let Some(slice) = ptr.checked_add(len).and_then(|end| data.get(ptr..end))
                        else {
                            return;
                        };
                        let text = String::from_utf8_lossy(slice).into_owned();
                        drop(request);
                        drop(active);
                        cb(&text);
                    },
                )
                .map_err(|e| Error::new(format!("pure-Wasm link dd::log failed: {e}")))?;
        }
        if module.imports_now_ms {
            linker
                .func_wrap("dd", "now_ms", |caller: Caller<'_, PureWasmStoreData>| {
                    caller.data().now_ms
                })
                .map_err(|e| Error::new(format!("pure-Wasm link dd::now_ms failed: {e}")))?;
        }

        let instance = linker
            .instantiate(&mut store, &module.compiled.module)
            .map_err(|e| Error::new(format!("pure-Wasm instantiate failed: {e}")))?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| Error::new("pure-Wasm missing `memory` export"))?;
        store
            .interrupt_on_memory(&memory)
            .map_err(|error| Error::new(error.to_string()))?;
        let alloc_fn = instance
            .get_typed_func::<i32, i32>(&mut store, "dd_alloc")
            .map_err(|e| Error::new(format!("pure-Wasm missing `dd_alloc`: {e}")))?;
        let dealloc_fn = if module.has_dealloc {
            Some(
                instance
                    .get_typed_func::<(i32, i32), ()>(&mut store, "dd_dealloc")
                    .map_err(|e| Error::new(format!("pure-Wasm missing `dd_dealloc`: {e}")))?,
            )
        } else {
            None
        };
        let entry_name = match module.entrypoint {
            PureWasmEntrypoint::Fetch => "dd_fetch",
            PureWasmEntrypoint::Handle => "dd_handle",
        };
        let entry_fn = instance
            .get_typed_func::<(i32, i32), i64>(&mut store, entry_name)
            .map_err(|e| Error::new(format!("pure-Wasm missing `{entry_name}`: {e}")))?;

        Ok(Self {
            module,
            store,
            memory,
            alloc_fn,
            dealloc_fn,
            entry_fn,
            terminated,
            alive: Arc::new(AtomicBool::new(true)),
        })
    }

    /// Returns a [`RuntimeHandle`] that immediately traps runaway Wasm loops on
    /// timeout, request abort, or isolate shutdown via `wtime-aot-host` fault
    /// interruption.
    pub fn handle(&self) -> RuntimeHandle {
        RuntimeHandle::for_guest(
            self.store.data().active.clone(),
            Arc::clone(&self.terminated),
            Arc::clone(&self.alive),
        )
    }

    /// Returns `true` if execution was terminated via [`RuntimeHandle::terminate_execution`].
    pub fn is_terminated(&self) -> bool {
        self.terminated.load(Ordering::Acquire)
    }

    /// Invokes the pure-Wasm worker for one HTTP request.
    pub fn invoke(
        &mut self,
        request: PureWasmRequest<'_>,
        now_ms: i64,
        max_response_body_bytes: usize,
    ) -> Result<PureWasmResponse, Error> {
        self.invoke_inner(request, now_ms, max_response_body_bytes, None)
    }

    /// Invokes the worker with cancellation scoped to this request's guest calls.
    pub fn invoke_cancelable(
        &mut self,
        request: PureWasmRequest<'_>,
        now_ms: i64,
        max_response_body_bytes: usize,
        cancel: &PureWasmCancellation,
    ) -> Result<PureWasmResponse, Error> {
        self.invoke_inner(request, now_ms, max_response_body_bytes, Some(cancel))
    }

    fn invoke_inner(
        &mut self,
        request: PureWasmRequest<'_>,
        now_ms: i64,
        max_response_body_bytes: usize,
        cancel: Option<&PureWasmCancellation>,
    ) -> Result<PureWasmResponse, Error> {
        // Arm interruption only during a native guest call. Host-side copies use
        // the same linear memory and must finish with normal page permissions.
        let active = self.store.data().active.clone();
        self.store.data_mut().request_cancel = cancel.cloned();
        macro_rules! guest_call {
            ($func:expr, $args:expr) => {{
                let _guard = GuestInterruptGuard::enter(
                    &active,
                    &self.terminated,
                    self.store.interrupt_handle(),
                )
                .map_err(|error| Error::new(error.to_string()))?;
                match cancel {
                    Some(token) => token.call(self.store.interrupt_handle(), || {
                        $func.call(&mut self.store, $args)
                    }),
                    None => $func.call(&mut self.store, $args),
                }
            }};
        }
        if self.terminated.load(Ordering::Acquire) {
            return Err(Error::new("pure-Wasm worker execution terminated"));
        }
        self.store.data_mut().now_ms = now_ms;

        let encoded_req: std::borrow::Cow<'_, [u8]> = match self.module.entrypoint {
            PureWasmEntrypoint::Fetch => {
                std::borrow::Cow::Owned(encode_pure_wasm_request(&request)?)
            }
            PureWasmEntrypoint::Handle => std::borrow::Cow::Borrowed(request.body),
        };
        let req_len = i32::try_from(encoded_req.len())
            .map_err(|_| Error::new("pure-Wasm request exceeds 2 GiB linear memory bound"))?;
        let req_ptr = if req_len > 0 {
            let ptr = guest_call!(self.alloc_fn, req_len)
                .map_err(|e| Error::new(format!("pure-Wasm dd_alloc failed: {e}")))?;
            let ptr_usize = usize::try_from(ptr)
                .map_err(|_| Error::new("pure-Wasm dd_alloc returned negative pointer"))?;
            self.memory
                .write(&mut self.store, ptr_usize, &encoded_req)
                .map_err(|e| Error::new(format!("pure-Wasm request write out of bounds: {e}")))?;
            ptr
        } else {
            0
        };

        let packed = guest_call!(self.entry_fn, (req_ptr, req_len)).map_err(|e| {
            if self.terminated.load(Ordering::Acquire) {
                Error::new("pure-Wasm worker execution terminated")
            } else {
                Error::new(format!("pure-Wasm worker trapped: {e}"))
            }
        })?;

        let packed_u64 = packed as u64;
        let resp_ptr = (packed_u64 & 0xffff_ffff) as u32 as usize;
        let resp_len = (packed_u64 >> 32) as u32 as usize;

        if resp_len > MAX_PURE_WASM_FRAME_BYTES {
            return Err(Error::new(format!(
                "pure-Wasm response of {resp_len} bytes exceeds limit {MAX_PURE_WASM_FRAME_BYTES}"
            )));
        }

        let response = {
            let data = self.memory.data(&self.store);
            let end = resp_ptr
                .checked_add(resp_len)
                .ok_or_else(|| Error::new("pure-Wasm response slice overflow"))?;
            let slice = data.get(resp_ptr..end).ok_or_else(|| {
                Error::new(format!(
                    "pure-Wasm response {resp_ptr}..{end} out of bounds (memory len {})",
                    data.len()
                ))
            })?;
            match self.module.entrypoint {
                PureWasmEntrypoint::Fetch => decode_pure_wasm_response(
                    slice,
                    max_response_body_bytes,
                    request.method == "HEAD",
                )?,
                PureWasmEntrypoint::Handle => {
                    if request.method != "HEAD" && slice.len() > max_response_body_bytes {
                        return Err(Error::new(format!(
                            "pure-Wasm response body of {} bytes exceeds limit {max_response_body_bytes}",
                            slice.len()
                        )));
                    }
                    PureWasmResponse {
                        status: 200,
                        headers: vec![(
                            "content-type".to_string(),
                            "application/octet-stream".to_string(),
                        )],
                        body: if request.method == "HEAD" {
                            Vec::new()
                        } else {
                            slice.to_vec()
                        },
                    }
                }
            }
        };

        if let Some(ref dealloc) = self.dealloc_fn {
            if req_len > 0 {
                let _ = guest_call!(dealloc, (req_ptr, req_len));
            }
            if resp_len > 0
                && let (Ok(rp), Ok(rl)) = (i32::try_from(resp_ptr), i32::try_from(resp_len))
            {
                let _ = guest_call!(dealloc, (rp, rl));
            }
        }

        Ok(response)
    }

    /// Hibernates this pure-Wasm instance into zstd-compressed, SHA-256-verified
    /// portable bytes (`DDPW0001`), dropping the `Store` immediately.
    pub fn hibernate(mut self) -> Result<Vec<u8>, Error> {
        if self.terminated.load(Ordering::Acquire) {
            return Err(Error::new("cannot hibernate terminated pure-Wasm instance"));
        }
        let snap = self
            .store
            .capture_snapshot::<wasmtime::Rooted<wasmtime::EqRef>>(&[])
            .map_err(|e| Error::new(format!("pure-Wasm capture_snapshot failed: {e}")))?;
        let raw = snap.to_bytes();
        // Drop Store before compressing to minimize peak RSS.
        drop(self);

        let mut out = Vec::with_capacity((raw.len() / 4).max(1024) + 64);
        out.extend_from_slice(PURE_WASM_HIBERNATION_MAGIC);
        out.extend_from_slice(&PURE_WASM_HIBERNATION_VERSION_ZSTD.to_le_bytes());
        out.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        let compressed = zstd::bulk::compress(&raw, 1)
            .map_err(|e| Error::new(format!("pure-Wasm hibernate zstd compress failed: {e}")))?;
        drop(raw);
        out.extend_from_slice(&compressed);
        let digest = sha256_bytes(&out);
        out.extend_from_slice(&digest);
        out.shrink_to_fit();
        reclaim_process_allocator_pages();
        Ok(out)
    }

    /// Restores a hibernated pure-Wasm instance from `DDPW0001` bytes.
    pub fn wake(
        module: Arc<PureWasmModule>,
        max_memory_bytes: usize,
        log_cb: Option<PureWasmLogFn>,
        bytes: &[u8],
    ) -> Result<Self, Error> {
        if bytes.len() < 8 + 4 + 8 + 32 || &bytes[..8] != PURE_WASM_HIBERNATION_MAGIC {
            return Err(Error::new("invalid pure-Wasm hibernation snapshot header"));
        }
        let body_end = bytes.len() - 32;
        if sha256_bytes(&bytes[..body_end]) != bytes[body_end..] {
            return Err(Error::new(
                "pure-Wasm hibernation snapshot SHA-256 check failed",
            ));
        }
        let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if version != PURE_WASM_HIBERNATION_VERSION_ZSTD {
            return Err(Error::new(format!(
                "unsupported pure-Wasm hibernation version {version}"
            )));
        }
        let raw_len = usize::try_from(u64::from_le_bytes(bytes[12..20].try_into().unwrap()))
            .map_err(|_| Error::new("pure-Wasm hibernation length overflow"))?;
        if raw_len > MAX_PURE_WASM_DECOMPRESSED_BYTES {
            return Err(Error::new(format!(
                "pure-Wasm hibernation decompressed size {raw_len} exceeds limit"
            )));
        }
        let raw = zstd::bulk::decompress(&bytes[20..body_end], raw_len).map_err(|e| {
            Error::new(format!("pure-Wasm hibernation zstd decompress failed: {e}"))
        })?;
        let snap = StoreSnapshot::from_bytes(&raw)
            .map_err(|e| Error::new(format!("pure-Wasm StoreSnapshot decode failed: {e}")))?;
        let mut instance = Self::new(module, max_memory_bytes, log_cb)?;
        instance
            .store
            .restore_snapshot(&snap)
            .map_err(|e| Error::new(format!("pure-Wasm restore_snapshot failed: {e}")))?;
        instance
            .store
            .interrupt_on_memory(&instance.memory)
            .map_err(|error| Error::new(error.to_string()))?;
        Ok(instance)
    }
}

fn encode_pure_wasm_request(req: &PureWasmRequest<'_>) -> Result<Vec<u8>, Error> {
    let method = req.method.as_bytes();
    let url = req.url.as_bytes();
    let mut total = 16usize
        .saturating_add(method.len())
        .saturating_add(url.len())
        .saturating_add(req.body.len());
    for (k, v) in req.headers {
        total = total
            .saturating_add(8)
            .saturating_add(k.len())
            .saturating_add(v.len());
    }
    if total > MAX_PURE_WASM_FRAME_BYTES {
        return Err(Error::new(format!(
            "pure-Wasm request frame ({total} bytes) exceeds limit {MAX_PURE_WASM_FRAME_BYTES}"
        )));
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(method.len() as u32).to_le_bytes());
    out.extend_from_slice(&(url.len() as u32).to_le_bytes());
    out.extend_from_slice(&(req.headers.len() as u32).to_le_bytes());
    out.extend_from_slice(&(req.body.len() as u32).to_le_bytes());
    out.extend_from_slice(method);
    out.extend_from_slice(url);
    for (k, v) in req.headers {
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        out.extend_from_slice(&(kb.len() as u32).to_le_bytes());
        out.extend_from_slice(&(vb.len() as u32).to_le_bytes());
        out.extend_from_slice(kb);
        out.extend_from_slice(vb);
    }
    out.extend_from_slice(req.body);
    Ok(out)
}

fn decode_pure_wasm_response(
    buf: &[u8],
    max_body_bytes: usize,
    head: bool,
) -> Result<PureWasmResponse, Error> {
    let mut pos = 0usize;
    let status_u32 = read_u32_err(buf, &mut pos)?;
    if !(100..=599).contains(&status_u32) {
        return Err(Error::new(format!(
            "pure-Wasm worker returned invalid HTTP status {status_u32}"
        )));
    }
    let headers_count = read_u32_err(buf, &mut pos)? as usize;
    let body_len = read_u32_err(buf, &mut pos)? as usize;
    let omit_body = head || matches!(status_u32, 100..=199 | 204 | 205 | 304);
    if !omit_body && body_len > max_body_bytes {
        return Err(Error::new(format!(
            "pure-Wasm response body ({body_len} bytes) exceeds limit {max_body_bytes}"
        )));
    }
    let header_end = buf
        .len()
        .checked_sub(body_len)
        .ok_or_else(|| Error::new("pure-Wasm response body out of bounds"))?;
    let max_frame = max_body_bytes.saturating_add(256 * 1024);
    let charged_len = if omit_body { header_end } else { buf.len() };
    if charged_len > max_frame {
        return Err(Error::new(format!(
            "pure-Wasm response of {charged_len} bytes exceeds limit {max_frame}"
        )));
    }
    let frame_headers = &buf[..header_end];
    if header_end < pos || headers_count > (header_end - pos) / 8 {
        return Err(Error::new("pure-Wasm response headers count out of bounds"));
    }
    let mut headers = Vec::with_capacity(headers_count);
    for _ in 0..headers_count {
        let klen = read_u32_err(frame_headers, &mut pos)? as usize;
        let vlen = read_u32_err(frame_headers, &mut pos)? as usize;
        let k = std::str::from_utf8(read_exact_err(frame_headers, &mut pos, klen)?)
            .map_err(|_| Error::new("pure-Wasm response header name is not UTF-8"))?
            .to_string();
        let v = std::str::from_utf8(read_exact_err(frame_headers, &mut pos, vlen)?)
            .map_err(|_| Error::new("pure-Wasm response header value is not UTF-8"))?
            .to_string();
        headers.push((k, v));
    }
    let data = read_exact_err(buf, &mut pos, body_len)?;
    let body = if omit_body { Vec::new() } else { data.to_vec() };
    Ok(PureWasmResponse {
        status: status_u32 as u16,
        headers,
        body,
    })
}

fn read_exact_err<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], Error> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| Error::new("wasm binary frame read overflow"))?;
    if end > buf.len() {
        return Err(Error::new("wasm binary frame unexpected EOF"));
    }
    let slice = &buf[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u32_err(buf: &[u8], pos: &mut usize) -> Result<u32, Error> {
    Ok(u32::from_le_bytes(
        read_exact_err(buf, pos, 4)?.try_into().unwrap(),
    ))
}

// =========================================================================
// WireValue <-> wtime-aot-host Val Conversion
// =========================================================================

fn wire_to_f64(v: &WireValue) -> f64 {
    match v {
        WireValue::Undefined => f64::NAN,
        WireValue::Null => 0.0,
        WireValue::Bool(b) => {
            if *b {
                1.0
            } else {
                0.0
            }
        }
        WireValue::I32(n) => f64::from(*n),
        WireValue::F64(n) => *n,
        WireValue::String(s) => s.trim().parse::<f64>().unwrap_or(f64::NAN),
        _ => f64::NAN,
    }
}

fn wire_to_i32(v: &WireValue) -> i32 {
    let f = wire_to_f64(v);
    if !f.is_finite() || f == 0.0 {
        return 0;
    }
    let trunc = f.trunc();
    let rem = trunc.rem_euclid(4_294_967_296.0);
    (rem as u32) as i32
}

fn wire_to_wasm(v: &WireValue, ty: &ValType) -> Result<Val, OpError> {
    match ty {
        ValType::I32 => Ok(Val::I32(wire_to_i32(v))),
        ValType::I64 => match v {
            WireValue::BigInt(s) => {
                let n = s
                    .parse::<i128>()
                    .map_err(|_| OpError::type_error("cannot convert BigInt to i64"))?;
                Ok(Val::I64(n as i64))
            }
            _ => Err(OpError::type_error(
                "cannot convert non-BigInt to WebAssembly i64",
            )),
        },
        ValType::F32 => Ok(Val::F32((wire_to_f64(v) as f32).to_bits())),
        ValType::F64 => Ok(Val::F64(wire_to_f64(v).to_bits())),
        other => Err(OpError::type_error(format!(
            "unsupported JS-to-Wasm parameter type {other:?}"
        ))),
    }
}

fn wasm_to_wire(v: &Val) -> WireValue {
    match v {
        Val::I32(n) => WireValue::I32(*n),
        Val::I64(n) => WireValue::BigInt(n.to_string()),
        Val::F32(bits) => WireValue::F64(f64::from(f32::from_bits(*bits))),
        Val::F64(bits) => WireValue::F64(f64::from_bits(*bits)),
        _ => WireValue::Undefined,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminating_the_outer_runtime_interrupts_the_active_guest_store() {
        let store = Store::new(guest_wasm_engine().unwrap(), ());
        let slot = Arc::new(Mutex::new(None));
        let terminated = Arc::new(AtomicBool::new(false));
        let handle = RuntimeHandle::for_guest(
            slot.clone(),
            terminated.clone(),
            Arc::new(AtomicBool::new(true)),
        );
        let guest = store.interrupt_handle();
        {
            let _guard = GuestInterruptGuard::enter(&slot, &terminated, guest.clone()).unwrap();
            assert!(
                std::thread::spawn(move || handle.terminate_execution())
                    .join()
                    .unwrap()
            );
            assert!(guest.is_interrupted());
        }
        assert!(!guest.is_interrupted());
        assert!(GuestInterruptGuard::enter(&slot, &terminated, guest).is_err());
    }
}
