//! Native AOT WebAssembly engine for `dd_v8`, powered by `wtime-aot-host`.
//!
//! Serves two roles using one shared process-wide `wtime-aot-host` `Engine` and
//! SHA-256 compiled module cache (zero duplicate native code across isolates):
//!
//! 1. **JavaScript `WebAssembly` API (`WasmHostState`)**: exposes native x64/AArch64
//!    AOT execution for `WebAssembly.{validate, compile, instantiate, Module,
//!    Instance, compileStreaming, instantiateStreaming}` with full linear memory
//!    read/write/grow, mutable globals, and `StoreSnapshot` hibernation.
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
    Caller, Config, Engine, ExternType, Instance, Linker, Memory, Module, Mutability, OptLevel,
    Store, StoreLimits, StoreLimitsBuilder, StoreSnapshot, Val, ValType,
};

const MAX_CACHED_GUEST_MODULES: usize = 256;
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
            // Keep GC heap reservation minimal for linear-memory Wasm modules
            // while still allowing Wasm-GC modules to grow on demand.
            config.gc_heap_initial_size(64 * 1024);
            config.memory_reservation(1u64 << 32);
            config.memory_guard_size(32 << 20);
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

struct GuestInstanceRec {
    mod_id: usize,
    store: Store<GuestStoreState>,
    instance: Instance,
    exports: Vec<(String, GuestExportKind)>,
}

pub(crate) struct WasmHostState {
    modules: Vec<Arc<CompiledGuestWasm>>,
    instances: Vec<GuestInstanceRec>,
}

impl WasmHostState {
    pub(crate) fn new() -> Self {
        Self {
            modules: Vec::new(),
            instances: Vec::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.modules.is_empty() && self.instances.is_empty()
    }

    /// Serializes all guest AOT Wasm modules and live instance `StoreSnapshot`s
    /// so JS workers using `WebAssembly` can hibernate and resume losslessly.
    pub(crate) fn encode_snapshot(&mut self, out: &mut Vec<u8>) -> Result<(), Error> {
        out.extend_from_slice(&(self.modules.len() as u32).to_le_bytes());
        for compiled in &self.modules {
            out.extend_from_slice(&(compiled.wasm_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&compiled.wasm_bytes);
        }
        out.extend_from_slice(&(self.instances.len() as u32).to_le_bytes());
        for rec in &mut self.instances {
            out.extend_from_slice(&(rec.mod_id as u32).to_le_bytes());
            let snap = rec
                .store
                .capture_snapshot::<wasmtime::Rooted<wasmtime::EqRef>>(&[])
                .map_err(|e| {
                    Error::new(format!("guest WebAssembly capture_snapshot failed: {e}"))
                })?;
            let snap_bytes = snap.to_bytes();
            out.extend_from_slice(&(snap_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&snap_bytes);
        }
        Ok(())
    }

    /// Restores guest AOT Wasm modules (via SHA-256 cache) and live instance
    /// state (linear memories, globals, tables) from hibernation bytes.
    pub(crate) fn decode_snapshot(buf: &[u8], pos: &mut usize) -> Result<Self, Error> {
        let mod_count = read_u32_err(buf, pos)? as usize;
        if mod_count.saturating_mul(4) > buf.len().saturating_sub(*pos) {
            return Err(Error::new(
                "hibernation wasm module count exceeds remaining bytes",
            ));
        }
        let mut modules = Vec::with_capacity(mod_count);
        for _ in 0..mod_count {
            let len = read_u32_err(buf, pos)? as usize;
            let raw = read_exact_err(buf, pos, len)?;
            modules.push(compile_cached_guest_wasm(raw)?);
        }

        let inst_count = read_u32_err(buf, pos)? as usize;
        if inst_count.saturating_mul(8) > buf.len().saturating_sub(*pos) {
            return Err(Error::new(
                "hibernation wasm instance count exceeds remaining bytes",
            ));
        }
        let mut instances = Vec::with_capacity(inst_count);
        for _ in 0..inst_count {
            let mod_id = read_u32_err(buf, pos)? as usize;
            let compiled = modules
                .get(mod_id)
                .ok_or_else(|| Error::new(format!("hibernation wasm invalid mod_id {mod_id}")))?
                .clone();
            let snap_len = read_u32_err(buf, pos)? as usize;
            let snap_bytes = read_exact_err(buf, pos, snap_len)?;
            let snap = StoreSnapshot::from_bytes(snap_bytes)
                .map_err(|e| Error::new(format!("hibernation wasm snapshot decode failed: {e}")))?;
            let mut rec = instantiate_guest_module(mod_id, &compiled, None)
                .map_err(|e| Error::new(format!("hibernation wasm instantiate failed: {e}")))?;
            rec.store.restore_snapshot(&snap).map_err(|e| {
                Error::new(format!("hibernation wasm restore_snapshot failed: {e}"))
            })?;
            register_guest_memories(&mut rec).map_err(|error| Error::new(error.to_string()))?;
            instances.push(rec);
        }
        Ok(Self { modules, instances })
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
            5 => self.op_read_memory(&args, max_bytes),
            6 => self.op_write_memory(&args),
            7 => self.op_memory_info(&args),
            8 => self.op_grow_memory(&args),
            9 => self.op_write_global(&args),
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
        let id = self.modules.len() as i32;
        self.modules.push(compiled);
        Ok(WireValue::Object(vec![
            ("id".to_string(), WireValue::I32(id)),
            ("exports".to_string(), WireValue::Array(exports)),
        ]))
    }

    fn op_instantiate(
        &mut self,
        args: &[WireValue],
        terminated: &AtomicBool,
        slot: &Mutex<Option<wasmtime::InterruptHandle>>,
    ) -> Result<WireValue, OpError> {
        let mod_id = parse_handle_arg(args.first(), "invalid WebAssembly.Module handle")?;
        let Some(compiled) = self.modules.get(mod_id).cloned() else {
            return Err(OpError::type_error("unknown WebAssembly.Module handle"));
        };
        let mut rec = instantiate_guest_module(mod_id, &compiled, Some((terminated, slot)))?;
        register_guest_memories(&mut rec)?;
        let exports = encode_export_list(&rec.exports);
        let id = self.instances.len() as i32;
        self.instances.push(rec);
        Ok(WireValue::Object(vec![
            ("id".to_string(), WireValue::I32(id)),
            ("exports".to_string(), WireValue::Array(exports)),
        ]))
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
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(func) = rec.instance.get_func(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a function"
            )));
        };
        let func_ty = func.ty(&rec.store);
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
            rec.store.interrupt_handle(),
        )?;
        let mut results = vec![Val::I32(0); results_ty.len()];
        func.call(&mut rec.store, &wasm_args, &mut results)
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
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(global) = rec.instance.get_global(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a global"
            )));
        };
        let val = global.get(&mut rec.store);
        Ok(wasm_to_wire(&val))
    }

    fn op_write_global(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing global name"));
        };
        let value = args.get(2).unwrap_or(&WireValue::Undefined);
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(global) = rec.instance.get_global(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a global"
            )));
        };
        let gty = global.ty(&rec.store);
        if gty.mutability() != Mutability::Var {
            return Err(OpError::type_error(format!(
                "WebAssembly global {name} is immutable"
            )));
        }
        let wasm_val = wire_to_wasm(value, gty.content())?;
        global
            .set(&mut rec.store, wasm_val)
            .map_err(|e| OpError::custom("WebAssemblyRuntimeError", e.to_string()))?;
        Ok(WireValue::Undefined)
    }

    fn op_read_memory(
        &mut self,
        args: &[WireValue],
        max_bytes: usize,
    ) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing memory name"));
        };
        let offset = parse_usize_arg(args.get(2)).unwrap_or(0);
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(mem) = rec.instance.get_memory(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a memory"
            )));
        };
        let data = mem.data(&rec.store);
        let len = match args.get(3) {
            Some(WireValue::Undefined) | None => data.len().saturating_sub(offset),
            other => parse_usize_arg(other).unwrap_or(0),
        };
        if max_bytes > 0 && len > max_bytes {
            return Err(OpError::range_error(format!(
                "WebAssembly memory read of {len} bytes exceeds limit {max_bytes}"
            )));
        }
        let end = offset.checked_add(len).ok_or_else(|| {
            OpError::custom("WebAssemblyRuntimeError", "memory read offset overflow")
        })?;
        if end > data.len() {
            return Err(OpError::custom(
                "WebAssemblyRuntimeError",
                format!(
                    "memory read {offset}..{end} out of bounds (len {})",
                    data.len()
                ),
            ));
        }
        Ok(WireValue::Bytes(data[offset..end].to_vec()))
    }

    fn op_write_memory(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing memory name"));
        };
        let offset = parse_usize_arg(args.get(2)).unwrap_or(0);
        let Some(WireValue::Bytes(bytes)) = args.get(3) else {
            return Err(OpError::type_error(
                "WebAssembly memory write requires a BufferSource",
            ));
        };
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(mem) = rec.instance.get_memory(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a memory"
            )));
        };
        mem.write(&mut rec.store, offset, bytes)
            .map_err(|e| OpError::custom("WebAssemblyRuntimeError", e.to_string()))?;
        Ok(WireValue::Undefined)
    }

    fn op_memory_info(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing memory name"));
        };
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(mem) = rec.instance.get_memory(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a memory"
            )));
        };
        let byte_len = mem.data_size(&rec.store);
        let pages = mem.size(&rec.store);
        Ok(WireValue::Object(vec![
            ("byteLength".to_string(), WireValue::F64(byte_len as f64)),
            ("pages".to_string(), WireValue::F64(pages as f64)),
        ]))
    }

    fn op_grow_memory(&mut self, args: &[WireValue]) -> Result<WireValue, OpError> {
        let inst_id = parse_handle_arg(args.first(), "invalid WebAssembly.Instance handle")?;
        let Some(WireValue::String(name)) = args.get(1) else {
            return Err(OpError::type_error("missing memory name"));
        };
        let delta = parse_usize_arg(args.get(2)).unwrap_or(0) as u64;
        let Some(rec) = self.instances.get_mut(inst_id) else {
            return Err(OpError::type_error("unknown WebAssembly.Instance handle"));
        };
        let Some(mem) = rec.instance.get_memory(&mut rec.store, name) else {
            return Err(OpError::type_error(format!(
                "export {name} is not a memory"
            )));
        };
        let prev = mem
            .grow(&mut rec.store, delta)
            .map_err(|e| OpError::range_error(format!("WebAssembly.Memory.grow failed: {e}")))?;
        Ok(WireValue::F64(prev as f64))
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

fn instantiate_guest_module(
    mod_id: usize,
    compiled: &CompiledGuestWasm,
    execution: Option<(&AtomicBool, &Mutex<Option<wasmtime::InterruptHandle>>)>,
) -> Result<GuestInstanceRec, OpError> {
    let engine = guest_wasm_engine().map_err(|e| OpError::new(e.to_string()))?;
    if compiled.module.imports().len() > 0 {
        let missing: Vec<String> = compiled
            .module
            .imports()
            .map(|imp| format!("{}::{}", imp.module(), imp.name()))
            .collect();
        return Err(OpError::custom(
            "WebAssemblyLinkError",
            format!("unsatisfied WebAssembly imports: {}", missing.join(", ")),
        ));
    }
    let limits = StoreLimitsBuilder::new()
        .memory_size(DEFAULT_GUEST_WASM_MAX_MEMORY_BYTES)
        .build();
    let mut store = Store::new(engine, GuestStoreState { limits });
    store.limiter(|state| &mut state.limits);
    let linker = Linker::new(engine);
    let _guard = execution
        .map(|(terminated, slot)| {
            GuestInterruptGuard::enter(slot, terminated, store.interrupt_handle())
        })
        .transpose()?;
    let instance = linker
        .instantiate(&mut store, &compiled.module)
        .map_err(|e| OpError::custom("WebAssemblyLinkError", e.to_string()))?;
    Ok(GuestInstanceRec {
        mod_id,
        store,
        instance,
        exports: compiled.exports.clone(),
    })
}

fn register_guest_memories(rec: &mut GuestInstanceRec) -> Result<(), OpError> {
    for (name, kind) in &rec.exports {
        if matches!(kind, GuestExportKind::Memory)
            && let Some(memory) = rec.instance.get_memory(&mut rec.store, name)
        {
            rec.store
                .interrupt_on_memory(&memory)
                .map_err(|error| OpError::new(error.to_string()))?;
        }
    }
    Ok(())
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
        Some(WireValue::F64(n)) if *n >= 0.0 && n.is_finite() => Ok(*n as usize),
        _ => Err(OpError::type_error(msg)),
    }
}

fn parse_usize_arg(arg: Option<&WireValue>) -> Option<usize> {
    match arg {
        Some(WireValue::I32(n)) if *n >= 0 => Some(*n as usize),
        Some(WireValue::F64(n)) if *n >= 0.0 && n.is_finite() => Some(*n as usize),
        _ => None,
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
