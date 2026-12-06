//! dd's JavaScript runtime core, powered by Scriptw + wtime x64 AOT.
//!
//! A [`JsRuntime`] owns one isolated `wtime-aot-host` Store and Scriptw Realm.
//! It exposes Rust functions to JavaScript as ops, loads ES modules through a
//! [`ModuleLoader`], drives async ops and dynamic imports from
//! [`JsRuntime::poll_event_loop`], and AOT-compiles bootstrap snapshots once
//! per process into shared native x64 code.

pub mod builtins;
mod error;
mod foreign;
mod inspector;
mod instrument;
mod modules;
mod ops;
mod platform;
mod precompiled_worker;
mod runtime;
pub mod serde_v8;
mod state;
mod wasm_api;

pub use error::Error;
pub use inspector::{InspectorHandle, InspectorSession};
pub use modules::{ModuleCode, ModuleId, ModuleLoader, ModuleSource, ModuleType, NoModules};
pub use ops::{
    AsyncOp, FastSyncOp, FastSyncValue, FromV8, InlineResponse, InlineResponseHeaders, JsBuffer,
    OpDecl, OpError, OpErrorClass, OpResult, RawBuffer, SyncOp,
};
pub use platform::{configure_process_allocator, init, set_flags};
pub use runtime::{
    DetachedPendingOp, HibernatedRuntime, HibernationCompression, JsRuntime, JsValue,
    PendingIoTicket, RuntimeHandle, RuntimeOptions, WokenRuntime, WorkerHeapSnapshot,
    WtimeCompileLimits, bundle_source_sha256, configure_dev_fast_compilation,
    configure_wtime_compile_limits, has_precompiled_bundle, reclaim_cold_file_backed_pages,
    reclaim_cold_host_text_pages, reclaim_idle_bootstrap_snapshots,
    reclaim_process_allocator_pages, register_precompiled_bundle, register_precompiled_bundle_file,
};
#[cfg(feature = "external-assets")]
pub use scriptw_engine::configure_external_native_path;
pub use scriptw_engine::{
    DEFAULT_MAX_SOURCE_CALL_DEPTH, HostArgument, HttpRequestArguments, HttpRequestEntry,
    INTL_DATA_PACK_SHA256, MAX_CONFIGURABLE_SOURCE_CALL_DEPTH, configure_external_intl_data_path,
    intl_data_pack_sha256,
};
pub use serde_v8::{ToJsBuffer, WireValue};
pub use state::OpState;
pub use wasm_api::{
    PureWasmCancellation, PureWasmEntrypoint, PureWasmInstance, PureWasmLogFn, PureWasmModule,
    PureWasmRequest, PureWasmResponse, precompile_wasm_module,
};

pub use precompiled_worker::{
    CompiledPrecompiledWorker, MAX_PRECOMPILED_WORKER_BYTES, PRECOMPILED_WORKER_MAGIC,
    prepare_precompiled_worker, server_module_graph_id,
};
#[cfg(feature = "js-compiler")]
pub use precompiled_worker::{precompile_worker_bundle, prepare_precompiled_source_worker};
#[cfg(feature = "js-compiler")]
pub use runtime::precompile_snapshot_bundle;
