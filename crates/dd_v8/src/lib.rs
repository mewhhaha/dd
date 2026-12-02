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
mod runtime;
pub mod serde_v8;
mod state;
mod wasm_api;

pub use error::Error;
pub use inspector::{InspectorHandle, InspectorSession};
pub use modules::{ModuleCode, ModuleId, ModuleLoader, ModuleSource, ModuleType, NoModules};
pub use ops::{
    AsyncOp, FromV8, InlineResponse, InlineResponseHeaders, JsBuffer, OpDecl, OpError,
    OpErrorClass, OpResult, RawBuffer, SyncOp,
};
pub use platform::{init, set_flags};
pub use runtime::{
    DetachedPendingOp, HibernatedRuntime, HibernationCompression, JsRuntime, JsValue,
    PendingIoTicket, RuntimeHandle, RuntimeOptions, WokenRuntime, bundle_source_sha256,
    has_precompiled_bundle, precompile_snapshot_bundle, reclaim_process_allocator_pages,
    register_precompiled_bundle, register_precompiled_bundle_file,
};
#[cfg(feature = "external-assets")]
pub use scriptw_engine::configure_external_native_path;
pub use scriptw_engine::{
    HostArgument, HttpRequestArguments, HttpRequestEntry, INTL_DATA_PACK_SHA256,
    configure_external_intl_data_path, intl_data_pack_sha256,
};
pub use serde_v8::{ToJsBuffer, WireValue};
pub use state::OpState;
pub use wasm_api::{
    PureWasmCancellation, PureWasmEntrypoint, PureWasmInstance, PureWasmLogFn, PureWasmModule,
    PureWasmRequest, PureWasmResponse, precompile_wasm_module,
};
