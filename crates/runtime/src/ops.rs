use crate::cache::{CacheLookup, CacheRequest, CacheResponse, CacheStore};
use crate::kv::{KvProfileMetricKind, KvProfileSnapshot, KvStore};
use crate::memory::{
    MemoryBatchMutation, MemoryCommandResultWrite, MemoryOutboxEffectWrite,
    MemoryProfileMetricKind, MemoryStore,
};

use crate::service::MemoryExecutionCall;
use bytes::Bytes;
use common::{PlatformError, Result, WorkerInvocation, WorkerOutput};
use dd_v8::{FastSyncOp, FastSyncValue, JsBuffer, OpDecl, OpError, OpState, op_async, op_sync};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify, mpsc, oneshot};

#[path = "ops/cache.rs"]
mod cache_ops;
#[path = "ops/console.rs"]
mod console_ops;
#[path = "ops/handles.rs"]
mod handles;
#[path = "ops/http.rs"]
mod http_ops;
#[path = "ops/kv.rs"]
mod kv_ops;
#[path = "ops/memory.rs"]
mod memory_ops;
#[path = "ops/memory_types.rs"]
mod memory_types;
#[path = "ops/request_control.rs"]
mod request_control_ops;
#[path = "ops/request_control_types.rs"]
mod request_control_types;
#[path = "ops/request.rs"]
mod request_ops;
#[path = "ops/request_types.rs"]
mod request_types;
#[path = "ops/response.rs"]
mod response_ops;

/// Present in `OpState` only while top-level worker module initialization runs.
/// Non-deterministic or side-effecting ops (such as `crypto.randomUUID()` or
/// `console.log()`) flip this flag so the runtime skips per-worker post-init
/// heap snapshotting and re-evaluates the module cleanly per isolate.
#[derive(Default)]
pub(crate) struct WorkerSnapshotTaint(pub(crate) bool);

#[inline]
pub(crate) fn mark_worker_snapshot_tainted(state: &mut OpState) {
    if let Some(taint) = state.try_borrow_mut::<WorkerSnapshotTaint>() {
        taint.0 = true;
    }
}

use self::cache_ops::*;
pub(crate) use self::cache_ops::{CacheLocalL1, PreparedCacheHits};
pub(crate) use self::console_ops::WorkerConsoleSink;
pub use self::console_ops::{WorkerConsoleLevel, WorkerConsoleLine};
use self::console_ops::{op_console_inspect, op_console_table, op_console_write};
pub(crate) use self::handles::{HandleTable, OwnedHandle, OwnedHandleTable};
use self::http_ops::*;
pub(crate) use self::http_ops::{PendingPackedRequestBody, PendingPackedRequestBodySlot};
mod upload;
pub(crate) use self::http_ops::{
    HttpResponseBodies, PreparedFetches, SharedEgressPool, UnscopedFetch,
};
pub(crate) use self::kv_ops::KvLocalL1;
use self::kv_ops::*;
pub(crate) use self::memory_ops::clear_memory_handles;
use self::memory_ops::*;
pub(crate) use self::memory_types::*;
pub(crate) use self::request_control_ops::drain_deferred_local_service_fetches;
use self::request_control_ops::*;
pub(crate) use self::request_control_types::*;
use self::request_ops::*;
pub(crate) use self::request_types::*;
pub(crate) use self::response_ops::IsolateByteBudget;
pub use self::response_ops::ResponseBytePermit;
use self::response_ops::*;
pub(crate) use upload::Uploads;
use upload::*;

static PROCESS_MONO_START: OnceLock<Instant> = OnceLock::new();

#[derive(Clone)]
pub struct IsolateEventSender(pub Rc<dyn Fn(IsolateEventPayload) -> bool>);

#[derive(Clone, Default)]
pub struct MemoryOpenHandleRegistry {
    socket_handles: Arc<StdMutex<HashMap<String, HashSet<String>>>>,
}

impl MemoryOpenHandleRegistry {
    fn owner_key(binding: &str, key: &str) -> String {
        format!("{}:{binding}{key}", binding.len())
    }

    pub fn list_socket_handles(&self, binding: &str, key: &str) -> Vec<String> {
        let owner_key = Self::owner_key(binding, key);
        let mut handles = self
            .socket_handles
            .lock()
            .expect("socket handle registry mutex poisoned")
            .get(&owner_key)
            .map(|values| values.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        handles.sort();
        handles
    }

    pub fn add_socket_handle(&self, binding: &str, key: &str, handle: &str) {
        let owner_key = Self::owner_key(binding, key);
        self.socket_handles
            .lock()
            .expect("socket handle registry mutex poisoned")
            .entry(owner_key)
            .or_default()
            .insert(handle.to_string());
    }

    pub fn remove_socket_handle(&self, binding: &str, key: &str, handle: &str) {
        let owner_key = Self::owner_key(binding, key);
        let mut handles = self
            .socket_handles
            .lock()
            .expect("socket handle registry mutex poisoned");
        let remove_owner = if let Some(values) = handles.get_mut(&owner_key) {
            values.remove(handle);
            values.is_empty()
        } else {
            false
        };
        if remove_owner {
            handles.remove(&owner_key);
        }
    }

    pub fn clear(&self) {
        self.socket_handles
            .lock()
            .expect("socket handle registry mutex poisoned")
            .clear();
    }
}

pub enum IsolateEventPayload {
    Completion {
        request_id: CompactToken,
        completion_token: CompactToken,
        wait_until_count: usize,
        completed_stream_body: Option<Bytes>,
        body_permit: Option<ResponseBytePermit>,
        known_content_type: Option<&'static str>,
        finished_at: Option<Instant>,
        result: Result<WorkerOutput>,
    },
    DirectStreamStart {
        request_id: CompactToken,
        completion_token: CompactToken,
        dispatched_at: Instant,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
        ready: crate::service::local_execution::StreamReplySender,
        transfer: crate::service::direct::DirectInflightTransfer,
    },
    WaitUntilDone {
        request_id: String,
        completion_token: String,
    },
    ResponseStart {
        request_id: String,
        completion_token: String,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
    },
    ResponseChunk {
        request_id: String,
        completion_token: String,
        chunk: Bytes,
        reply: oneshot::Sender<Result<()>>,
    },
    CacheRevalidate(CacheRevalidatePayload),
    MemorySocketClose(MemorySocketCloseEvent),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CacheRevalidatePayload {
    pub(crate) cache_name: String,
    pub(crate) method: String,
    pub(crate) url: String,
    #[serde(default)]
    pub(crate) headers: Vec<(String, String)>,
}

#[derive(Clone, Debug)]
pub(crate) struct RuntimeExecutionLimits {
    pub(crate) max_request_body_bytes: usize,
    pub(crate) max_response_body_bytes: usize,
    pub(crate) max_isolate_heap_bytes: usize,
    pub(crate) max_buffered_response_bytes: usize,
    pub(crate) response_byte_budget: Arc<tokio::sync::Semaphore>,
}

#[derive(Clone, Debug)]
pub(crate) struct WorkerCacheNamespace(pub(crate) String);

/// An op failure JavaScript sees thrown (or a promise rejected with) as an
/// `Error` carrying `error`'s message.
fn js_error(error: impl std::fmt::Display) -> OpError {
    OpError::new(error.to_string())
}

fn emit_isolate_event(
    state: &OpState,
    payload: IsolateEventPayload,
) -> std::result::Result<(), ()> {
    let sender = state.borrow::<IsolateEventSender>();
    if (sender.0)(payload) { Ok(()) } else { Err(()) }
}

fn emit_isolate_event_from_rc(
    state: &Rc<RefCell<OpState>>,
    payload: IsolateEventPayload,
) -> std::result::Result<(), ()> {
    let state = state.borrow();
    emit_isolate_event(&state, payload)
}

pub(crate) fn init_process_clock() {
    let _ = PROCESS_MONO_START.get_or_init(Instant::now);
}

/// Non-zero coarse monotonic milliseconds since process start (`0` = unset).
#[inline]
pub(crate) fn process_mono_ms(instant: Instant) -> u64 {
    let start = *PROCESS_MONO_START.get_or_init(|| instant);
    let ms =
        u64::try_from(instant.saturating_duration_since(start).as_millis()).unwrap_or(u64::MAX - 1);
    ms.saturating_add(1)
}

#[inline]
pub(crate) fn instant_from_mono_ms(mono_ms: u64) -> Option<Instant> {
    if mono_ms == 0 {
        return None;
    }
    let start = *PROCESS_MONO_START.get()?;
    start.checked_add(Duration::from_millis(mono_ms - 1))
}

pub(crate) fn current_time_boundary() -> TimeBoundary {
    current_time_boundary_at(Instant::now())
}

pub(crate) fn current_time_boundary_at(now: Instant) -> TimeBoundary {
    let now_ms = wall_ms();
    let perf_ms = match PROCESS_MONO_START.get() {
        Some(&start) => now.saturating_duration_since(start).as_secs_f64() * 1000.0,
        None => {
            let start = *PROCESS_MONO_START.get_or_init(|| now);
            Instant::now()
                .saturating_duration_since(start)
                .as_secs_f64()
                * 1000.0
        }
    };
    TimeBoundary { now_ms, perf_ms }
}

#[derive(Default)]
pub(crate) struct FrozenClockBoundary(Option<TimeBoundary>);

fn record_frozen_clock(state: &mut OpState, boundary: TimeBoundary) {
    if let Some(slot) = state.try_borrow_mut::<FrozenClockBoundary>() {
        slot.0 = Some(boundary);
    }
}

fn op_time_take_frozen(state: &mut OpState) -> Option<(u64, f64)> {
    let time = state.try_borrow_mut::<FrozenClockBoundary>()?.0.take()?;
    Some((time.now_ms, time.perf_ms))
}

fn time_take_frozen_fast(state: &mut OpState) -> Option<FastSyncValue> {
    let (wall, perf) = op_time_take_frozen(state)?;
    Some(FastSyncValue::NumberPair([wall as f64, perf]))
}

async fn op_time_sleep(_state: Rc<RefCell<OpState>>, millis: u32) {
    tokio::time::sleep(Duration::from_millis(u64::from(millis))).await;
}

/// The host's clock, which the frozen clock moves to at each I/O boundary.
fn op_time_now(_state: &mut OpState) -> TimeBoundary {
    current_time_boundary()
}

/// dd's host ops: request and response plumbing, KV, memory, and cache.
///
/// Each is named `op_<domain>_<object>_<verb>`, without the object where the
/// domain is the object. A verb means one thing throughout: `close` ends a
/// handle JavaScript owns, `cancel` aborts work in flight, and `take`
/// consumes a stored value, which is gone afterwards.
pub(crate) fn runtime_ops() -> Vec<OpDecl> {
    let ops = vec![
        op_sync!(op_console_write),
        op_sync!(op_console_inspect),
        op_sync!(op_console_table),
        op_async!(op_time_sleep),
        op_sync!(op_time_now),
        op_sync!(op_time_take_frozen).with_fast_sync(FastSyncOp::NumberPair(time_take_frozen_fast)),
        op_sync!(op_worker_deployment_take),
        op_sync!(op_request_invocation_take),
        OpDecl::async_byte_read("op_request_body_read", op_request_body_read),
        op_sync!(op_request_body_close),
        op_sync!(op_request_context_cancel),
        op_sync!(op_request_context_close),
        op_sync!(op_request_wait_until_register),
        op_sync!(op_request_wait_until_finish),
        op_sync!(op_response_start),
        op_async!(op_response_write),
        op_async!(op_response_forward),
        op_sync!(op_response_complete),
        op_sync!(op_response_complete_inline).with_inline_response(|state, response| {
            Some(complete_buffered_inline(state, response))
        }),
        op_sync!(op_try_response_complete_stream_inline)
            .with_inline_response(try_complete_stream_inline),
        op_sync!(op_try_response_complete_prepared_inline),
        op_sync!(op_response_complete_inline_bytes).with_inline_response(|state, response| {
            Some(complete_buffered_inline(state, response))
        }),
        op_sync!(op_response_fail),
        op_sync!(op_http_body_store),
        op_sync!(op_http_body_store_text),
        op_async!(op_http_body_from_native),
        op_sync!(op_http_body_take),
        op_sync!(op_http_body_take_text),
        op_sync!(op_take_pending_request_body)
            .with_fast_sync(FastSyncOp::Text0(take_pending_request_body_fast)),
        OpDecl::async_byte_read("op_http_body_take_async", op_http_body_take_async),
        op_sync!(op_http_headers_store),
        op_sync!(op_http_headers_take),
        op_async!(op_http_prepare),
        op_sync!(op_upload_store),
        op_sync!(op_upload_begin),
        op_sync!(op_upload_append),
        op_sync!(op_upload_finish),
        op_async!(op_upload_incoming),
        op_async!(op_upload_response),
        op_sync!(op_http_body_drop),
        op_async!(op_http_redirect),
        op_sync!(op_http_fetch_close),
        op_async!(op_http_fetch),
        op_async!(op_http_fetch_unscoped),
        OpDecl::async_byte_read("op_http_response_read", op_http_response_read),
        op_async!(op_http_response_take_text),
        op_async!(op_http_response_take_bytes),
        op_sync!(op_http_response_close),
        op_async!(op_service_binding_fetch),
        op_sync!(op_service_binding_fetch_local_start).with_fast_sync(FastSyncOp::Str3U32x2(
            op_service_binding_fetch_local_start_fast,
        )),
        op_sync!(op_service_binding_abort),
        op_sync!(op_cache_match_hot).with_fast_sync(FastSyncOp::Str3U32x2(cache_match_fast)),
        op_sync!(op_cache_hit_materialize),
        op_sync!(op_cache_hit_drop).with_fast_sync(FastSyncOp::U32(cache_hit_drop_fast)),
        op_sync!(op_try_response_complete_cache_hit_done)
            .with_fast_sync(FastSyncOp::U32x5(try_response_complete_cache_hit_fast)),
        op_async!(op_cache_match),
        op_async!(op_cache_put),
        op_async!(op_cache_delete),
        op_sync!(op_cache_revalidate),
        op_sync!(op_kv_get_cached).with_fast_sync(FastSyncOp::Str2(kv_get_cached_fast)),
        op_async!(op_kv_get),
        op_async!(op_kv_put),
        op_async!(op_kv_put_bytes),
        op_async!(op_kv_delete),
        op_async!(op_kv_list),
        op_sync!(op_kv_profile_record),
        op_sync!(op_kv_profile_take),
        op_sync!(op_kv_profile_reset),
        op_async!(op_memory_lease_acquire),
        op_sync!(op_memory_atomic_begin_cached),
        op_async!(op_memory_atomic_begin),
        op_sync!(op_memory_request_scope_close),
        op_sync!(op_memory_bytes_take),
        op_sync!(op_memory_read_begin_cached)
            .with_fast_sync(FastSyncOp::U32Str2(memory_read_begin_fast)),
        op_async!(op_memory_read_begin),
        op_sync!(op_memory_read_get_fast).with_fast_sync(FastSyncOp::U32Str(memory_read_get_fast)),
        op_sync!(op_memory_read_get),
        op_sync!(op_memory_read_list),
        op_sync!(op_memory_read_close).with_fast_sync(FastSyncOp::U32(memory_read_close_fast)),
        op_async!(op_memory_batch_begin),
        op_sync!(op_memory_batch_get_fast),
        op_sync!(op_memory_batch_get),
        op_sync!(op_memory_batch_list),
        op_sync!(op_memory_batch_write),
        op_sync!(op_memory_batch_write_utf8),
        op_sync!(op_memory_batch_emit),
        op_sync!(op_memory_batch_accept),
        op_sync!(op_memory_batch_command_result_set),
        op_sync!(op_memory_batch_finish_readonly_sync),
        op_async!(op_memory_batch_apply),
        op_async!(op_memory_batch_apply_and_close),
        op_sync!(op_memory_batch_close),
        op_async!(op_memory_command_begin),
        op_sync!(op_memory_command_close),
        op_sync!(op_memory_socket_list),
        op_async!(op_memory_socket_close),
        op_sync!(op_memory_profile_record),
        op_sync!(op_memory_profile_take),
        op_sync!(op_memory_profile_reset),
    ];
    // The runtime's tests use these to observe host handle tables and fail a memory batch.
    #[cfg(test)]
    let ops = ops
        .into_iter()
        .chain([
            op_sync!(op_test_memory_batch_begin_fail),
            op_sync!(op_test_host_handle_counts),
        ])
        .collect();
    ops
}

#[cfg(test)]
fn op_test_host_handle_counts(state: &mut OpState) -> (usize, usize, usize, usize) {
    let bodies = state.borrow::<HttpPreparedBodies>();
    let headers = state.borrow::<HttpPreparedHeaders>();
    let aborts = state.borrow::<ServiceFetchAborts>();
    (
        bodies.active_count(),
        bodies.retained_bytes(),
        headers.active_count(),
        aborts.active_count(),
    )
}

pub fn register_request_body_stream(
    state: &mut OpState,
    receiver: RequestBodyReceiver,
    max_bytes: usize,
) -> u32 {
    state
        .borrow_mut::<RequestBodyStreams>()
        .insert(Arc::new(RequestBodyStream::new(receiver, max_bytes)))
}

pub fn register_request_invocation(state: &mut OpState, payload: WorkerRequestPayload) -> u32 {
    state
        .borrow_mut::<RequestInvocationHandles>()
        .insert(payload)
}

pub fn clear_request_invocation(state: &mut OpState, handle: u32) {
    if let Some(payload) = state
        .borrow_mut::<RequestInvocationHandles>()
        .remove(handle)
    {
        state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(payload.request_headers_handle);
        state
            .borrow_mut::<HttpPreparedBodies>()
            .take(payload.request_body_handle);
    }
}

pub fn register_worker_deployment_config(
    state: &mut OpState,
    payload: WorkerDeploymentPayload,
) -> u32 {
    state
        .borrow_mut::<WorkerDeploymentHandles>()
        .insert(payload)
}

pub fn clear_worker_deployment_config(state: &mut OpState, handle: u32) {
    state.borrow_mut::<WorkerDeploymentHandles>().remove(handle);
}

pub fn register_memory_request_scope(
    state: &mut OpState,
    namespace: String,
    memory_key: String,
    owner_epoch: i64,
) -> u32 {
    state
        .borrow_mut::<MemoryRequestScopes>()
        .insert(MemoryRequestScope {
            request_context_handle: 0,
            lease: None,
            namespace,
            memory_key,
            owner_epoch,
        })
}

#[cfg(test)]
pub fn register_request_secret_context(
    state: &mut OpState,
    execution: RequestExecutionContext,
) -> u32 {
    register_request_secret_context_opt(state, Some(execution))
}

pub fn register_request_secret_context_opt(
    state: &mut OpState,
    execution: Option<RequestExecutionContext>,
) -> u32 {
    let context = match execution {
        Some(execution) => RequestSecretContext::new(execution),
        None => RequestSecretContext::new_inherited(),
    };
    state.borrow_mut::<RequestSecretContexts>().insert(context)
}

pub fn register_active_request_context(
    state: &mut OpState,
    request_id: impl Into<CompactToken>,
    completion_token: impl Into<CompactToken>,
    request_context_handle: u32,
) -> u32 {
    state
        .borrow_mut::<ActiveRequestContextHandles>()
        .insert(ActiveRequestContext {
            request_context_handle,
            completion_handle: 0,
            request_id: request_id.into(),
            completion_token: completion_token.into(),
            wait_until_count: 0,
            wait_until_done_sent: false,
        })
}

pub fn active_request_context_handle_for_request(state: &OpState, request_id: &str) -> Option<u32> {
    state
        .borrow::<ActiveRequestContextHandles>()
        .get_request(request_id)
}

pub fn active_request_context_for_completion(
    state: &OpState,
    completion_handle: u32,
) -> Option<ActiveRequestContext> {
    state
        .borrow::<ActiveRequestContextHandles>()
        .get_completion(completion_handle)
        .cloned()
}

pub fn clear_request_body_stream(state: &mut OpState, stream_handle: u32) {
    if let Some(stream) = state
        .borrow_mut::<RequestBodyStreams>()
        .remove(stream_handle)
    {
        stream.cancel();
    }
}

pub fn clear_memory_request_scope(state: &mut OpState, memory_scope_handle: u32) {
    state
        .borrow_mut::<MemoryRequestScopes>()
        .remove(memory_scope_handle);
}

pub fn clear_request_secret_context(state: &mut OpState, request_context_handle: u32) {
    clear_uploads(state, request_context_handle);
    clear_prepared_fetches(state, request_context_handle);
    state
        .borrow_mut::<MemoryRequestScopes>()
        .retain(|scope| scope.request_context_handle != request_context_handle);
    state
        .borrow_mut::<ActiveRequestContextHandles>()
        .remove_handle(request_context_handle);
    if let Some(direct_replies) =
        state.try_borrow_mut::<crate::service::direct::DirectRequestReplies>()
    {
        direct_replies.clear_request_context(request_context_handle);
    }
    drop(
        state
            .borrow_mut::<RequestSecretContexts>()
            .remove(request_context_handle),
    );
}

pub fn cancel_request_secret_context(state: &mut OpState, request_context_handle: u32) {
    if let Some(context) = state
        .borrow::<RequestSecretContexts>()
        .get(request_context_handle)
    {
        context.cancel();
    }
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{EgressAllowHost, is_egress_url_allowed, parse_egress_allow_host};

    #[test]
    fn parse_egress_allow_host_supports_exact_and_port_rules() {
        assert_eq!(
            parse_egress_allow_host("api.example.com"),
            Some(EgressAllowHost {
                host: "api.example.com".to_string(),
                wildcard: false,
                port: None,
                allow_private: false,
            })
        );
        assert_eq!(
            parse_egress_allow_host("api.example.com:8443"),
            Some(EgressAllowHost {
                host: "api.example.com".to_string(),
                wildcard: false,
                port: Some(8443),
                allow_private: false,
            })
        );
        assert_eq!(
            parse_egress_allow_host("*.example.com:8443"),
            Some(EgressAllowHost {
                host: "example.com".to_string(),
                wildcard: true,
                port: Some(8443),
                allow_private: false,
            })
        );
        assert_eq!(
            parse_egress_allow_host("private:[::1]:8080"),
            Some(EgressAllowHost {
                host: "::1".to_string(),
                wildcard: false,
                port: Some(8080),
                allow_private: true,
            })
        );
    }

    #[test]
    fn egress_url_rules_require_matching_port() {
        let allowed = vec![parse_egress_allow_host("api.example.com").expect("allow host")];
        let https_default = reqwest::Url::parse("https://api.example.com/path").expect("url");
        let https_alt = reqwest::Url::parse("https://api.example.com:8443/path").expect("url");
        assert!(is_egress_url_allowed(&https_default, &allowed));
        assert!(!is_egress_url_allowed(&https_alt, &allowed));
    }

    #[test]
    fn egress_url_rules_support_explicit_ports_and_wildcards() {
        let allowed = vec![
            parse_egress_allow_host("api.example.com:8443").expect("exact allow host"),
            parse_egress_allow_host("*.internal.example.com").expect("wildcard allow host"),
        ];
        let exact = reqwest::Url::parse("https://api.example.com:8443/path").expect("url");
        let wildcard_ok =
            reqwest::Url::parse("https://svc.internal.example.com/path").expect("url");
        let wildcard_bad =
            reqwest::Url::parse("https://svc.internal.example.com:8443/path").expect("url");
        assert!(is_egress_url_allowed(&exact, &allowed));
        assert!(is_egress_url_allowed(&wildcard_ok, &allowed));
        assert!(!is_egress_url_allowed(&wildcard_bad, &allowed));
    }

    #[test]
    fn egress_url_rules_reject_non_public_literal_addresses() {
        let allow = [
            "127.0.0.1",
            "169.254.169.254",
            "10.0.0.1",
            "::1",
            "fd00::1",
            "::ffff:127.0.0.1",
            "1.1.1.1",
        ]
        .into_iter()
        .map(|host| parse_egress_allow_host(host).expect("allow rule"))
        .collect::<Vec<_>>();
        for url in [
            "http://127.0.0.1/",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/",
            "http://[::1]/",
            "http://[fd00::1]/",
            "http://[::ffff:127.0.0.1]/",
        ] {
            let url = reqwest::Url::parse(url).expect("url");
            assert!(!is_egress_url_allowed(&url, &allow), "allowed {url}");
        }
        let public = reqwest::Url::parse("https://1.1.1.1/").expect("url");
        assert!(is_egress_url_allowed(&public, &allow));
    }
}
