//! Lock-free per-isolate direct dispatch and inline completion fast path.
//!
//! Each eligible worker generation publishes an immutable [`DirectPool`] via
//! `ArcSwapOption` on its `WorkerRoute`. Public bodyless `GET`/`HEAD` requests
//! pick an isolate lock-free (preferring the current thread's parked local
//! isolate, otherwise power-of-two least-loaded), hand a [`DirectReplyHandle`]
//! straight to the isolate's thread-local `OpState`, and complete inline on the
//! isolate thread without locking `IdleScheduler` or touching `WorkerManager`.

use super::isolate::{IsolateCommand, IsolateExecutePayload};
use super::local_execution::{self, StreamReplySender};
use super::*;
use crate::ops::{CompactToken, ResponseBytePermit};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

#[repr(align(64))]
struct CachePadded<T>(T);

/// Per-isolate lock-free direct execution state shared between the isolate
/// thread, HTTP threads, and `WorkerManager`.
pub(crate) struct DirectIsolate {
    pub(in crate::service) sender: mpsc::Sender<IsolateCommand>,
    accepting: AtomicBool,
    inflight: CachePadded<AtomicUsize>,
    wait_until: CachePadded<AtomicUsize>,
    served_requests: CachePadded<AtomicU64>,
    last_activity_ms: AtomicU64,
    last_progress_ms: AtomicU64,
    failure_error: StdMutex<Option<PlatformError>>,
}

impl DirectIsolate {
    pub(in crate::service) fn new(sender: mpsc::Sender<IsolateCommand>) -> Arc<Self> {
        Arc::new(Self {
            sender,
            accepting: AtomicBool::new(false),
            inflight: CachePadded(AtomicUsize::new(0)),
            wait_until: CachePadded(AtomicUsize::new(0)),
            served_requests: CachePadded(AtomicU64::new(0)),
            last_activity_ms: AtomicU64::new(0),
            last_progress_ms: AtomicU64::new(0),
            failure_error: StdMutex::new(None),
        })
    }

    #[inline]
    pub(in crate::service) fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
    }

    #[inline]
    pub(in crate::service) fn set_accepting(&self, accepting: bool) {
        self.accepting.store(accepting, Ordering::SeqCst);
    }

    /// Atomically reserves a direct in-flight slot if accepting and below
    /// `max_inflight`. Returns the previous in-flight count on success.
    #[inline]
    pub(in crate::service) fn try_enter(&self, max_inflight: usize, now_ms: u64) -> Option<usize> {
        if !self.accepting.load(Ordering::Acquire) {
            return None;
        }
        let mut current = self.inflight.0.load(Ordering::Acquire);
        loop {
            if current >= max_inflight {
                return None;
            }
            match self.inflight.0.compare_exchange_weak(
                current,
                current + 1,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        // Dekker re-check against `set_accepting(false)` during retirement/scale-down.
        if !self.accepting.load(Ordering::SeqCst) {
            self.inflight.0.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        if current == 0 {
            self.last_progress_ms.store(now_ms, Ordering::Release);
        }
        self.served_requests.0.fetch_add(1, Ordering::Relaxed);
        Some(current)
    }

    #[inline]
    pub(in crate::service) fn rollback_enter(&self) {
        self.inflight.0.fetch_sub(1, Ordering::SeqCst);
        self.served_requests.0.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn finish_direct(&self, finished_at: Instant) {
        let now_ms = crate::ops::process_mono_ms(finished_at);
        self.last_progress_ms.store(now_ms, Ordering::Release);
        self.last_activity_ms.store(now_ms, Ordering::Release);
        self.inflight.0.fetch_sub(1, Ordering::SeqCst);
    }

    #[inline]
    pub(in crate::service) fn release_transferred_inflight(&self) {
        self.inflight.0.fetch_sub(1, Ordering::SeqCst);
    }

    #[inline]
    pub(crate) fn enter_wait_until(&self) {
        self.wait_until.0.fetch_add(1, Ordering::SeqCst);
    }

    #[inline]
    pub(crate) fn finish_wait_until(&self, now: Instant) {
        let now_ms = crate::ops::process_mono_ms(now);
        self.last_progress_ms.store(now_ms, Ordering::Release);
        self.last_activity_ms.store(now_ms, Ordering::Release);
        self.wait_until.0.fetch_sub(1, Ordering::SeqCst);
    }

    #[inline]
    pub(in crate::service) fn direct_inflight(&self) -> usize {
        self.inflight.0.load(Ordering::SeqCst)
    }

    #[inline]
    pub(in crate::service) fn direct_wait_until(&self) -> usize {
        self.wait_until.0.load(Ordering::SeqCst)
    }

    #[inline]
    pub(in crate::service) fn is_direct_idle(&self) -> bool {
        self.direct_inflight() == 0 && self.direct_wait_until() == 0
    }

    #[inline]
    pub(in crate::service) fn served_requests(&self) -> u64 {
        self.served_requests.0.load(Ordering::Relaxed)
    }

    #[inline]
    pub(in crate::service) fn last_used_instant(&self, fallback: Instant) -> Instant {
        let ms = self.last_activity_ms.load(Ordering::Acquire);
        match crate::ops::instant_from_mono_ms(ms) {
            Some(direct_instant) => fallback.max(direct_instant),
            None => fallback,
        }
    }

    #[inline]
    pub(in crate::service) fn is_stalled(&self, now_ms: u64, wall_timeout_ms: u64) -> bool {
        if self.is_direct_idle() {
            return false;
        }
        let progress = self.last_progress_ms.load(Ordering::Acquire);
        progress > 0 && now_ms.saturating_sub(progress) >= wall_timeout_ms
    }

    pub(in crate::service) fn set_failure(&self, error: PlatformError) {
        let mut slot = self
            .failure_error
            .lock()
            .expect("direct isolate failure mutex poisoned");
        if slot.is_none() {
            *slot = Some(error);
        }
    }

    pub(crate) fn failure(&self) -> Option<PlatformError> {
        self.failure_error
            .lock()
            .expect("direct isolate failure mutex poisoned")
            .clone()
    }

    pub(crate) fn abort_request(&self, runtime_request_id: String) {
        if let Err(mpsc::error::TrySendError::Full(cmd)) = self
            .sender
            .try_send(IsolateCommand::Abort { runtime_request_id })
        {
            let sender = self.sender.clone();
            tokio::spawn(async move {
                let _ = sender.send(cmd).await;
            });
        }
    }
}

/// Transfers one reserved direct in-flight slot from a `DirectReplyHandle` to
/// `WorkerManager` when a direct request promotes to chunked streaming.
/// Dropping without calling [`Self::consume`] safely releases the slot.
pub(crate) struct DirectInflightTransfer {
    isolate: Option<Arc<DirectIsolate>>,
}

impl DirectInflightTransfer {
    pub(crate) fn new(isolate: Arc<DirectIsolate>) -> Self {
        Self {
            isolate: Some(isolate),
        }
    }

    pub(in crate::service) fn consume(mut self) {
        if let Some(isolate) = self.isolate.take() {
            isolate.release_transferred_inflight();
        }
    }
}

impl Drop for DirectInflightTransfer {
    fn drop(&mut self) {
        if let Some(isolate) = self.isolate.take() {
            isolate.finish_direct(Instant::now());
        }
    }
}

/// Owned by the isolate's thread-local `OpState` for a direct-dispatched
/// request. Delivers inline responses straight to the waiting HTTP stream
/// without touching `IdleScheduler` or `WorkerManager`.
pub(crate) struct DirectReplyHandle {
    ready: Option<StreamReplySender>,
    isolate: Arc<DirectIsolate>,
    dispatched_at: Instant,
    wall_timeout: Duration,
    disarmed: bool,
}

impl DirectReplyHandle {
    pub(in crate::service) fn new(
        ready: StreamReplySender,
        isolate: Arc<DirectIsolate>,
        dispatched_at: Instant,
        wall_timeout: Duration,
    ) -> Self {
        Self {
            ready: Some(ready),
            isolate,
            dispatched_at,
            wall_timeout,
            disarmed: false,
        }
    }

    #[inline]
    pub(crate) fn isolate(&self) -> &Arc<DirectIsolate> {
        &self.isolate
    }

    #[inline]
    pub(crate) fn dispatched_at(&self) -> Instant {
        self.dispatched_at
    }

    #[inline]
    pub(crate) fn wall_timeout(&self) -> Duration {
        self.wall_timeout
    }

    /// Delivers a completed inline streamed response directly on the isolate
    /// thread and marks local synchronous delivery when applicable.
    pub(crate) fn complete_inline(
        mut self,
        status: u16,
        headers: Vec<(String, String)>,
        known_content_type: Option<&'static str>,
        body: Bytes,
        body_permit: Option<ResponseBytePermit>,
        finished_at: Instant,
    ) -> bool {
        self.disarmed = true;
        self.isolate.finish_direct(finished_at);
        let Some(ready) = self.ready.take() else {
            return false;
        };
        if finished_at.saturating_duration_since(self.dispatched_at) >= self.wall_timeout {
            let _ = ready.send(Err(PlatformError::runtime(format!(
                "request exceeded wall-time limit of {}ms; isolate retired",
                self.wall_timeout.as_millis()
            ))));
            return false;
        }
        let output = WorkerStreamOutput {
            status,
            headers,
            shared_headers: None,
            known_content_type,
            body: WorkerStreamBody::completed_admitted(body, body_permit),
        };
        let delivered = ready.send_local_sync(Ok(output)).is_ok();
        if delivered {
            local_execution::mark_delivered(finished_at);
        }
        delivered
    }

    pub(crate) fn complete_inline_shared(
        mut self,
        status: u16,
        shared_headers: Option<Arc<[(String, String)]>>,
        body: Bytes,
        body_permit: Option<ResponseBytePermit>,
        finished_at: Instant,
    ) -> bool {
        self.disarmed = true;
        self.isolate.finish_direct(finished_at);
        let Some(ready) = self.ready.take() else {
            return false;
        };
        if finished_at.saturating_duration_since(self.dispatched_at) >= self.wall_timeout {
            let _ = ready.send(Err(PlatformError::runtime(format!(
                "request exceeded wall-time limit of {}ms; isolate retired",
                self.wall_timeout.as_millis()
            ))));
            return false;
        }
        let output = WorkerStreamOutput {
            status,
            headers: Vec::new(),
            shared_headers,
            known_content_type: None,
            body: WorkerStreamBody::completed_admitted(body, body_permit),
        };
        let delivered = ready.send_local_sync(Ok(output)).is_ok();
        if delivered {
            local_execution::mark_delivered(finished_at);
        }
        delivered
    }

    pub(crate) fn complete_buffered(mut self, output: WorkerOutput, finished_at: Instant) {
        self.disarmed = true;
        self.isolate.finish_direct(finished_at);
        let Some(ready) = self.ready.take() else {
            return;
        };
        if finished_at.saturating_duration_since(self.dispatched_at) >= self.wall_timeout {
            let _ = ready.send(Err(PlatformError::runtime(format!(
                "request exceeded wall-time limit of {}ms; isolate retired",
                self.wall_timeout.as_millis()
            ))));
            return;
        }
        let stream_output = WorkerStreamOutput {
            status: output.status,
            headers: output.headers,
            shared_headers: None,
            known_content_type: None,
            body: WorkerStreamBody::completed_admitted(Bytes::from(output.body), None),
        };
        if ready.send_local_sync(Ok(stream_output)).is_ok() {
            local_execution::mark_delivered(finished_at);
        }
    }

    pub(crate) fn fail(mut self, error: PlatformError) {
        self.disarmed = true;
        self.isolate.finish_direct(Instant::now());
        if let Some(ready) = self.ready.take() {
            let error = self.isolate.failure().unwrap_or(error);
            let _ = ready.send(Err(error));
        }
    }

    pub(crate) fn promote_to_stream(
        mut self,
    ) -> Option<(StreamReplySender, DirectInflightTransfer, Instant)> {
        self.disarmed = true;
        let ready = self.ready.take()?;
        let transfer = DirectInflightTransfer::new(Arc::clone(&self.isolate));
        Some((ready, transfer, self.dispatched_at))
    }
}

impl Drop for DirectReplyHandle {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        self.disarmed = true;
        self.isolate.finish_direct(Instant::now());
        if let Some(ready) = self.ready.take() {
            let error = self
                .isolate
                .failure()
                .unwrap_or_else(|| PlatformError::internal("isolate exited"));
            let _ = ready.send(Err(error));
        }
    }
}

struct DirectRequestEntry {
    request_context_handle: u32,
    reply: Option<DirectReplyHandle>,
    wait_until_isolate: Option<Arc<DirectIsolate>>,
}

impl Drop for DirectRequestEntry {
    fn drop(&mut self) {
        // Drop reply first so in-flight drops cleanly, then release any pending waitUntil.
        drop(self.reply.take());
        if let Some(isolate) = self.wait_until_isolate.take() {
            isolate.finish_wait_until(Instant::now());
        }
    }
}

/// Isolate-local table of active direct replies and direct `waitUntil`
/// leases keyed by `completion_handle`. Keeps a zero-allocation inline single
/// slot for the common 1-in-flight-per-isolate case.
#[derive(Default)]
pub(crate) struct DirectRequestReplies {
    slot: Option<(u32, DirectRequestEntry)>,
    entries: HashMap<u32, DirectRequestEntry>,
}

impl DirectRequestReplies {
    pub(crate) fn insert(
        &mut self,
        completion_handle: u32,
        request_context_handle: u32,
        reply: DirectReplyHandle,
    ) {
        let entry = DirectRequestEntry {
            request_context_handle,
            reply: Some(reply),
            wait_until_isolate: None,
        };
        if self.slot.is_none() && self.entries.is_empty() {
            self.slot = Some((completion_handle, entry));
            return;
        }
        if let Some((key, existing)) = self.slot.take() {
            self.entries.insert(key, existing);
        }
        self.entries.insert(completion_handle, entry);
    }

    /// Takes the direct reply handle for `completion_handle`. If
    /// `has_wait_until` is true, records an active direct `waitUntil` lease on
    /// the isolate so it stays pinned until `op_request_wait_until_finish` runs.
    pub(crate) fn take_reply(
        &mut self,
        completion_handle: u32,
        has_wait_until: bool,
    ) -> Option<DirectReplyHandle> {
        if let Some((key, entry)) = &mut self.slot {
            if *key != completion_handle {
                return None;
            }
            let reply = entry.reply.take()?;
            if has_wait_until {
                reply.isolate().enter_wait_until();
                entry.wait_until_isolate = Some(Arc::clone(reply.isolate()));
            } else if entry.wait_until_isolate.is_none() {
                self.slot = None;
            }
            return Some(reply);
        }
        let entry = self.entries.get_mut(&completion_handle)?;
        let reply = entry.reply.take()?;
        let remove = if has_wait_until {
            reply.isolate().enter_wait_until();
            entry.wait_until_isolate = Some(Arc::clone(reply.isolate()));
            false
        } else {
            entry.wait_until_isolate.is_none()
        };
        if remove {
            self.entries.remove(&completion_handle);
            self.maybe_demote_to_slot();
        }
        Some(reply)
    }

    /// Releases a direct `waitUntil` lease. Returns `true` if the completion
    /// belonged to a direct request (so the caller should skip emitting a
    /// `WaitUntilDone` event to `WorkerManager`).
    pub(crate) fn finish_wait_until(&mut self, completion_handle: u32) -> bool {
        if let Some((key, entry)) = &mut self.slot {
            if *key != completion_handle {
                return false;
            }
            if let Some(isolate) = entry.wait_until_isolate.take() {
                isolate.finish_wait_until(Instant::now());
                if entry.reply.is_none() {
                    self.slot = None;
                }
                return true;
            }
            return false;
        }
        let Some(entry) = self.entries.get_mut(&completion_handle) else {
            return false;
        };
        if let Some(isolate) = entry.wait_until_isolate.take() {
            isolate.finish_wait_until(Instant::now());
            if entry.reply.is_none() {
                self.entries.remove(&completion_handle);
                self.maybe_demote_to_slot();
            }
            return true;
        }
        false
    }

    /// Removes any direct reply entry owned by `request_context_handle`.
    pub(crate) fn clear_request_context(&mut self, request_context_handle: u32) {
        if let Some((_, entry)) = &self.slot {
            if entry.request_context_handle == request_context_handle {
                self.slot = None;
            }
            return;
        }
        if self.entries.is_empty() {
            return;
        }
        self.entries
            .retain(|_, entry| entry.request_context_handle != request_context_handle);
        self.maybe_demote_to_slot();
    }

    /// Returns any direct requests whose wall-time deadline has elapsed.
    pub(crate) fn expire_overdue(&mut self, now: Instant) -> Vec<(u32, PlatformError)> {
        let mut expired = Vec::new();
        if let Some((_, entry)) = &mut self.slot {
            if let Some(reply) = entry.reply.as_ref()
                && now.saturating_duration_since(reply.dispatched_at()) >= reply.wall_timeout()
            {
                let err = PlatformError::runtime(format!(
                    "request exceeded wall-time limit of {}ms; isolate retired",
                    reply.wall_timeout().as_millis()
                ));
                if let Some(reply) = entry.reply.take() {
                    reply.fail(err.clone());
                }
                expired.push((entry.request_context_handle, err));
                if entry.wait_until_isolate.is_none() {
                    self.slot = None;
                }
            }
            return expired;
        }
        self.entries.retain(|_, entry| {
            let Some(reply) = entry.reply.as_ref() else {
                return true;
            };
            if now.saturating_duration_since(reply.dispatched_at()) < reply.wall_timeout() {
                return true;
            }
            let err = PlatformError::runtime(format!(
                "request exceeded wall-time limit of {}ms; isolate retired",
                reply.wall_timeout().as_millis()
            ));
            if let Some(reply) = entry.reply.take() {
                reply.fail(err.clone());
            }
            expired.push((entry.request_context_handle, err));
            entry.wait_until_isolate.is_some()
        });
        self.maybe_demote_to_slot();
        expired
    }

    fn maybe_demote_to_slot(&mut self) {
        if self.slot.is_none() && self.entries.len() == 1 {
            self.slot = self.entries.drain().next();
        }
    }
}

/// Maximum buffered request body size eligible for lock-free direct dispatch.
pub(in crate::service) const MAX_DIRECT_BODY_BYTES: usize = 64 * 1024;

#[inline]
pub(in crate::service) fn is_direct_eligible_request(request: &WorkerInvocation) -> bool {
    match request.method.as_str() {
        "GET" | "HEAD" => request.body.is_empty(),
        "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS" => {
            request.body.len() <= MAX_DIRECT_BODY_BYTES
        }
        _ => false,
    }
}

/// Immutable per-generation lock-free direct dispatch table published via
/// `ArcSwapOption` on `WorkerRoute`.
pub(in crate::service) struct DirectPool {
    pub(in crate::service) worker_name: Arc<str>,
    pub(in crate::service) generation: u64,
    pub(in crate::service) catalog_entry: Arc<AssetCatalogEntry>,
    pub(in crate::service) max_inflight: usize,
    pub(in crate::service) max_request_body_bytes: usize,
    pub(in crate::service) max_response_body_bytes: usize,
    pub(in crate::service) request_wall_timeout: Duration,
    pub(in crate::service) enabled: AtomicBool,
    pub(in crate::service) scale_up_allowed: bool,
    scale_up_requested: AtomicBool,
    local_contended: AtomicBool,
    busy_streak: AtomicU32,
    pub(in crate::service) isolates: Box<[Arc<DirectIsolate>]>,
}

pub(in crate::service) struct DirectDispatchSuccess {
    pub(in crate::service) isolate: Arc<DirectIsolate>,
    pub(in crate::service) request_scale_up: bool,
    pub(in crate::service) deferred_local: bool,
}

impl DirectPool {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::service) fn new(
        worker_name: Arc<str>,
        generation: u64,
        catalog_entry: Arc<AssetCatalogEntry>,
        max_inflight: usize,
        max_request_body_bytes: usize,
        max_response_body_bytes: usize,
        request_wall_timeout: Duration,
        scale_up_allowed: bool,
        isolates: Vec<Arc<DirectIsolate>>,
    ) -> Self {
        Self {
            worker_name,
            generation,
            catalog_entry,
            max_inflight,
            max_request_body_bytes,
            max_response_body_bytes,
            request_wall_timeout,
            enabled: AtomicBool::new(true),
            scale_up_allowed,
            scale_up_requested: AtomicBool::new(false),
            local_contended: AtomicBool::new(false),
            busy_streak: AtomicU32::new(0),
            isolates: isolates.into_boxed_slice(),
        }
    }

    #[inline]
    pub(in crate::service) fn disable(&self) {
        self.enabled.store(false, Ordering::SeqCst);
    }

    pub(in crate::service) fn matches_topology(
        &self,
        generation: u64,
        catalog_entry: &Arc<AssetCatalogEntry>,
        max_inflight: usize,
        scale_up_allowed: bool,
        isolates: &[Arc<DirectIsolate>],
    ) -> bool {
        self.enabled.load(Ordering::Acquire)
            && self.generation == generation
            && Arc::ptr_eq(&self.catalog_entry, catalog_entry)
            && self.max_inflight == max_inflight
            && self.scale_up_allowed == scale_up_allowed
            && self.isolates.len() == isolates.len()
            && self
                .isolates
                .iter()
                .zip(isolates.iter())
                .all(|(left, right)| Arc::ptr_eq(left, right))
    }

    #[allow(clippy::result_large_err)]
    pub(in crate::service) fn try_dispatch(
        &self,
        target: &InvocationTarget,
        runtime_request_id: CompactToken,
        request: WorkerInvocation,
        ready: StreamReplySender,
    ) -> std::result::Result<DirectDispatchSuccess, (WorkerInvocation, StreamReplySender)> {
        let route = match target {
            InvocationTarget::Public(route) => Some(route),
            InvocationTarget::Worker(_) => None,
        };
        self.try_dispatch_with_route(route, runtime_request_id, request, ready)
    }

    #[allow(clippy::result_large_err)]
    pub(in crate::service) fn try_dispatch_with_route(
        &self,
        route: Option<&PublicWorkerRoute>,
        runtime_request_id: CompactToken,
        request: WorkerInvocation,
        ready: StreamReplySender,
    ) -> std::result::Result<DirectDispatchSuccess, (WorkerInvocation, StreamReplySender)> {
        if !self.enabled.load(Ordering::Acquire)
            || self.isolates.is_empty()
            || !is_direct_eligible_request(&request)
            || request.body.len() > self.max_request_body_bytes
            || tracing::enabled!(Level::DEBUG)
            || tracing::enabled!(target: "runtime::service::dispatch::pool", Level::DEBUG)
        {
            return Err((request, ready));
        }
        if let Some(route) = route
            && !route.matches_catalog(&self.catalog_entry)
        {
            return Err((request, ready));
        }

        let dispatched_at = Instant::now();
        let now_ms = crate::ops::process_mono_ms(dispatched_at);

        // Fast path 1: If running on an isolate's own HTTP lane thread and that
        // isolate belongs to this worker generation and is parked, execute
        // synchronously in place with zero cross-thread hops or allocations.
        if let Some((local_isolate, direct_isolate)) =
            local_execution::available_direct(&self.worker_name, self.generation)
            && direct_isolate.sender.capacity() == direct_isolate.sender.max_capacity()
            && let Some(prev_inflight) = direct_isolate.try_enter(self.max_inflight, now_ms)
        {
            if !self.enabled.load(Ordering::SeqCst) {
                direct_isolate.rollback_enter();
                return Err((request, ready));
            }
            let completion_token = next_runtime_token_compact("done");
            let reply_handle = DirectReplyHandle::new(
                ready,
                Arc::clone(&direct_isolate),
                dispatched_at,
                self.request_wall_timeout,
            );
            let payload = IsolateExecutePayload {
                wasm_cancel: None,
                runtime_request_id,
                completion_token,
                request_context: None,
                request,
                request_body: None,
                stream_response: true,
                memory_call: None,
                memory_route: None,
                dispatched_at,
                profile_memory_atomic: false,
                direct_reply: Some(reply_handle),
            };
            let local_saturated = local_isolate.take_local_saturated();
            local_isolate.schedule(payload);
            let request_scale_up =
                self.maybe_trigger_scale_up_local(prev_inflight, local_saturated);
            return Ok(DirectDispatchSuccess {
                isolate: direct_isolate,
                request_scale_up,
                deferred_local: false,
            });
        }

        self.dispatch_remote_entered(runtime_request_id, request, ready, dispatched_at, now_ms)
    }

    /// Dispatches a service-binding request directly to a warm isolate, preferring
    /// synchronous in-place execution on a parked sibling JS isolate sharing the
    /// current executor thread and otherwise sending over a remote isolate channel.
    #[allow(clippy::result_large_err)]
    pub(in crate::service) fn try_dispatch_remote(
        &self,
        runtime_request_id: CompactToken,
        request: WorkerInvocation,
        ready: StreamReplySender,
    ) -> std::result::Result<DirectDispatchSuccess, (WorkerInvocation, StreamReplySender)> {
        if !self.enabled.load(Ordering::Acquire)
            || self.isolates.is_empty()
            || !is_direct_eligible_request(&request)
            || request.body.len() > self.max_request_body_bytes
            || tracing::enabled!(Level::DEBUG)
            || tracing::enabled!(target: "runtime::service::dispatch::pool", Level::DEBUG)
        {
            return Err((request, ready));
        }
        let dispatched_at = Instant::now();
        let now_ms = crate::ops::process_mono_ms(dispatched_at);

        // Same-thread JS-to-JS fast path: enqueue for top-level execution on a
        // parked sibling JS isolate sharing this executor thread as soon as the
        // caller unwinds out of `scriptw`'s fiber stack (zero reentrant OS
        // thread spawns and zero cross-thread wakeups).
        if let Some((local_isolate, direct_isolate)) =
            local_execution::available_service_direct(&self.worker_name, self.generation)
            && direct_isolate.sender.capacity() == direct_isolate.sender.max_capacity()
            && let Some(prev_inflight) = direct_isolate.try_enter(self.max_inflight, now_ms)
        {
            if !self.enabled.load(Ordering::SeqCst) {
                direct_isolate.rollback_enter();
                return Err((request, ready));
            }
            let completion_token = next_runtime_token_compact("done");
            let reply_handle = DirectReplyHandle::new(
                ready,
                Arc::clone(&direct_isolate),
                dispatched_at,
                self.request_wall_timeout,
            );
            let payload = IsolateExecutePayload {
                wasm_cancel: None,
                runtime_request_id,
                completion_token,
                request_context: None,
                request,
                request_body: None,
                stream_response: true,
                memory_call: None,
                memory_route: None,
                dispatched_at,
                profile_memory_atomic: false,
                direct_reply: Some(reply_handle),
            };
            local_execution::schedule_service_direct(local_isolate, payload);
            let request_scale_up = self.maybe_trigger_scale_up(prev_inflight);
            return Ok(DirectDispatchSuccess {
                isolate: direct_isolate,
                request_scale_up,
                deferred_local: true,
            });
        }

        self.dispatch_remote_entered(runtime_request_id, request, ready, dispatched_at, now_ms)
    }

    /// Dispatches a bodyless, headerless service-binding request ONLY when a
    /// parked sibling JS isolate for this worker is available on the current
    /// executor thread. Returns `None` on any miss without allocating request
    /// strings so the caller can fall back to the full async op.
    pub(in crate::service) fn try_dispatch_local_only(
        &self,
        runtime_request_id: CompactToken,
        method: &str,
        url: &str,
        ready: StreamReplySender,
    ) -> Option<DirectDispatchSuccess> {
        if !self.enabled.load(Ordering::Acquire)
            || self.isolates.is_empty()
            || !matches!(
                method,
                "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
            )
            || tracing::enabled!(Level::DEBUG)
            || tracing::enabled!(target: "runtime::service::dispatch::pool", Level::DEBUG)
        {
            return None;
        }
        let (local_isolate, direct_isolate) =
            local_execution::available_service_direct(&self.worker_name, self.generation)?;
        if direct_isolate.sender.capacity() != direct_isolate.sender.max_capacity() {
            return None;
        }
        let dispatched_at = Instant::now();
        let now_ms = crate::ops::process_mono_ms(dispatched_at);
        let prev_inflight = direct_isolate.try_enter(self.max_inflight, now_ms)?;
        if !self.enabled.load(Ordering::SeqCst) {
            direct_isolate.rollback_enter();
            return None;
        }
        let completion_token = next_runtime_token_compact("done");
        let reply_handle = DirectReplyHandle::new(
            ready,
            Arc::clone(&direct_isolate),
            dispatched_at,
            self.request_wall_timeout,
        );
        let request = WorkerInvocation {
            method: method.to_owned(),
            url: url.to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
            request_id: String::new(),
        };
        let payload = IsolateExecutePayload {
            wasm_cancel: None,
            runtime_request_id,
            completion_token,
            request_context: None,
            request,
            request_body: None,
            stream_response: true,
            memory_call: None,
            memory_route: None,
            dispatched_at,
            profile_memory_atomic: false,
            direct_reply: Some(reply_handle),
        };
        local_execution::schedule_service_direct(local_isolate, payload);
        let request_scale_up = self.maybe_trigger_scale_up(prev_inflight);
        Some(DirectDispatchSuccess {
            isolate: direct_isolate,
            request_scale_up,
            deferred_local: true,
        })
    }

    #[allow(clippy::result_large_err)]
    fn dispatch_remote_entered(
        &self,
        runtime_request_id: CompactToken,
        request: WorkerInvocation,
        ready: StreamReplySender,
        dispatched_at: Instant,
        now_ms: u64,
    ) -> std::result::Result<DirectDispatchSuccess, (WorkerInvocation, StreamReplySender)> {
        // Fast path 2: Lock-free power-of-two / least-loaded selection across
        // all ready isolates in this generation.
        let Some((isolate, prev_inflight)) = self.select_and_enter(now_ms) else {
            return Err((request, ready));
        };
        if !self.enabled.load(Ordering::SeqCst) {
            isolate.rollback_enter();
            return Err((request, ready));
        }
        let Ok(permit) = isolate.sender.try_reserve() else {
            isolate.rollback_enter();
            return Err((request, ready));
        };
        let completion_token = next_runtime_token_compact("done");
        let reply_handle = DirectReplyHandle::new(
            ready,
            Arc::clone(&isolate),
            dispatched_at,
            self.request_wall_timeout,
        );
        let payload = IsolateExecutePayload {
            wasm_cancel: None,
            runtime_request_id,
            completion_token,
            request_context: None,
            request,
            request_body: None,
            stream_response: true,
            memory_call: None,
            memory_route: None,
            dispatched_at,
            profile_memory_atomic: false,
            direct_reply: Some(reply_handle),
        };
        permit.send(IsolateCommand::Execute(Box::new(payload)));
        let request_scale_up = self.maybe_trigger_scale_up(prev_inflight);
        Ok(DirectDispatchSuccess {
            isolate,
            request_scale_up,
            deferred_local: false,
        })
    }

    #[inline]
    fn maybe_trigger_scale_up(&self, prev_inflight: usize) -> bool {
        if prev_inflight == 0 {
            if self.busy_streak.load(Ordering::Relaxed) != 0 {
                self.busy_streak.store(0, Ordering::Relaxed);
            }
            return false;
        }
        if !self.scale_up_allowed {
            return false;
        }
        let streak = self
            .busy_streak
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        (prev_inflight >= 4 || streak >= 6) && !self.scale_up_requested.swap(true, Ordering::AcqRel)
    }

    #[inline]
    fn maybe_trigger_scale_up_local(&self, prev_inflight: usize, local_saturated: bool) -> bool {
        if prev_inflight > 0 {
            return self.maybe_trigger_scale_up(prev_inflight);
        }
        if local_saturated && self.scale_up_allowed {
            self.local_contended.store(true, Ordering::Release);
            !self.scale_up_requested.swap(true, Ordering::AcqRel)
        } else {
            false
        }
    }

    #[inline]
    pub(in crate::service) fn take_local_contended(&self) -> bool {
        self.local_contended.swap(false, Ordering::AcqRel)
    }

    #[inline]
    pub(in crate::service) fn clear_scale_up_requested(&self) {
        self.busy_streak.store(0, Ordering::Relaxed);
        self.local_contended.store(false, Ordering::Release);
        self.scale_up_requested.store(false, Ordering::Release);
    }

    fn select_and_enter(&self, now_ms: u64) -> Option<(Arc<DirectIsolate>, usize)> {
        let len = self.isolates.len();
        if len == 0 {
            return None;
        }
        if len == 1 {
            let iso = &self.isolates[0];
            let prev = iso.try_enter(self.max_inflight, now_ms)?;
            return Some((Arc::clone(iso), prev));
        }

        thread_local! {
            static RR_CURSOR: Cell<usize> = const { Cell::new(0) };
        }
        let start = RR_CURSOR.with(|cursor| {
            let idx = cursor.get();
            cursor.set(idx.wrapping_add(1));
            idx % len
        });

        // Pick the least-loaded ready isolate starting from the thread-local
        // round-robin cursor (fast exit on the first idle isolate).
        let mut best_idx = None;
        let mut best_load = usize::MAX;
        for offset in 0..len {
            let idx = (start + offset) % len;
            let iso = &self.isolates[idx];
            if !iso.is_accepting() {
                continue;
            }
            let load = iso.direct_inflight();
            if load == 0 {
                if let Some(prev) = iso.try_enter(self.max_inflight, now_ms) {
                    return Some((Arc::clone(iso), prev));
                }
                continue;
            }
            if load < self.max_inflight && load < best_load {
                best_load = load;
                best_idx = Some(idx);
            }
        }
        if let Some(idx) = best_idx {
            let iso = &self.isolates[idx];
            if let Some(prev) = iso.try_enter(self.max_inflight, now_ms) {
                return Some((Arc::clone(iso), prev));
            }
        }
        // Final fallback pass in case a slot opened concurrently.
        for offset in 0..len {
            let idx = (start + offset) % len;
            let iso = &self.isolates[idx];
            if let Some(prev) = iso.try_enter(self.max_inflight, now_ms) {
                return Some((Arc::clone(iso), prev));
            }
        }
        None
    }
}
