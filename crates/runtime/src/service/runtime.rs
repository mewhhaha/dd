//! Runtime and isolate threads, events, and dispatch helpers.

use super::*;

mod pool;
mod selection;

use futures_util::stream::{FuturesUnordered, StreamExt};
pub(super) use selection::select_dispatch_candidate;
use std::{cell::RefCell, rc::Rc};

const RUNTIME_READY_WORK_BUDGET: usize = 256;
const ISOLATE_COMMAND_DRAIN_BUDGET: usize = 256;
const ISOLATE_COMMAND_CHANNEL_CAPACITY: usize = 1024;
const ISOLATE_EVENT_QUEUE_CAPACITY: usize = 8192;

#[derive(Clone, Copy)]
enum IsolateEligibility {
    RegularOnly,
    IncludeInternalRescue,
}

impl IsolateEligibility {
    fn for_pending(pending: &PendingInvoke) -> Self {
        if pending.internal_origin {
            Self::IncludeInternalRescue
        } else {
            Self::RegularOnly
        }
    }

    fn accepts(self, isolate: &IsolateHandle) -> bool {
        matches!(self, Self::IncludeInternalRescue) || !isolate.internal_rescue
    }
}

enum DispatchReadiness {
    Ready(DispatchSelection),
    OwnerBlocked(PendingQueueKey),
}

fn memory_atomic_route_is_active(
    memory_entity_leases: &HashMap<String, MemoryEntityLease>,
    pending: &PendingInvoke,
) -> bool {
    let Some(memory_route) = pending.memory_route.as_ref() else {
        return false;
    };
    if !memory_route_needs_ordering(pending) {
        return false;
    }
    memory_entity_leases.contains_key(&memory_route.owner_key)
}

fn memory_route_needs_ordering(pending: &PendingInvoke) -> bool {
    pending.memory_call.is_some()
}

enum MemoryAffinityOutcome {
    Hit(usize),
    MissNoMapping,
    MissStale,
    MissSaturated,
}

fn memory_shard_affinity_outcome(
    isolates: &[IsolateHandle],
    isolate_indices: &HashMap<u64, usize>,
    memory_shard_affinity: &HashMap<usize, u64>,
    pending: &PendingInvoke,
    max_inflight: usize,
    require_wait_until_idle: bool,
    eligibility: IsolateEligibility,
) -> MemoryAffinityOutcome {
    let Some(shard_index) = pending
        .memory_route
        .as_ref()
        .and_then(|route| route.shard_index)
    else {
        return MemoryAffinityOutcome::MissNoMapping;
    };
    let Some(isolate_id) = memory_shard_affinity.get(&shard_index).copied() else {
        return MemoryAffinityOutcome::MissNoMapping;
    };
    let Some(isolate_idx) = target_isolate_idx(isolate_indices, isolate_id) else {
        return MemoryAffinityOutcome::MissStale;
    };
    let isolate = &isolates[isolate_idx];
    if isolate.startup.is_ready()
        && eligibility.accepts(isolate)
        && isolate.inflight_count < max_inflight
        && (!require_wait_until_idle || isolate.pending_wait_until.is_empty())
    {
        MemoryAffinityOutcome::Hit(isolate_idx)
    } else {
        MemoryAffinityOutcome::MissSaturated
    }
}

fn target_isolate_idx(
    isolate_indices: &HashMap<u64, usize>,
    target_isolate_id: u64,
) -> Option<usize> {
    isolate_indices.get(&target_isolate_id).copied()
}

fn least_loaded_isolate_idx(
    isolates: &[IsolateHandle],
    max_inflight: usize,
    require_wait_until_idle: bool,
    eligibility: IsolateEligibility,
) -> Option<usize> {
    isolates
        .iter()
        .enumerate()
        .filter(|(_, isolate)| isolate.startup.is_ready())
        .filter(|(_, isolate)| eligibility.accepts(isolate))
        .filter(|(_, isolate)| isolate.total_inflight() < max_inflight)
        .filter(|(_, isolate)| !require_wait_until_idle || isolate.total_wait_until() == 0)
        .min_by_key(|(_, isolate)| (isolate.hibernated, isolate.total_inflight()))
        .map(|(idx, _)| idx)
}

fn least_loaded_isolate_any_idx(
    isolates: &[IsolateHandle],
    eligibility: IsolateEligibility,
) -> Option<usize> {
    isolates
        .iter()
        .enumerate()
        .filter(|(_, isolate)| isolate.startup.is_ready())
        .filter(|(_, isolate)| eligibility.accepts(isolate))
        .min_by_key(|(_, isolate)| (isolate.hibernated, isolate.total_inflight()))
        .map(|(idx, _)| idx)
}

#[derive(Default)]
struct PoolActivity {
    busy: usize,
    inflight_total: usize,
    wait_until_total: usize,
    active_websocket_total: usize,
}

impl PoolActivity {
    fn is_idle(&self) -> bool {
        self.inflight_total == 0 && self.wait_until_total == 0 && self.active_websocket_total == 0
    }
}

pub(super) fn spawn_runtime_thread(
    start: RuntimeThreadStart,
    worker_scheduler: Option<tokio::runtime::Handle>,
) -> Result<thread::JoinHandle<()>> {
    thread::Builder::new()
        .name("dd-runtime".to_string())
        .spawn(move || {
            let runtime = Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime thread should build");
            runtime.block_on(run_runtime_coordinator(start, worker_scheduler));
        })
        .map_err(|error| PlatformError::internal(error.to_string()))
}

pub(super) async fn drain_ready_runtime_work(
    manager: &mut WorkerManager,
    receiver: &mut mpsc::Receiver<RuntimeCommand>,
    cancel_receiver: &mut mpsc::Receiver<RuntimeCommand>,
    event_rx: &mut RuntimeEventReceiver,
    event_tx: &RuntimeEventSender,
) -> bool {
    let mut processed = 0usize;
    loop {
        let mut made_progress = false;
        let mut keep_running = true;

        match receiver.try_recv() {
            Ok(command) => {
                keep_running = manager.handle_command(command, event_tx).await;
                made_progress = true;
                processed = processed.saturating_add(1);
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
        }
        if !keep_running {
            return false;
        }

        match cancel_receiver.try_recv() {
            Ok(command) => {
                keep_running = manager.handle_command(command, event_tx).await;
                made_progress = true;
                processed = processed.saturating_add(1);
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
        }
        if !keep_running {
            return false;
        }

        match event_rx.try_recv() {
            Ok(event) => {
                manager.handle_event(event, event_tx).await;
                made_progress = true;
                processed = processed.saturating_add(1);
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
        }

        if processed >= RUNTIME_READY_WORK_BUDGET {
            manager.stats.ready_work_budget_exhausted_count = manager
                .stats
                .ready_work_budget_exhausted_count
                .saturating_add(1);
            manager.stats.max_ready_work_batch_size =
                manager.stats.max_ready_work_batch_size.max(processed);
            return true;
        }

        if !made_progress {
            manager.stats.max_ready_work_batch_size =
                manager.stats.max_ready_work_batch_size.max(processed);
            return true;
        }
    }
}

fn enqueue_pending_isolate_event(
    pending_events: &Rc<RefCell<VecDeque<RuntimeEvent>>>,
    event: RuntimeEvent,
) -> bool {
    let mut pending_events = pending_events.borrow_mut();
    if pending_events.len() >= ISOLATE_EVENT_QUEUE_CAPACITY {
        return false;
    }
    pending_events.push_back(event);
    true
}

async fn flush_pending_isolate_events(
    pending_events: &Rc<RefCell<VecDeque<RuntimeEvent>>>,
    event_tx: &RuntimeEventSender,
) -> bool {
    loop {
        let event = pending_events.borrow_mut().pop_front();
        let Some(event) = event else {
            return true;
        };
        if event_tx.send(event).await.is_err() {
            return false;
        }
    }
}

fn runtime_event_from_isolate_payload(
    worker_name: &Arc<str>,
    generation: u64,
    isolate_id: u64,
    payload: IsolateEventPayload,
) -> RuntimeEvent {
    match payload {
        IsolateEventPayload::Completion {
            request_id,
            completion_token,
            wait_until_count,
            completed_stream_body,
            body_permit,
            known_content_type,
            finished_at,
            result,
        } => RuntimeEvent::RequestFinished {
            worker_name: Arc::clone(worker_name),
            generation,
            isolate_id,
            request_id,
            completion_token,
            finished_at: finished_at.unwrap_or_else(Instant::now),
            wait_until_count,
            completed_stream_body,
            body_permit,
            known_content_type,
            result,
        },
        IsolateEventPayload::WaitUntilDone {
            request_id,
            completion_token,
        } => RuntimeEvent::WaitUntilFinished {
            worker_name: worker_name.as_ref().to_owned(),
            generation,
            isolate_id,
            request_id,
            completion_token,
        },
        IsolateEventPayload::DirectStreamStart {
            request_id,
            completion_token,
            dispatched_at,
            status,
            headers,
            first_chunk,
            ready,
            transfer,
        } => RuntimeEvent::DirectStreamStart {
            worker_name: worker_name.as_ref().to_owned(),
            generation,
            isolate_id,
            request_id,
            completion_token,
            dispatched_at,
            status,
            headers,
            first_chunk,
            ready,
            transfer,
        },
        IsolateEventPayload::ResponseStart {
            request_id,
            completion_token,
            status,
            headers,
            first_chunk,
        } => RuntimeEvent::ResponseStart {
            worker_name: worker_name.as_ref().to_owned(),
            request_id,
            completion_token,
            status,
            headers,
            first_chunk,
        },
        IsolateEventPayload::ResponseChunk {
            request_id,
            completion_token,
            chunk,
            reply,
        } => RuntimeEvent::ResponseChunk {
            worker_name: worker_name.as_ref().to_owned(),
            request_id,
            completion_token,
            chunk,
            reply,
        },
        IsolateEventPayload::CacheRevalidate(payload) => RuntimeEvent::CacheRevalidate {
            worker_name: worker_name.as_ref().to_owned(),
            generation,
            payload,
        },
        IsolateEventPayload::MemorySocketClose(payload) => RuntimeEvent::MemorySocketClose(payload),
    }
}

struct DetachedOpFuture {
    op: Option<dd_v8::DetachedPendingOp>,
}

impl std::future::Future for DetachedOpFuture {
    type Output = (u32, std::result::Result<dd_v8::WireValue, dd_v8::OpError>);

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let op = self
            .op
            .as_mut()
            .expect("DetachedOpFuture polled after completion");
        let output = std::task::ready!(op.poll_once(cx));
        self.op = None;
        std::task::Poll::Ready(output)
    }
}

enum HibernatedImage {
    Memory(Vec<u8>),
    Disk { path: Option<PathBuf>, len: usize },
}

impl HibernatedImage {
    fn len(&self) -> usize {
        match self {
            Self::Memory(bytes) => bytes.len(),
            Self::Disk { len, .. } => *len,
        }
    }

    async fn load(mut self) -> Result<Vec<u8>> {
        match &mut self {
            Self::Memory(bytes) => Ok(std::mem::take(bytes)),
            Self::Disk { path, .. } => {
                let path = path.take().ok_or_else(|| {
                    PlatformError::internal("hibernated disk image already taken")
                })?;
                let bytes = tokio::fs::read(&path).await.map_err(|error| {
                    PlatformError::internal(format!("failed to read hibernated image: {error}"))
                })?;
                let _ = tokio::fs::remove_file(&path).await;
                Ok(bytes)
            }
        }
    }
}

impl Drop for HibernatedImage {
    fn drop(&mut self) {
        if let Self::Disk { path, .. } = self
            && let Some(path) = path.take()
        {
            let _ = std::fs::remove_file(path);
        }
    }
}

struct HibernatedIsolate {
    image: HibernatedImage,
    op_state: Rc<RefCell<dd_v8::OpState>>,
    detached_futures: FuturesUnordered<DetachedOpFuture>,
}

enum IsolateVmState {
    Awake {
        runtime: Box<dd_v8::JsRuntime>,
        gc_reclaimed_while_idle: bool,
    },
    Hibernated(HibernatedIsolate),
}

fn has_open_memory_transaction(runtime: &dd_v8::JsRuntime) -> bool {
    let op_state = runtime.op_state();
    let op_state = op_state.borrow();
    let batch_open = op_state
        .try_borrow::<crate::ops::MemoryBatchHandles>()
        .is_some_and(|handles| !handles.is_empty());
    let read_open = op_state
        .try_borrow::<crate::ops::MemoryReadHandles>()
        .is_some_and(|handles| !handles.is_empty());
    let command_open = op_state
        .try_borrow::<crate::ops::MemoryCommandHandles>()
        .is_some_and(|handles| !handles.is_empty());
    let fast_read_open = op_state
        .try_borrow::<crate::ops::ActiveFastMemoryRead>()
        .is_some_and(|read| read.0.is_some());
    batch_open || read_open || fast_read_open || command_open
}

async fn store_hibernated_image(
    storage: IoHibernationStorage,
    hibernation_dir: &std::path::Path,
    isolate_id: u64,
    bytes: Vec<u8>,
) -> Result<HibernatedImage> {
    match storage {
        IoHibernationStorage::Memory => Ok(HibernatedImage::Memory(bytes)),
        IoHibernationStorage::Disk => {
            let len = bytes.len();
            tokio::fs::create_dir_all(hibernation_dir)
                .await
                .map_err(|error| {
                    PlatformError::internal(format!("failed to create hibernation dir: {error}"))
                })?;
            let path = hibernation_dir.join(format!("iso-{isolate_id}-{}.ddhb", Uuid::new_v4()));
            tokio::fs::write(&path, &bytes).await.map_err(|error| {
                PlatformError::internal(format!("failed to write hibernated image: {error}"))
            })?;
            drop(bytes);
            dd_v8::reclaim_process_allocator_pages();
            Ok(HibernatedImage::Disk {
                path: Some(path),
                len,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn wake_hibernated_isolate(
    slept: HibernatedIsolate,
    settled: Vec<(u32, std::result::Result<dd_v8::WireValue, dd_v8::OpError>)>,
    snapshot: &'static [u8],
    policy: crate::engine::IsolatePolicy,
    max_heap_bytes: usize,
    module_registry: &crate::module_registry::ModuleRegistry,
    thread_v8_handle: &StdMutex<Option<dd_v8::RuntimeHandle>>,
    event_tx: &RuntimeEventSender,
    worker_name: &str,
    generation: u64,
    isolate_id: u64,
) -> Result<Box<dd_v8::JsRuntime>> {
    let HibernatedIsolate {
        image,
        op_state,
        detached_futures,
    } = slept;
    let bytes = image.load().await?;
    let woken = wake_runtime_from_hibernation_with_op_state(
        snapshot,
        policy,
        max_heap_bytes,
        module_registry.clone(),
        &bytes,
        op_state,
    )?;
    drop(bytes);
    let mut js_runtime = woken.runtime;
    *thread_v8_handle.lock().expect("v8 handle mutex poisoned") = Some(js_runtime.handle());
    for mut fut in detached_futures {
        if let Some(op) = fut.op.take() {
            js_runtime
                .reattach_pending_op(op)
                .map_err(|error| PlatformError::runtime(error.to_string()))?;
        }
    }
    for (id, result) in settled {
        js_runtime
            .settle_pending_op(id, result)
            .map_err(|error| PlatformError::runtime(error.to_string()))?;
    }
    let _ = event_tx
        .send(RuntimeEvent::IsolateWoken {
            worker_name: worker_name.to_string(),
            generation,
            isolate_id,
        })
        .await;
    Ok(Box::new(js_runtime))
}

pub(super) fn spawn_isolate_thread(start: IsolateThreadStart) -> Result<IsolateHandle> {
    if let crate::ops::WorkerSource::Wasm(wasm_bytes) = start.source.clone() {
        return spawn_pure_wasm_isolate_thread(start, wasm_bytes);
    }
    let IsolateThreadStart {
        admission,
        snapshot,
        snapshot_preloaded,
        worker_snapshot,
        source,
        module_registry,
        deployment_config,
        request_context: isolate_request_context,
        policy,
        console,
        inspector,
        kv_store,
        memory_store,
        cache_store,
        open_handle_registry,
        execution_limits,
        io_hibernate_after,
        idle_hibernate_after,
        io_hibernate_storage,
        hibernation_dir,
        runtime_fast_sender,
        worker_name,
        generation,
        isolate_id,
        event_tx,
        thread_tracker,
        worker_http_lanes,
        executor_pool,
        co_locate_with,
        egress_pool,
        activate,
    } = start;
    let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(());
    let slot_starting = Arc::clone(&admission.starting);
    let (command_tx, mut command_rx) = mpsc::channel(ISOLATE_COMMAND_CHANNEL_CAPACITY);
    let direct_isolate = super::direct::DirectIsolate::new(command_tx.clone());
    let thread_direct_isolate = Arc::clone(&direct_isolate);
    let v8_handle = Arc::new(StdMutex::new(None));
    let thread_v8_handle = Arc::clone(&v8_handle);
    let event_loop_notify = Arc::new(Notify::new());
    let event_loop_waker = Waker::from(Arc::new(IsolateEventLoopWaker {
        notify: Arc::clone(&event_loop_notify),
    }));
    let exit_event_tx = event_tx.clone();
    let exit_worker_name = worker_name.clone();
    let spawn_worker_name = worker_name.clone();
    let thread_guard = thread_tracker.register();

    executor_pool.spawn_js_isolate(
        &spawn_worker_name,
        &co_locate_with,
        move |executor_guard| async move {
        let startup_shutdown = shutdown_rx.clone();
        {
            let _executor_guard = executor_guard;
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {},
                _ = async move {
                        let pending_isolate_events = Rc::new(RefCell::new(VecDeque::<RuntimeEvent>::new()));
                        let existing_worker_snapshot = if inspector.is_none() {
                            worker_snapshot.load_full()
                        } else {
                            None
                        };
                        let (runtime_result, restored_from_worker_snapshot) =
                            match existing_worker_snapshot.as_deref() {
                                Some(worker_snap) => match new_runtime_from_worker_snapshot(
                                    snapshot,
                                    worker_snap,
                                    policy,
                                    execution_limits.max_isolate_heap_bytes,
                                    module_registry.clone(),
                                ) {
                                    Ok(Some(runtime)) => (Ok(runtime), true),
                                    Ok(None) => {
                                        worker_snapshot.store(None);
                                        (
                                            new_runtime_from_snapshot_with_heap_limit(
                                                snapshot,
                                                policy,
                                                execution_limits.max_isolate_heap_bytes,
                                                module_registry.clone(),
                                            ),
                                            false,
                                        )
                                    }
                                    Err(error) => (Err(error), false),
                                },
                                None => (
                                    new_runtime_from_snapshot_with_heap_limit(
                                        snapshot,
                                        policy,
                                        execution_limits.max_isolate_heap_bytes,
                                        module_registry.clone(),
                                    ),
                                    false,
                                ),
                            };
                        let mut js_runtime = match runtime_result {
                            Ok(runtime) => runtime,
                            Err(error) => {
                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                    worker_name: worker_name.clone(),
                                    generation,
                                    isolate_id,
                                    error,
                                }).await;
                                return;
                            }
                        };

                        // The inspector comes before any worker code runs,
                        // so breakpoints in top-level code hold.
                        let _inspector_target = match &inspector {
                            Some(registry) => match js_runtime
                                .enable_inspector(&format!("{worker_name} (isolate {isolate_id})"))
                            {
                                Ok(handle) => Some(registry.register(&worker_name, generation, isolate_id, handle)),
                                Err(error) => {
                                    let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                        worker_name: worker_name.clone(),
                                        generation,
                                        isolate_id,
                                        error: PlatformError::runtime(error.to_string()),
                                    }).await;
                                    return;
                                }
                            },
                            None => None,
                        };
                        *thread_v8_handle.lock().expect("v8 handle mutex poisoned") = Some(js_runtime.handle());
                        // Retirement may arrive while the Store is being restored.
                        if startup_shutdown.has_changed().unwrap_or(true) {
                            return;
                        }

                        let isolate_byte_budget = crate::ops::IsolateByteBudget::new(
                            Arc::clone(&execution_limits.response_byte_budget),
                            execution_limits.max_buffered_response_bytes,
                        );
                        {
                            let event_sender = {
                                let pending_isolate_events = Rc::clone(&pending_isolate_events);
                                let worker_name: Arc<str> = Arc::from(worker_name.as_str());
                                let event_loop_notify = Arc::clone(&event_loop_notify);
                                let event_tx = event_tx.clone();
                                let terminal_assist = runtime_fast_sender.terminal_assist(&worker_name);
                                IsolateEventSender(Rc::new(move |payload| {
                                    let mut event = runtime_event_from_isolate_payload(
                                        &worker_name,
                                        generation,
                                        isolate_id,
                                        payload,
                                    );
                                    // A completed body is ready to deliver. Keep older events
                                    // ahead of it and use the local queue for backpressure.
                                    if matches!(event, RuntimeEvent::RequestFinished { completed_stream_body: Some(_), .. })
                                        && pending_isolate_events.borrow().is_empty()
                                    {
                                        if let Some(assist) = terminal_assist.as_ref().and_then(std::sync::Weak::upgrade)
                                            && assist.can_finish_fast()
                                        {
                                            event = match assist.try_finish(event) {
                                                Ok(()) => return true,
                                                Err(untouched) => untouched,
                                            };
                                        }
                                        event = match event_tx.try_send(event) {
                                            Ok(()) => return true,
                                            Err(mpsc::error::TrySendError::Full(event)) => event,
                                            Err(mpsc::error::TrySendError::Closed(_)) => return false,
                                        };
                                    }
                                    let accepted = enqueue_pending_isolate_event(&pending_isolate_events, event);
                                    if accepted {
                                        // Async ops can emit after the main loop has finished polling V8.
                                        event_loop_notify.notify_one();
                                    }
                                    accepted
                                }))
                            };
                            let op_state = js_runtime.op_state();
                            let mut op_state = op_state.borrow_mut();
                            op_state.put(event_sender);
                            op_state.put(kv_store.clone());
                            op_state.put(memory_store.clone());
                            op_state.put(cache_store.clone());
                            op_state.put(crate::ops::WorkerCacheNamespace(worker_name.clone()));
                            op_state.put(console.clone());
                            op_state.put(open_handle_registry.clone());
                            op_state.put(crate::ops::HttpPreparedBodies::with_max_bytes(execution_limits.max_isolate_heap_bytes));
                            op_state.put(crate::ops::HttpPreparedHeaders::default());
                            op_state.put(crate::ops::RequestInvocationHandles::default());
                            op_state.put(crate::ops::WorkerDeploymentHandles::default());
                            op_state.put(RequestBodyStreams::default());
                            op_state.put(crate::ops::MemoryCommandHandles::default());
                            op_state.put(crate::ops::MemoryByteHandles::default());
                            op_state.put(crate::ops::MemoryBatchHandles::default());
                            op_state.put(crate::ops::MemoryReadHandles::default());
                            op_state.put(crate::ops::ActiveFastMemoryRead::default());
                            op_state.put(crate::ops::FrozenClockBoundary::default());
                            op_state.put(crate::ops::MemoryHandlesTouched::default());
                            op_state.put(crate::ops::MemoryRequestScopes::default());
                            op_state.put(crate::ops::ActiveRequestContextHandles::default());
                            op_state.put(super::direct::DirectRequestReplies::default());
                            op_state.put(Arc::clone(&isolate_byte_budget));
                            op_state.put(crate::ops::RequestSecretContexts::default());
                            op_state.put(isolate_request_context);
                            op_state.put(crate::ops::KvLocalL1::default());
                            op_state.put(crate::ops::CacheLocalL1::default());
                            op_state.put(crate::ops::PreparedCacheHits::default());
                            op_state.put(crate::ops::MemoryLocalL1::new(isolate_id as usize));
                            op_state.put(execution_limits.clone());
                            op_state.put(crate::ops::ServiceFetchAborts::default());
                            op_state.put(RuntimeFastCommandSender(runtime_fast_sender.clone()));
                            op_state.put(egress_pool.clone());
                        }
                        if inspector.as_ref().is_some_and(InspectorRegistry::wait_for_debugger) {
                            js_runtime.wait_for_debugger();
                        }
                        if !restored_from_worker_snapshot {
                            const WORKER_SNAPSHOT_MIN_INIT_DURATION: Duration =
                                Duration::from_millis(15);
                            let should_capture_snapshot =
                                inspector.is_none() && worker_snapshot.load().is_none();
                            if should_capture_snapshot {
                                js_runtime
                                    .op_state()
                                    .borrow_mut()
                                    .put(crate::ops::WorkerSnapshotTaint::default());
                            }
                            let init_started = Instant::now();
                            if !snapshot_preloaded
                                && let Err(error) =
                                    crate::engine::load_worker_source(&mut js_runtime, &source)
                                        .await
                            {
                                let _ = event_tx
                                    .send(RuntimeEvent::IsolateFailed {
                                        worker_name: worker_name.clone(),
                                        generation,
                                        isolate_id,
                                        error,
                                    })
                                    .await;
                                return;
                            }
                            let init_elapsed = init_started.elapsed();
                            let has_bindings = !deployment_config.kv_bindings.is_empty()
                                || !deployment_config.memory_bindings.is_empty()
                                || !deployment_config.service_bindings.is_empty();
                            if has_bindings
                                && let Err(error) = install_worker_deployment_config(
                                    &mut js_runtime,
                                    (*deployment_config).clone(),
                                )
                            {
                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                    worker_name: worker_name.clone(),
                                    generation,
                                    isolate_id,
                                    error,
                                }).await;
                                return;
                            }
                            if should_capture_snapshot
                                && init_elapsed >= WORKER_SNAPSHOT_MIN_INIT_DURATION
                                && let Some(captured) =
                                    try_capture_worker_snapshot(&mut js_runtime, policy)
                            {
                                worker_snapshot.store(Some(Arc::new(captured)));
                            }
                            let _ = js_runtime
                                .op_state()
                                .borrow_mut()
                                .try_take::<crate::ops::WorkerSnapshotTaint>();
                        }
                        let _ = event_tx.send(RuntimeEvent::IsolateReady {
                            worker_name: worker_name.clone(),
                            generation,
                            isolate_id,
                        }).await;

                        // A staged generation cannot run background work until publication.
                        if let Some(activate) = activate
                            && activate.await.is_err()
                        {
                            return;
                        }

                        // When a scaled-out JS caller with service bindings starts on
                        // a fresh executor thread while existing lanes already serve
                        // live connections, yield so any co-located callee queued on
                        // this `LocalSet` finishes booting before connections
                        // rebalance onto this lane (preventing a startup stall).
                        if !deployment_config.service_bindings.is_empty()
                            && worker_http_lanes.active_connections(&worker_name) > 0
                        {
                            for _ in 0..3 {
                                tokio::task::yield_now().await;
                            }
                        }

                        let _worker_http_lane = worker_http_lanes.ready(&worker_name);
                        let local_isolate = super::local_execution::LocalIsolate::new(
                            &worker_name,
                            generation,
                            isolate_id,
                            Arc::clone(&thread_direct_isolate),
                            pending_isolate_events.clone(),
                            event_loop_notify.clone(),
                            event_loop_waker.clone(),
                            startup_shutdown,
                            event_tx.clone(),
                        );
                        let mut vm_state = IsolateVmState::Awake {
                            runtime: Box::new(js_runtime),
                            gc_reclaimed_while_idle: false,
                        };
                        let gc_sleep = tokio::time::sleep(super::local_execution::IDLE_GC_DELAY);
                        tokio::pin!(gc_sleep);
                        let mut gc_sleep_armed = true;
                        loop {
                            match vm_state {
                                IsolateVmState::Awake {
                                    mut runtime,
                                    mut gc_reclaimed_while_idle,
                                } => {
                                    let mut made_progress = false;
                                    let mut drained_commands = 0usize;

                                    while drained_commands < ISOLATE_COMMAND_DRAIN_BUDGET {
                                        match command_rx.try_recv() {
                                            Ok(command) => {
                                                made_progress = true;
                                                drained_commands = drained_commands.saturating_add(1);
                                                if !handle_isolate_command_or_fail(
                                                    &mut runtime,
                                                    &event_tx,
                                                    &worker_name,
                                                    generation,
                                                    isolate_id,
                                                    command,
                                                )
                                                .await
                                                {
                                                    return;
                                                }
                                                if !flush_pending_isolate_events(
                                                    &pending_isolate_events,
                                                    &event_tx,
                                                )
                                                .await
                                                {
                                                    return;
                                                }
                                            }
                                            Err(TryRecvError::Empty) => break,
                                            Err(TryRecvError::Disconnected) => return,
                                        }
                                    }

                                    let mut svc_hops = 0u8;
                                    let mut pump_failed = false;
                                    loop {
                                        let (pump_res, ran_local_service) = if !runtime
                                            .try_skip_idle_checkpoint(&event_loop_waker)
                                        {
                                            let scope =
                                                super::local_execution::LocalServiceScope::enter();
                                            let res =
                                                pump_event_loop_once(&mut runtime, &event_loop_waker);
                                            let ran = scope.finish_and_drain();
                                            let res = match res {
                                                Ok(()) => crate::ops::drain_deferred_local_service_fetches(
                                                    &mut runtime,
                                                )
                                                .map(|_| ())
                                                .map_err(|error| {
                                                    PlatformError::runtime(error.to_string())
                                                }),
                                                Err(err) => Err(err),
                                            };
                                            (res, ran)
                                        } else {
                                            (Ok(()), false)
                                        };
                                        if let Err(error) = pump_res {
                                            let _ = event_tx
                                                .send(RuntimeEvent::IsolateFailed {
                                                    worker_name: worker_name.clone(),
                                                    generation,
                                                    isolate_id,
                                                    error,
                                                })
                                                .await;
                                            pump_failed = true;
                                            break;
                                        }
                                        if !ran_local_service || svc_hops >= 8 {
                                            break;
                                        }
                                        svc_hops += 1;
                                        made_progress = true;
                                    }
                                    if pump_failed {
                                        break;
                                    }
                                    if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                        return;
                                    }

                                    if thread_direct_isolate.direct_inflight() > 0 {
                                        let expired = {
                                            let op_state = runtime.op_state();
                                            let mut op_state = op_state.borrow_mut();
                                            op_state
                                                .try_borrow_mut::<super::direct::DirectRequestReplies>()
                                                .map(|replies| replies.expire_overdue(Instant::now()))
                                                .unwrap_or_default()
                                        };
                                        for (ctx_handle, _) in expired {
                                            let _ = abort_worker_request_handle(&mut runtime, ctx_handle);
                                        }
                                    }

                                    if made_progress {
                                        local_isolate.defer_gc();
                                        vm_state = IsolateVmState::Awake {
                                            runtime,
                                            gc_reclaimed_while_idle: false,
                                        };
                                        continue;
                                    }

                                    let hibernate_delay = io_hibernate_after.filter(|_| {
                                        runtime.pending_io_count() > 0
                                            && !has_open_memory_transaction(&runtime)
                                            && runtime.prepare_to_hibernate()
                                    });

                                    if let Some(delay) = hibernate_delay {
                                        tokio::select! {
                                            command = command_rx.recv() => {
                                                let Some(command) = command else {
                                                    return;
                                                };
                                                if !handle_isolate_command_or_fail(
                                                    &mut runtime,
                                                    &event_tx,
                                                    &worker_name,
                                                    generation,
                                                    isolate_id,
                                                    command,
                                                )
                                                .await
                                                {
                                                    return;
                                                }
                                                if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                                    return;
                                                }
                                                vm_state = IsolateVmState::Awake {
                                                    runtime,
                                                    gc_reclaimed_while_idle: false,
                                                };
                                            }
                                            _ = event_loop_notify.notified() => {
                                                vm_state = IsolateVmState::Awake {
                                                    runtime,
                                                    gc_reclaimed_while_idle: false,
                                                };
                                            }
                                            _ = tokio::time::sleep(delay) => {
                                                clear_runtime_entrypoints(&mut runtime);
                                                let hib = match (*runtime).hibernate(&[]) {
                                                    Ok(hib) => hib,
                                                    Err(error) => {
                                                        let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                            worker_name: worker_name.clone(),
                                                            generation,
                                                            isolate_id,
                                                            error: PlatformError::runtime(error.to_string()),
                                                        }).await;
                                                        return;
                                                    }
                                                };
                                                *thread_v8_handle.lock().expect("v8 handle mutex poisoned") = None;
                                                let (bytes, detached, op_state, _heap_bytes) = hib.into_parts();
                                                let image = match store_hibernated_image(
                                                    io_hibernate_storage,
                                                    &hibernation_dir,
                                                    isolate_id,
                                                    bytes,
                                                ).await {
                                                    Ok(image) => image,
                                                    Err(error) => {
                                                        let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                            worker_name: worker_name.clone(),
                                                            generation,
                                                            isolate_id,
                                                            error,
                                                        }).await;
                                                        return;
                                                    }
                                                };
                                                let image_bytes = image.len();
                                                let detached_futures = FuturesUnordered::new();
                                                for op in detached {
                                                    detached_futures.push(DetachedOpFuture { op: Some(op) });
                                                }
                                                let _ = event_tx.send(RuntimeEvent::IsolateHibernated {
                                                    worker_name: worker_name.clone(),
                                                    generation,
                                                    isolate_id,
                                                    bytes: image_bytes,
                                                }).await;
                                                vm_state = IsolateVmState::Hibernated(HibernatedIsolate {
                                                    image,
                                                    op_state,
                                                    detached_futures,
                                                });
                                            }
                                        }
                                    } else {
                                        enum IdleTurn {
                                            Command(Option<IsolateCommand>),
                                            Event,
                                            Collect,
                                            IdleHibernate,
                                        }
                                        let idle_hib_delay = if gc_reclaimed_while_idle {
                                            idle_hibernate_after
                                        } else {
                                            None
                                        };
                                        if !gc_reclaimed_while_idle && !gc_sleep_armed {
                                            gc_sleep.as_mut().reset(
                                                tokio::time::Instant::now()
                                                    + local_isolate.gc_wait(),
                                            );
                                            gc_sleep_armed = true;
                                        }
                                        let parked = super::local_execution::ParkedRuntime::new(
                                            Some(&local_isolate),
                                            runtime,
                                            !gc_reclaimed_while_idle,
                                        );
                                        let turn = tokio::select! {
                                            biased;
                                            command = command_rx.recv() => IdleTurn::Command(command),
                                            _ = event_loop_notify.notified() => IdleTurn::Event,
                                            _ = &mut gc_sleep,
                                                if !gc_reclaimed_while_idle => IdleTurn::Collect,
                                            _ = async {
                                                if let Some(delay) = idle_hib_delay {
                                                    tokio::time::sleep(delay).await;
                                                }
                                            }, if idle_hib_delay.is_some() => IdleTurn::IdleHibernate,
                                        };
                                        let mut runtime = parked.unpark();
                                        if local_isolate.take_isolate_turn() {
                                            if let Some(failure) = local_isolate.take_failure() {
                                                if let super::local_execution::LocalFailure::Deferred(event) = failure {
                                                    let _ = event_tx.send(event).await;
                                                }
                                                break;
                                            }
                                            if let Some(error) = local_isolate.take_launch_error() {
                                                let _ = event_tx.send(error).await;
                                            }
                                            // Publish the previous command's buffered events before
                                            // handling a later mailbox command, including an Abort.
                                            if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                                return;
                                            }
                                        }
                                        match turn {
                                            IdleTurn::Command(command) => {
                                                gc_reclaimed_while_idle = false;
                                                local_isolate.defer_gc();
                                                let Some(command) = command else {
                                                    return;
                                                };
                                                let _executor_busy =
                                                    super::executor::ExecutorRequestGuard::enter();
                                                if !handle_isolate_command_or_fail(
                                                    &mut runtime,
                                                    &event_tx,
                                                    &worker_name,
                                                    generation,
                                                    isolate_id,
                                                    command,
                                                ).await {
                                                    return;
                                                }
                                                if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                                    return;
                                                }
                                            }
                                            IdleTurn::Event => {
                                                gc_reclaimed_while_idle = false;
                                                local_isolate.clear_activity();
                                            }
                                            IdleTurn::Collect => {
                                                gc_sleep_armed = false;
                                                if local_isolate.can_collect() {
                                                    if super::executor::executor_recently_busy(50) {
                                                        // Defer GC when sibling isolates on this shared
                                                        // executor thread are actively serving requests so
                                                        // idle reclamation never adds tail latency.
                                                        local_isolate.defer_gc();
                                                    } else {
                                                        isolate_byte_budget.reclaim_idle();
                                                        runtime.reclaim_inactive_gc_space();
                                                        // Debounce process-wide snapshot and allocator sweeps so a
                                                        // burst of N isolates going idle together runs one sweep
                                                        // instead of N redundant sweeps.
                                                        static LAST_GLOBAL_SWEEP_MS: AtomicU64 =
                                                            AtomicU64::new(0);
                                                        let now_ms = crate::ops::process_mono_ms(
                                                            Instant::now(),
                                                        );
                                                        let prev_ms = LAST_GLOBAL_SWEEP_MS
                                                            .load(Ordering::Relaxed);
                                                        if now_ms.saturating_sub(prev_ms) >= 250
                                                            && LAST_GLOBAL_SWEEP_MS
                                                                .compare_exchange(
                                                                    prev_ms,
                                                                    now_ms,
                                                                    Ordering::AcqRel,
                                                                    Ordering::Relaxed,
                                                                )
                                                                .is_ok()
                                                        {
                                                            let _ = dd_v8::reclaim_idle_bootstrap_snapshots(Some(
                                                                std::time::Duration::from_millis(200),
                                                            ));
                                                            dd_v8::reclaim_process_allocator_pages();
                                                        }
                                                        static RECLAIMED_COLD_PAGES_ONCE: std::sync::atomic::AtomicBool =
                                                            std::sync::atomic::AtomicBool::new(false);
                                                        if !RECLAIMED_COLD_PAGES_ONCE
                                                            .swap(true, std::sync::atomic::Ordering::AcqRel)
                                                        {
                                                            dd_v8::reclaim_process_allocator_pages();
                                                            dd_v8::reclaim_cold_file_backed_pages();
                                                        }
                                                        gc_reclaimed_while_idle = true;
                                                    }
                                                }
                                            }
                                            IdleTurn::IdleHibernate => {
                                                if !super::executor::executor_is_busy()
                                                    && local_isolate.can_collect()
                                                    && runtime.pending_io_count() == 0
                                                    && !has_open_memory_transaction(&runtime)
                                                    && runtime.prepare_to_hibernate()
                                                {
                                                    let was_accepting =
                                                        thread_direct_isolate.is_accepting();
                                                    thread_direct_isolate.set_accepting(false);
                                                    if !thread_direct_isolate.is_direct_idle()
                                                        || !command_rx.is_empty()
                                                    {
                                                        if was_accepting {
                                                            thread_direct_isolate
                                                                .set_accepting(true);
                                                        }
                                                        gc_reclaimed_while_idle = false;
                                                    } else {
                                                        clear_runtime_entrypoints(&mut runtime);
                                                        let hib = match (*runtime).hibernate(&[]) {
                                                            Ok(hib) => hib,
                                                            Err(error) => {
                                                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                                    worker_name: worker_name.clone(),
                                                                    generation,
                                                                    isolate_id,
                                                                    error: PlatformError::runtime(error.to_string()),
                                                                }).await;
                                                                return;
                                                            }
                                                        };
                                                        *thread_v8_handle
                                                            .lock()
                                                            .expect("v8 handle mutex poisoned") = None;
                                                        let (bytes, detached, op_state, _heap_bytes) =
                                                            hib.into_parts();
                                                        let image = match store_hibernated_image(
                                                            io_hibernate_storage,
                                                            &hibernation_dir,
                                                            isolate_id,
                                                            bytes,
                                                        )
                                                        .await
                                                        {
                                                            Ok(image) => image,
                                                            Err(error) => {
                                                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                                    worker_name: worker_name.clone(),
                                                                    generation,
                                                                    isolate_id,
                                                                    error,
                                                                }).await;
                                                                return;
                                                            }
                                                        };
                                                        let image_bytes = image.len();
                                                        let detached_futures =
                                                            FuturesUnordered::new();
                                                        for op in detached {
                                                            detached_futures.push(
                                                                DetachedOpFuture { op: Some(op) },
                                                            );
                                                        }
                                                        let _ = event_tx
                                                            .send(RuntimeEvent::IsolateHibernated {
                                                                worker_name: worker_name.clone(),
                                                                generation,
                                                                isolate_id,
                                                                bytes: image_bytes,
                                                            })
                                                            .await;
                                                        static LAST_HIB_TRIM_MS: AtomicU64 =
                                                            AtomicU64::new(0);
                                                        let now_ms = crate::ops::process_mono_ms(
                                                            Instant::now(),
                                                        );
                                                        let prev_ms = LAST_HIB_TRIM_MS
                                                            .load(Ordering::Relaxed);
                                                        if now_ms.saturating_sub(prev_ms) >= 250
                                                            && LAST_HIB_TRIM_MS
                                                                .compare_exchange(
                                                                    prev_ms,
                                                                    now_ms,
                                                                    Ordering::AcqRel,
                                                                    Ordering::Relaxed,
                                                                )
                                                                .is_ok()
                                                        {
                                                            dd_v8::reclaim_process_allocator_pages();
                                                        }
                                                        vm_state = IsolateVmState::Hibernated(
                                                            HibernatedIsolate {
                                                                image,
                                                                op_state,
                                                                detached_futures,
                                                            },
                                                        );
                                                        continue;
                                                    }
                                                }
                                            }
                                        }
                                        vm_state = IsolateVmState::Awake {
                                            runtime,
                                            gc_reclaimed_while_idle,
                                        };
                                    }
                                }
                                IsolateVmState::Hibernated(mut slept) => {
                                    enum WakeTrigger {
                                        IoSettled(Vec<(u32, std::result::Result<dd_v8::WireValue, dd_v8::OpError>)>),
                                        Command(IsolateCommand),
                                    }
                                    let trigger = tokio::select! {
                                        Some(done) = slept.detached_futures.next(), if !slept.detached_futures.is_empty() => {
                                            let mut settled = vec![done];
                                            while let Some(Some(extra)) = slept.detached_futures.next().now_or_never() {
                                                settled.push(extra);
                                            }
                                            WakeTrigger::IoSettled(settled)
                                        }
                                        command = command_rx.recv() => {
                                            let Some(command) = command else {
                                                return;
                                            };
                                            WakeTrigger::Command(command)
                                        }
                                    };
                                    let (settled, pending_command) = match trigger {
                                        WakeTrigger::IoSettled(settled) => (settled, None),
                                        WakeTrigger::Command(command) => (Vec::new(), Some(command)),
                                    };
                                    let mut runtime = match wake_hibernated_isolate(
                                        slept,
                                        settled,
                                        snapshot,
                                        policy,
                                        execution_limits.max_isolate_heap_bytes,
                                        &module_registry,
                                        &thread_v8_handle,
                                        &event_tx,
                                        &worker_name,
                                        generation,
                                        isolate_id,
                                    )
                                    .await
                                    {
                                        Ok(runtime) => runtime,
                                        Err(error) => {
                                            let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                worker_name: worker_name.clone(),
                                                generation,
                                                isolate_id,
                                                error,
                                            }).await;
                                            return;
                                        }
                                    };
                                    if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                        return;
                                    }
                                    if let Some(command) = pending_command {
                                        if !handle_isolate_command_or_fail(
                                            &mut runtime,
                                            &event_tx,
                                            &worker_name,
                                            generation,
                                            isolate_id,
                                            command,
                                        )
                                        .await
                                        {
                                            return;
                                        }
                                        if !flush_pending_isolate_events(&pending_isolate_events, &event_tx).await {
                                            return;
                                        }
                                    }
                                    vm_state = IsolateVmState::Awake {
                                        runtime,
                                        gc_reclaimed_while_idle: false,
                                    };
                                }
                            }
                        }
                } => {},
            }
        }
        drop(admission);
        let _ = exit_event_tx
            .send(RuntimeEvent::IsolateExited {
                worker_name: exit_worker_name,
                generation,
                isolate_id,
            })
            .await;
        drop(thread_guard);
    })?;

    Ok(IsolateHandle {
        shutdown,
        slot_starting,
        id: isolate_id,
        sender: command_tx,
        direct: direct_isolate,
        v8_handle,
        startup: IsolateStartup::Starting {
            started_at: Instant::now(),
        },
        hibernated: false,
        hibernated_bytes: 0,
        internal_rescue: false,
        inflight_count: 0,
        active_websocket_sessions: 0,
        served_requests: 0,
        last_used_at: Instant::now(),
        pending_replies: HashMap::new(),
        pending_wait_until: HashMap::new(),
    })
}

pub(super) fn launch_isolate_execute(
    js_runtime: &mut dd_v8::JsRuntime,
    worker_name: &str,
    generation: u64,
    isolate_id: u64,
    command: IsolateExecutePayload,
) -> Option<RuntimeEvent> {
    let IsolateExecutePayload {
        wasm_cancel: _,
        runtime_request_id,
        completion_token,
        request_context,
        request,
        request_body,
        stream_response,
        memory_call,
        memory_route,
        dispatched_at,
        profile_memory_atomic,
        direct_reply,
    } = command;
    if profile_memory_atomic {
        let store = js_runtime
            .op_state()
            .borrow()
            .borrow::<MemoryStore>()
            .clone();
        store.record_profile(
            MemoryProfileMetricKind::RuntimeSocketDispatchWait,
            duration_us(dispatched_at.elapsed()),
            1,
        );
    }
    let mut request_body_stream_handle = 0;
    let request_context_handle;
    let completion_handle;
    let mut memory_request_scope_handle = 0;
    {
        let op_state = js_runtime.op_state();
        let mut op_state = op_state.borrow_mut();
        if let Some(request_body) = request_body {
            let max_request_body_bytes = op_state
                .borrow::<crate::ops::RuntimeExecutionLimits>()
                .max_request_body_bytes;
            request_body_stream_handle =
                register_request_body_stream(&mut op_state, request_body, max_request_body_bytes);
        }
        if let Some(route) = memory_route {
            let route = *route;
            memory_request_scope_handle = register_memory_request_scope(
                &mut op_state,
                route.binding,
                route.key,
                route.owner_epoch,
            );
        }
        request_context_handle =
            register_request_secret_context_opt(&mut op_state, request_context);
        completion_handle = crate::ops::register_active_request_context(
            &mut op_state,
            runtime_request_id.clone(),
            completion_token.clone(),
            request_context_handle,
        );
        if let Some(reply) = direct_reply {
            op_state
                .borrow_mut::<super::direct::DirectRequestReplies>()
                .insert(completion_handle, request_context_handle, reply);
        }
    }
    let debug_tracing_enabled = tracing::enabled!(Level::DEBUG);
    let execute_span = if debug_tracing_enabled {
        let span = tracing::debug_span!(
            "runtime.isolate.execute",
            worker.name = %worker_name,
            worker.generation = generation,
            isolate.id = isolate_id,
            runtime.request_id = %runtime_request_id,
            request.id = %request.request_id
        );
        set_span_parent_from_traceparent(&span, traceparent_from_headers(&request.headers));
        Some(span)
    } else {
        None
    };
    let dispatch = || {
        let started_at = debug_tracing_enabled.then(Instant::now);
        if let Err(error) = dispatch_worker_request(
            js_runtime,
            WorkerDispatchRequest {
                request_id: &runtime_request_id,
                request_context_handle,
                completion_handle,
                memory_request_scope_handle,
                request_body_stream_handle,
                stream_response,
                memory_call: memory_call.as_deref(),
                dispatched_at: Some(dispatched_at),
                request,
            },
        ) {
            let direct_reply = {
                let op_state = js_runtime.op_state();
                let mut op_state = op_state.borrow_mut();
                let direct_reply = op_state
                    .try_borrow_mut::<super::direct::DirectRequestReplies>()
                    .and_then(|replies| replies.take_reply(completion_handle, false));
                clear_request_body_stream(&mut op_state, request_body_stream_handle);
                crate::ops::clear_memory_request_scope(&mut op_state, memory_request_scope_handle);
                crate::ops::clear_memory_handles(&mut op_state, request_context_handle);
                clear_request_secret_context(&mut op_state, request_context_handle);
                direct_reply
            };
            tracing::warn!(
                dispatch_ms = started_at.map_or(0, |t| t.elapsed().as_millis() as u64),
                error = %error,
                "failed to dispatch request into isolate"
            );
            if let Some(reply) = direct_reply {
                reply.fail(error);
                return None;
            }
            Some(RuntimeEvent::RequestFinished {
                worker_name: Arc::from(worker_name),
                generation,
                isolate_id,
                request_id: runtime_request_id,
                completion_token,
                finished_at: Instant::now(),
                wait_until_count: 0,
                completed_stream_body: None,
                body_permit: None,
                known_content_type: None,
                result: Err(error),
            })
        } else {
            if let Some(started_at) = started_at {
                tracing::debug!(
                    dispatch_ms = started_at.elapsed().as_millis() as u64,
                    "request dispatched into isolate event loop"
                );
            }
            None
        }
    };
    if let Some(span) = execute_span {
        span.in_scope(dispatch)
    } else {
        dispatch()
    }
}

async fn handle_isolate_command(
    js_runtime: &mut dd_v8::JsRuntime,
    event_tx: &RuntimeEventSender,
    worker_name: &str,
    generation: u64,
    isolate_id: u64,
    command: IsolateCommand,
) -> Result<bool> {
    match command {
        IsolateCommand::Execute(payload) => {
            let launch_error = {
                let scope = super::local_execution::LocalServiceScope::enter();
                let err = launch_isolate_execute(
                    js_runtime,
                    worker_name,
                    generation,
                    isolate_id,
                    *payload,
                );
                let _ = scope.finish_and_drain();
                err
            };
            if launch_error.is_none() {
                crate::ops::drain_deferred_local_service_fetches(js_runtime)
                    .map_err(|error| PlatformError::runtime(error.to_string()))?;
            }
            if let Some(error) = launch_error {
                let _ = event_tx.send(error).await;
            }
            Ok(true)
        }
        IsolateCommand::Abort { runtime_request_id } => {
            let request_context_handle = {
                let op_state = js_runtime.op_state();
                let mut op_state = op_state.borrow_mut();
                let request_context_handle = crate::ops::active_request_context_handle_for_request(
                    &op_state,
                    &runtime_request_id,
                );
                if let Some(request_context_handle) = request_context_handle {
                    crate::ops::clear_memory_handles(&mut op_state, request_context_handle);
                }
                request_context_handle
            };
            if let Some(request_context_handle) = request_context_handle {
                abort_worker_request_handle(js_runtime, request_context_handle)?;
            }
            Ok(true)
        }
    }
}

async fn handle_isolate_command_or_fail(
    js_runtime: &mut dd_v8::JsRuntime,
    event_tx: &RuntimeEventSender,
    worker_name: &str,
    generation: u64,
    isolate_id: u64,
    command: IsolateCommand,
) -> bool {
    match handle_isolate_command(
        js_runtime,
        event_tx,
        worker_name,
        generation,
        isolate_id,
        command,
    )
    .await
    {
        Ok(continue_running) => continue_running,
        Err(error) => {
            let _ = event_tx
                .send(RuntimeEvent::IsolateFailed {
                    worker_name: worker_name.to_string(),
                    generation,
                    isolate_id,
                    error,
                })
                .await;
            false
        }
    }
}

enum PureWasmVmState {
    Awake(Box<dd_v8::PureWasmInstance>),
    Hibernated(HibernatedImage),
}

fn spawn_pure_wasm_isolate_thread(
    start: IsolateThreadStart,
    wasm_bytes: Arc<[u8]>,
) -> Result<IsolateHandle> {
    let IsolateThreadStart {
        admission,
        console,
        execution_limits,
        io_hibernate_after,
        io_hibernate_storage,
        hibernation_dir,
        worker_name,
        generation,
        isolate_id,
        event_tx,
        thread_tracker,
        executor_pool,
        activate,
        ..
    } = start;
    let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(());
    let slot_starting = Arc::clone(&admission.starting);
    let (command_tx, mut command_rx) = mpsc::channel(ISOLATE_COMMAND_CHANNEL_CAPACITY);
    let direct_isolate = super::direct::DirectIsolate::new(command_tx.clone());
    let v8_handle = Arc::new(StdMutex::new(None));
    let thread_v8_handle = Arc::clone(&v8_handle);
    let exit_event_tx = event_tx.clone();
    let exit_worker_name = worker_name.clone();
    let spawn_worker_name = worker_name.clone();
    let thread_guard = thread_tracker.register();

    executor_pool.spawn_isolate(&spawn_worker_name, move |executor_guard| async move {
        let startup_shutdown = shutdown_rx.clone();
        {
            let _executor_guard = executor_guard;
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {},
                _ = async move {
                        let module = match dd_v8::PureWasmModule::compile(&wasm_bytes) {
                            Ok(module) => module,
                            Err(error) => {
                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                    worker_name: worker_name.clone(),
                                    generation,
                                    isolate_id,
                                    error: PlatformError::runtime(error.to_string()),
                                }).await;
                                return;
                            }
                        };
                        let active_request_id = Arc::new(StdMutex::new(String::new()));
                        let log_cb: dd_v8::PureWasmLogFn = {
                            let console = console.clone();
                            let worker_name = worker_name.clone();
                            let active_request_id = Arc::clone(&active_request_id);
                            Arc::new(move |message: &str| {
                                let request_id = active_request_id
                                    .lock()
                                    .expect("wasm request_id mutex poisoned")
                                    .clone();
                                let _ = console.0.send(crate::ops::WorkerConsoleLine {
                                    worker: worker_name.clone(),
                                    request_id,
                                    level: crate::ops::WorkerConsoleLevel::Info,
                                    message: message.to_string(),
                                });
                            })
                        };
                        let max_mem = execution_limits.max_isolate_heap_bytes;
                        let instance = match dd_v8::PureWasmInstance::new(
                            Arc::clone(&module),
                            max_mem,
                            Some(Arc::clone(&log_cb)),
                        ) {
                            Ok(instance) => instance,
                            Err(error) => {
                                let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                    worker_name: worker_name.clone(),
                                    generation,
                                    isolate_id,
                                    error: PlatformError::runtime(error.to_string()),
                                }).await;
                                return;
                            }
                        };
                        *thread_v8_handle.lock().expect("v8 handle mutex poisoned") =
                            Some(instance.handle());
                        if startup_shutdown.has_changed().unwrap_or(true) {
                            return;
                        }
                        let _ = event_tx.send(RuntimeEvent::IsolateReady {
                            worker_name: worker_name.clone(),
                            generation,
                            isolate_id,
                        }).await;

                        // A staged generation cannot run background work until publication.
                        if let Some(activate) = activate
                            && activate.await.is_err()
                        {
                            return;
                        }

                        let mut vm_state = PureWasmVmState::Awake(Box::new(instance));
                        loop {
                            match vm_state {
                                PureWasmVmState::Awake(mut instance) => {
                                    let next_cmd = if let Some(delay) = io_hibernate_after {
                                        tokio::select! {
                                            command = command_rx.recv() => match command {
                                                Some(cmd) => Some(cmd),
                                                None => return,
                                            },
                                            _ = tokio::time::sleep(delay) => None,
                                        }
                                    } else {
                                        match command_rx.recv().await {
                                            Some(cmd) => Some(cmd),
                                            None => return,
                                        }
                                    };

                                    match next_cmd {
                                        Some(command) => {
                                            let keep_running = execute_pure_wasm_command(
                                                &mut instance,
                                                &active_request_id,
                                                &execution_limits,
                                                &event_tx,
                                                &worker_name,
                                                generation,
                                                isolate_id,
                                                command,
                                            )
                                            .await;
                                            if !keep_running {
                                                return;
                                            }
                                            vm_state = PureWasmVmState::Awake(instance);
                                        }
                                        None => {
                                            let bytes = match (*instance).hibernate() {
                                                Ok(bytes) => bytes,
                                                Err(error) => {
                                                    let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                        worker_name: worker_name.clone(),
                                                        generation,
                                                        isolate_id,
                                                        error: PlatformError::runtime(error.to_string()),
                                                    }).await;
                                                    return;
                                                }
                                            };
                                            *thread_v8_handle
                                                .lock()
                                                .expect("v8 handle mutex poisoned") = None;
                                            let image = match store_hibernated_image(
                                                io_hibernate_storage,
                                                &hibernation_dir,
                                                isolate_id,
                                                bytes,
                                            )
                                            .await
                                            {
                                                Ok(image) => image,
                                                Err(error) => {
                                                    let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                        worker_name: worker_name.clone(),
                                                        generation,
                                                        isolate_id,
                                                        error,
                                                    }).await;
                                                    return;
                                                }
                                            };
                                            let image_bytes = image.len();
                                            let _ = event_tx.send(RuntimeEvent::IsolateHibernated {
                                                worker_name: worker_name.clone(),
                                                generation,
                                                isolate_id,
                                                bytes: image_bytes,
                                            }).await;
                                            vm_state = PureWasmVmState::Hibernated(image);
                                        }
                                    }
                                }
                                PureWasmVmState::Hibernated(image) => {
                                    let Some(command) = command_rx.recv().await else {
                                        return;
                                    };
                                    let bytes = match image.load().await {
                                        Ok(bytes) => bytes,
                                        Err(error) => {
                                            let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                worker_name: worker_name.clone(),
                                                generation,
                                                isolate_id,
                                                error,
                                            }).await;
                                            return;
                                        }
                                    };
                                    let mut instance = match dd_v8::PureWasmInstance::wake(
                                        Arc::clone(&module),
                                        max_mem,
                                        Some(Arc::clone(&log_cb)),
                                        &bytes,
                                    ) {
                                        Ok(instance) => Box::new(instance),
                                        Err(error) => {
                                            let _ = event_tx.send(RuntimeEvent::IsolateFailed {
                                                worker_name: worker_name.clone(),
                                                generation,
                                                isolate_id,
                                                error: PlatformError::runtime(error.to_string()),
                                            }).await;
                                            return;
                                        }
                                    };
                                    drop(bytes);
                                    *thread_v8_handle.lock().expect("v8 handle mutex poisoned") =
                                        Some(instance.handle());
                                    let _ = event_tx.send(RuntimeEvent::IsolateWoken {
                                        worker_name: worker_name.clone(),
                                        generation,
                                        isolate_id,
                                    }).await;
                                    let keep_running = execute_pure_wasm_command(
                                        &mut instance,
                                        &active_request_id,
                                        &execution_limits,
                                        &event_tx,
                                        &worker_name,
                                        generation,
                                        isolate_id,
                                        command,
                                    )
                                    .await;
                                    if !keep_running {
                                        return;
                                    }
                                    vm_state = PureWasmVmState::Awake(instance);
                                }
                            }
                        }
                } => {},
            }
        }
        drop(admission);
        let _ = exit_event_tx
            .send(RuntimeEvent::IsolateExited {
                worker_name: exit_worker_name,
                generation,
                isolate_id,
            })
            .await;
        drop(thread_guard);
    })?;

    Ok(IsolateHandle {
        shutdown,
        slot_starting,
        id: isolate_id,
        sender: command_tx,
        direct: direct_isolate,
        v8_handle,
        startup: IsolateStartup::Starting {
            started_at: Instant::now(),
        },
        hibernated: false,
        hibernated_bytes: 0,
        internal_rescue: false,
        inflight_count: 0,
        active_websocket_sessions: 0,
        served_requests: 0,
        last_used_at: Instant::now(),
        pending_replies: HashMap::new(),
        pending_wait_until: HashMap::new(),
    })
}

#[allow(clippy::too_many_arguments)]
async fn execute_pure_wasm_command(
    instance: &mut dd_v8::PureWasmInstance,
    active_request_id: &StdMutex<String>,
    execution_limits: &crate::ops::RuntimeExecutionLimits,
    event_tx: &RuntimeEventSender,
    worker_name: &str,
    generation: u64,
    isolate_id: u64,
    command: IsolateCommand,
) -> bool {
    match command {
        IsolateCommand::Execute(payload) => {
            let IsolateExecutePayload {
                wasm_cancel,
                runtime_request_id,
                completion_token,
                mut request,
                request_body,
                stream_response,
                ..
            } = *payload;
            let cancel = wasm_cancel.expect("pure Wasm dispatch carries a cancellation token");
            let invoke_result = async {
                if let Some(mut rx) = request_body {
                    loop {
                        let chunk = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(PlatformError::runtime("request was aborted")),
                            chunk = rx.recv() => chunk,
                        };
                        let Some(chunk) = chunk else { break };
                        let chunk = chunk.map_err(PlatformError::bad_request)?;
                        if request.body.len().saturating_add(chunk.len()) > execution_limits.max_request_body_bytes {
                            return Err(PlatformError::bad_request("request body exceeded limit"));
                        }
                        request.body.extend_from_slice(&chunk);
                    }
                }

                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                *active_request_id.lock().expect("wasm request_id mutex poisoned") = runtime_request_id.to_string();
                instance.invoke_cancelable(dd_v8::PureWasmRequest {
                    method: &request.method,
                    url: &request.url,
                    headers: &request.headers,
                    body: &request.body,
                }, now_ms, execution_limits.max_response_body_bytes, &cancel)
                .map_err(|error| PlatformError::runtime(error.to_string()))
            }.await;

            active_request_id
                .lock()
                .expect("wasm request_id mutex poisoned")
                .clear();

            match invoke_result {
                Ok(resp) if stream_response => {
                    let status = resp.status;
                    let _ = event_tx
                        .send(RuntimeEvent::ResponseStart {
                            worker_name: worker_name.to_string(),
                            request_id: runtime_request_id.to_string(),
                            completion_token: completion_token.to_string(),
                            status,
                            headers: resp.headers,
                            first_chunk: None,
                        })
                        .await;
                    if !resp.body.is_empty() {
                        let (reply_tx, reply_rx) = oneshot::channel();
                        let _ = event_tx
                            .send(RuntimeEvent::ResponseChunk {
                                worker_name: worker_name.to_string(),
                                request_id: runtime_request_id.to_string(),
                                completion_token: completion_token.to_string(),
                                chunk: Bytes::from(resp.body),
                                reply: reply_tx,
                            })
                            .await;
                        let _ = reply_rx.await;
                    }
                    let _ = event_tx
                        .send(RuntimeEvent::RequestFinished {
                            worker_name: Arc::from(worker_name),
                            generation,
                            isolate_id,
                            request_id: runtime_request_id,
                            completion_token,
                            finished_at: Instant::now(),
                            wait_until_count: 0,
                            completed_stream_body: None,
                            body_permit: None,
                            known_content_type: None,
                            result: Ok(WorkerOutput {
                                status,
                                headers: Vec::new(),
                                body: Vec::new(),
                            }),
                        })
                        .await;
                }
                Ok(resp) => {
                    let _ = event_tx
                        .send(RuntimeEvent::RequestFinished {
                            worker_name: Arc::from(worker_name),
                            generation,
                            isolate_id,
                            request_id: runtime_request_id,
                            completion_token,
                            finished_at: Instant::now(),
                            wait_until_count: 0,
                            completed_stream_body: None,
                            body_permit: None,
                            known_content_type: None,
                            result: Ok(WorkerOutput {
                                status: resp.status,
                                headers: resp.headers,
                                body: resp.body,
                            }),
                        })
                        .await;
                }
                Err(error) => {
                    let _ = event_tx
                        .send(RuntimeEvent::RequestFinished {
                            worker_name: Arc::from(worker_name),
                            generation,
                            isolate_id,
                            request_id: runtime_request_id,
                            completion_token,
                            finished_at: Instant::now(),
                            wait_until_count: 0,
                            completed_stream_body: None,
                            body_permit: None,
                            known_content_type: None,
                            result: Err(error),
                        })
                        .await;
                }
            }
            !instance.is_terminated()
        }
        IsolateCommand::Abort { .. } => true,
    }
}
