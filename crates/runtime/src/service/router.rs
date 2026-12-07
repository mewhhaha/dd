use super::*;
mod assist;
use assist::{IdleScheduler, SchedulerState, Turn};

#[derive(Clone, Default)]
pub(super) struct WorkerRoutes {
    snapshot: Arc<ArcSwap<HashMap<String, Arc<WorkerRoute>>>>,
}

#[derive(Clone)]
pub(super) struct WorkerRoute {
    assist: Arc<IdleScheduler>,
    direct: Arc<ArcSwapOption<super::direct::DirectPool>>,
    pub(super) commands: mpsc::Sender<RuntimeCommand>,
    pub(super) internal: mpsc::Sender<RuntimeCommand>,
    pub(super) cancellation: mpsc::UnboundedSender<RuntimeCommand>,
    pub(super) events: RuntimeEventSender,
}

impl WorkerRoutes {
    pub(super) fn get(&self, worker: &str) -> Option<Arc<WorkerRoute>> {
        self.snapshot.load().get(worker).cloned()
    }

    pub(super) fn insert(&self, worker: String, route: Arc<WorkerRoute>) {
        self.snapshot.rcu(|snapshot| {
            let mut next = (**snapshot).clone();
            next.insert(worker.clone(), Arc::clone(&route));
            next
        });
    }

    pub(super) fn remove(&self, worker: &str, commands: &mpsc::Sender<RuntimeCommand>) {
        self.snapshot.rcu(|snapshot| {
            if !snapshot
                .get(worker)
                .is_some_and(|route| route.commands.same_channel(commands))
            {
                return Arc::clone(snapshot);
            }
            let mut next = (**snapshot).clone();
            next.remove(worker);
            Arc::new(next)
        });
    }

    pub(super) fn clear(&self) {
        self.snapshot.store(Arc::new(HashMap::new()));
    }

    pub(super) fn all(&self) -> Arc<HashMap<String, Arc<WorkerRoute>>> {
        self.snapshot.load_full()
    }
}

#[derive(Clone, Copy)]
pub(super) enum CommandLane {
    Request,
    Internal,
}

#[derive(Clone)]
pub(crate) struct RuntimeCommandSender {
    coordinator: mpsc::Sender<RuntimeCommand>,
    routes: WorkerRoutes,
    lane: CommandLane,
    admission: Arc<RuntimeAdmission>,
}

pub(crate) struct DirectInternalDispatch {
    pub(crate) runtime_request_id: crate::ops::CompactToken,
    pub(crate) ready_rx: local_execution::StreamReplyReceiver,
    pub(crate) isolate: Arc<super::direct::DirectIsolate>,
    pub(crate) wall_timeout: Duration,
    pub(crate) max_response_body_bytes: usize,
    pub(crate) deferred_local: bool,
}

impl RuntimeCommandSender {
    pub(super) fn new(
        coordinator: mpsc::Sender<RuntimeCommand>,
        routes: WorkerRoutes,
        lane: CommandLane,
        admission: Arc<RuntimeAdmission>,
    ) -> Self {
        Self {
            coordinator,
            routes,
            lane,
            admission,
        }
    }

    fn admit(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<RuntimeCommand, Box<(RuntimeCommand, PlatformError)>> {
        let (bytes, internal) = match &command {
            RuntimeCommand::Invoke {
                request,
                request_body,
                ..
            }
            | RuntimeCommand::InvokeStream {
                request,
                request_body,
                ..
            }
            | RuntimeCommand::OpenWebsocket {
                request,
                request_body,
                ..
            } => (
                super::dispatch::estimate_pending_invoke_bytes(request, request_body.is_some()),
                false,
            ),
            RuntimeCommand::InvokeInternal(invoke) if invoke.queue_admission.is_none() => (
                super::dispatch::estimate_pending_invoke_bytes(
                    &invoke.request,
                    invoke.request_body.is_some(),
                )
                .saturating_add(
                    invoke
                        .memory_call
                        .as_ref()
                        .map_or(0, MemoryExecutionCall::queued_bytes),
                ),
                true,
            ),
            RuntimeCommand::ServiceBindingFetchStart { request, .. } => (
                super::dispatch::estimate_pending_invoke_bytes(request, false),
                true,
            ),
            RuntimeCommand::SendWebsocketFrame { frame, .. } => {
                (frame.len().saturating_add(1024), true)
            }
            _ => return Ok(command),
        };
        match self.admission.reserve_queue(bytes, internal) {
            Ok(admission) => Ok(RuntimeCommand::Admitted {
                command: Box::new(command),
                admission,
            }),
            Err(error) => Err(Box::new((command, error))),
        }
    }

    pub(in crate::service) fn terminal_assist(
        &self,
        worker: &str,
    ) -> Option<std::sync::Weak<IdleScheduler>> {
        let routes = self.routes.snapshot.load();
        let route = routes.get(worker)?;
        Some(Arc::downgrade(&route.assist))
    }

    fn destination(&self, command: &RuntimeCommand) -> mpsc::Sender<RuntimeCommand> {
        if self.coordinator.is_closed()
            || matches!(
                command,
                RuntimeCommand::Deploy { .. }
                    | RuntimeCommand::StageDeployment { .. }
                    | RuntimeCommand::CheckDeployment { .. }
            )
        {
            return self.coordinator.clone();
        }
        let routes = self.routes.snapshot.load();
        let route = command.worker_name().and_then(|worker| routes.get(worker));
        match (route, self.lane) {
            (Some(route), CommandLane::Request) => route.commands.clone(),
            (Some(route), CommandLane::Internal) => route.internal.clone(),
            (None, _) => self.coordinator.clone(),
        }
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn try_dispatch_direct_internal_stream(
        &self,
        target_worker: &str,
        request: WorkerInvocation,
    ) -> std::result::Result<DirectInternalDispatch, WorkerInvocation> {
        if self.coordinator.is_closed()
            || !matches!(self.lane, CommandLane::Internal)
            || !super::direct::is_direct_eligible_request(&request)
        {
            return Err(request);
        }
        let bytes = super::dispatch::estimate_pending_invoke_bytes(&request, false);
        if !self.admission.can_admit_direct(bytes) {
            return Err(request);
        }
        let routes = self.routes.snapshot.load();
        let Some(entry) = routes.get(target_worker) else {
            return Err(request);
        };
        let direct_guard = entry.direct.load();
        let Some(direct_pool) = direct_guard.as_ref() else {
            return Err(request);
        };
        let runtime_request_id = next_runtime_token_compact("svc");
        let (ready_tx, ready_rx) = local_execution::service_reply_channel();
        match direct_pool.try_dispatch_remote(runtime_request_id.clone(), request, ready_tx) {
            Ok(dispatched) => {
                if dispatched.request_scale_up {
                    let _ = entry.internal.try_send(RuntimeCommand::ScaleUpHint {
                        worker_name: direct_pool.worker_name.as_ref().to_owned(),
                        generation: direct_pool.generation,
                    });
                }
                Ok(DirectInternalDispatch {
                    runtime_request_id,
                    ready_rx,
                    isolate: dispatched.isolate,
                    wall_timeout: direct_pool.request_wall_timeout,
                    max_response_body_bytes: direct_pool.max_response_body_bytes,
                    deferred_local: dispatched.deferred_local,
                })
            }
            Err((request, _)) => Err(request),
        }
    }

    pub(crate) fn try_dispatch_direct_internal_stream_local_only(
        &self,
        target_worker: &str,
        method: &str,
        url: &str,
    ) -> Option<DirectInternalDispatch> {
        if self.coordinator.is_closed() || !matches!(self.lane, CommandLane::Internal) {
            return None;
        }
        let bytes = method.len().saturating_add(url.len()).saturating_add(64);
        if !self.admission.can_admit_direct(bytes) {
            return None;
        }
        let routes = self.routes.snapshot.load();
        let entry = routes.get(target_worker)?;
        let direct_guard = entry.direct.load();
        let direct_pool = direct_guard.as_ref()?;
        let runtime_request_id = next_runtime_token_compact("svc");
        let (ready_tx, ready_rx) = local_execution::service_reply_channel();
        let dispatched = direct_pool.try_dispatch_local_only(
            runtime_request_id.clone(),
            method,
            url,
            ready_tx,
        )?;
        if dispatched.request_scale_up {
            let _ = entry.internal.try_send(RuntimeCommand::ScaleUpHint {
                worker_name: direct_pool.worker_name.as_ref().to_owned(),
                generation: direct_pool.generation,
            });
        }
        Some(DirectInternalDispatch {
            runtime_request_id,
            ready_rx,
            isolate: dispatched.isolate,
            wall_timeout: direct_pool.request_wall_timeout,
            max_response_body_bytes: direct_pool.max_response_body_bytes,
            deferred_local: dispatched.deferred_local,
        })
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn try_dispatch_direct_public_stream(
        &self,
        route: &PublicWorkerRoute,
        request: WorkerInvocation,
    ) -> std::result::Result<
        (
            crate::ops::CompactToken,
            local_execution::StreamReplyReceiver,
            Option<Arc<super::direct::DirectIsolate>>,
        ),
        WorkerInvocation,
    > {
        if self.coordinator.is_closed()
            || !matches!(self.lane, CommandLane::Request)
            || !super::direct::is_direct_eligible_request(&request)
        {
            return Err(request);
        }
        let bytes = super::dispatch::estimate_pending_invoke_bytes(&request, false);
        if !self.admission.can_admit_direct(bytes) {
            return Err(request);
        }
        let routes = self.routes.snapshot.load();
        let Some(entry) = routes.get(route.worker_name()) else {
            return Err(request);
        };

        // Fast path A: 100% lock-free per-isolate direct pool (all N isolates,
        // local-thread or cross-thread, inline completion without IdleScheduler).
        if let Some(direct_pool) = entry.direct.load().as_ref() {
            let runtime_request_id = next_runtime_token_compact("req");
            let (ready_tx, ready_rx) = local_execution::stream_reply_channel();
            match direct_pool.try_dispatch_with_route(
                Some(route),
                runtime_request_id.clone(),
                request,
                ready_tx,
            ) {
                Ok(dispatched) => {
                    if dispatched.request_scale_up {
                        let _ = entry.internal.try_send(RuntimeCommand::ScaleUpHint {
                            worker_name: direct_pool.worker_name.as_ref().to_owned(),
                            generation: direct_pool.generation,
                        });
                    }
                    return Ok((runtime_request_id, ready_rx, Some(dispatched.isolate)));
                }
                Err((request, _)) => {
                    if !entry.assist.can_dispatch_fast() {
                        return Err(request);
                    }
                    let runtime_request_id = next_runtime_token_compact("req");
                    let (ready_tx, ready_rx) = local_execution::stream_reply_channel();
                    return match entry.assist.try_dispatch_direct_parts(
                        InvocationTarget::Public(route.clone()),
                        runtime_request_id.clone(),
                        request,
                        ready_tx,
                    ) {
                        Ok(()) => Ok((runtime_request_id, ready_rx, None)),
                        Err((_, _, request, _)) => Err(request),
                    };
                }
            }
        }

        if !entry.assist.can_dispatch_fast() {
            return Err(request);
        }
        let runtime_request_id = next_runtime_token_compact("req");
        let (ready_tx, ready_rx) = local_execution::stream_reply_channel();
        match entry.assist.try_dispatch_direct_parts(
            InvocationTarget::Public(route.clone()),
            runtime_request_id.clone(),
            request,
            ready_tx,
        ) {
            Ok(()) => Ok((runtime_request_id, ready_rx, None)),
            Err((_, _, request, _)) => Err(request),
        }
    }

    pub(crate) async fn send(
        &self,
        mut command: RuntimeCommand,
    ) -> std::result::Result<(), Box<mpsc::error::SendError<RuntimeCommand>>> {
        if !self.coordinator.is_closed()
            && matches!(self.lane, CommandLane::Request)
            && let RuntimeCommand::InvokeStream {
                target,
                request,
                request_body: None,
                ..
            } = &command
            && super::direct::is_direct_eligible_request(request)
        {
            let bytes = super::dispatch::estimate_pending_invoke_bytes(request, false);
            if self.admission.can_admit_direct(bytes) {
                let routes = self.routes.snapshot.load();
                if let Some(route) = routes.get(target.worker_name()) {
                    if let Some(direct_pool) = route.direct.load().as_ref() {
                        let RuntimeCommand::InvokeStream {
                            target,
                            runtime_request_id,
                            request,
                            request_body: None,
                            ready,
                        } = command
                        else {
                            unreachable!()
                        };
                        match direct_pool.try_dispatch(
                            &target,
                            runtime_request_id.clone(),
                            request,
                            ready,
                        ) {
                            Ok(dispatched) => {
                                if dispatched.request_scale_up {
                                    let _ = route.internal.try_send(RuntimeCommand::ScaleUpHint {
                                        worker_name: direct_pool.worker_name.as_ref().to_owned(),
                                        generation: direct_pool.generation,
                                    });
                                }
                                return Ok(());
                            }
                            Err((request, ready)) => {
                                command = RuntimeCommand::InvokeStream {
                                    target,
                                    runtime_request_id,
                                    request,
                                    request_body: None,
                                    ready,
                                };
                            }
                        }
                    }
                    if route.assist.can_dispatch_fast() {
                        match route.assist.try_dispatch_direct(command) {
                            Ok(()) => return Ok(()),
                            Err(unsent) => command = unsent,
                        }
                    }
                }
            }
        }
        let command = match self.admit(command) {
            Ok(command) => command,
            Err(failure) => {
                let (command, error) = *failure;
                command.reject(error);
                return Ok(());
            }
        };
        self.destination(&command)
            .send(command)
            .await
            .map_err(Box::new)
    }

    pub(crate) fn try_send(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<(), Box<mpsc::error::TrySendError<RuntimeCommand>>> {
        let command = self.admit(command).map_err(|failure| {
            let (command, _) = *failure;
            Box::new(mpsc::error::TrySendError::Full(command))
        })?;
        self.destination(&command)
            .try_send(command)
            .map_err(Box::new)
    }

    pub(super) async fn cancel_request(&self, worker_name: String, runtime_request_id: String) {
        let command = RuntimeCommand::Cancel {
            worker_name,
            runtime_request_id,
        };
        if let Some(route) = command
            .worker_name()
            .and_then(|worker| self.routes.get(worker))
        {
            let _ = route.cancellation.send(command);
        } else {
            let _ = self.coordinator.send(command).await;
        }
    }

    pub(super) fn blocking_send(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<(), Box<mpsc::error::SendError<RuntimeCommand>>> {
        let command = match self.admit(command) {
            Ok(command) => command,
            Err(failure) => {
                let (command, error) = *failure;
                command.reject(error);
                return Ok(());
            }
        };
        self.destination(&command)
            .blocking_send(command)
            .map_err(Box::new)
    }

    pub(super) fn worker_schedulers(&self) -> usize {
        self.routes.all().len()
    }

    pub(super) fn is_closed(&self) -> bool {
        self.coordinator.is_closed()
    }
}

#[derive(Clone)]
pub(super) struct RuntimeCancellationSender {
    coordinator: mpsc::UnboundedSender<RuntimeCommand>,
    routes: WorkerRoutes,
}

impl RuntimeCancellationSender {
    pub(super) fn new(
        coordinator: mpsc::UnboundedSender<RuntimeCommand>,
        routes: WorkerRoutes,
    ) -> Self {
        Self {
            coordinator,
            routes,
        }
    }

    pub(super) fn send(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<(), Box<mpsc::error::SendError<RuntimeCommand>>> {
        match command
            .worker_name()
            .and_then(|worker| self.routes.get(worker))
        {
            Some(route) => route.cancellation.send(command),
            None => self.coordinator.send(command),
        }
        .map_err(Box::new)
    }
}

impl RuntimeCommand {
    pub(super) fn worker_name(&self) -> Option<&str> {
        match self {
            Self::Admitted { command, .. } => command.worker_name(),
            Self::CheckDeployment { worker_name, .. }
            | Self::DiscardStagedDeployment { worker_name, .. }
            | Self::Undeploy { worker_name, .. }
            | Self::Cancel { worker_name, .. }
            | Self::ScaleUpHint { worker_name, .. }
            | Self::PairCoLocatedCallee { worker_name }
            | Self::CapacityAvailable { worker_name }
            | Self::ReclaimIdle { worker_name, .. }
            | Self::Stats { worker_name, .. }
            | Self::DebugDump { worker_name, .. }
            | Self::OpenWebsocket { worker_name, .. }
            | Self::SendWebsocketFrame { worker_name, .. }
            | Self::WaitWebsocketFrame { worker_name, .. }
            | Self::DrainWebsocketFrame { worker_name, .. }
            | Self::CloseWebsocket { worker_name, .. } => Some(worker_name),
            Self::Invoke { target, .. } | Self::InvokeStream { target, .. } => {
                Some(target.worker_name())
            }
            Self::Deploy { prepared, .. } | Self::StageDeployment { prepared, .. } => {
                Some(&prepared.worker_name)
            }
            Self::ServiceBindingFetchStart { owner_worker, .. } => Some(owner_worker),
            Self::InvokeInternal(invoke) => Some(&invoke.worker_name),
            #[cfg(test)]
            Self::ForceFailIsolate { worker_name, .. } => Some(worker_name),
            Self::Shutdown { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct AdmissionSnapshot {
    pub(super) regular: usize,
    pub(super) rescue: usize,
    pub(super) starting: usize,
}

#[derive(Default)]
pub(super) struct SharedMemoryOutboxWorkerStats {
    pub(super) pending_shards: AtomicUsize,
    pub(super) in_flight_shards: AtomicUsize,
    pub(super) parallelism_limit: AtomicUsize,
    pub(super) parallelism_peak: AtomicUsize,
    pub(super) duplicate_schedule_coalesced_count: AtomicU64,
    pub(super) task_failure_count: AtomicU64,
    pub(super) shard_requeue_count: AtomicU64,
}

impl SharedMemoryOutboxWorkerStats {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn update(
        &self,
        pending_shards: usize,
        in_flight_shards: usize,
        parallelism_limit: usize,
        parallelism_peak: usize,
        duplicate_schedule_coalesced_count: u64,
        task_failure_count: u64,
        shard_requeue_count: u64,
    ) {
        self.pending_shards.store(pending_shards, Ordering::Relaxed);
        self.in_flight_shards
            .store(in_flight_shards, Ordering::Relaxed);
        self.parallelism_limit
            .store(parallelism_limit, Ordering::Relaxed);
        self.parallelism_peak
            .fetch_max(parallelism_peak, Ordering::Relaxed);
        self.duplicate_schedule_coalesced_count
            .store(duplicate_schedule_coalesced_count, Ordering::Relaxed);
        self.task_failure_count
            .store(task_failure_count, Ordering::Relaxed);
        self.shard_requeue_count
            .store(shard_requeue_count, Ordering::Relaxed);
    }
}

pub(super) type IdleCandidate = (Instant, Arc<str>, u64, u64);

#[derive(Default)]
struct IdleIsolateIndex {
    by_worker: HashMap<Arc<str>, IdleCandidate>,
    lru: std::collections::BTreeSet<IdleCandidate>,
    retiring: HashSet<(Arc<str>, u64, u64)>,
}

#[derive(Default)]
struct ScaleUpWaiters {
    queue: VecDeque<Arc<str>>,
    members: HashSet<Arc<str>>,
}

#[derive(Clone, Copy, Default)]
struct IsolateCounters {
    regular: usize,
    rescue: usize,
    starting: usize,
}

pub(super) struct RuntimeAdmission {
    counters: StdMutex<IsolateCounters>,
    regular_count: AtomicUsize,
    queued_requests: AtomicUsize,
    queued_bytes: AtomicUsize,
    max_queued_requests: usize,
    max_queued_bytes: usize,
    reserved_internal_requests: usize,
    idle_index: StdMutex<IdleIsolateIndex>,
    scale_up_waiters: StdMutex<ScaleUpWaiters>,
    outbox_subscribers: StdMutex<HashSet<Arc<str>>>,
    routes: WorkerRoutes,
    pub(super) outbox_stats: SharedMemoryOutboxWorkerStats,
    pub(super) response_bytes: Arc<tokio::sync::Semaphore>,
    pub(super) websocket_bytes: Arc<tokio::sync::Semaphore>,
}

impl RuntimeAdmission {
    pub(super) fn new(config: &RuntimeConfig, routes: WorkerRoutes) -> Arc<Self> {
        Arc::new(Self {
            counters: StdMutex::new(IsolateCounters::default()),
            regular_count: AtomicUsize::new(0),
            queued_requests: AtomicUsize::new(0),
            queued_bytes: AtomicUsize::new(0),
            max_queued_requests: config.max_global_queued_requests,
            max_queued_bytes: config.max_global_queued_bytes,
            reserved_internal_requests: config.reserved_internal_queued_requests_per_worker,
            idle_index: StdMutex::new(IdleIsolateIndex::default()),
            scale_up_waiters: StdMutex::new(ScaleUpWaiters::default()),
            outbox_subscribers: StdMutex::new(HashSet::new()),
            routes,
            outbox_stats: SharedMemoryOutboxWorkerStats::default(),
            response_bytes: Arc::new(tokio::sync::Semaphore::new(
                config.max_buffered_response_bytes,
            )),
            websocket_bytes: Arc::new(tokio::sync::Semaphore::new(
                config.max_buffered_websocket_bytes,
            )),
        })
    }

    #[inline]
    pub(super) fn regular_slots_used(&self) -> usize {
        self.regular_count.load(Ordering::Acquire)
    }

    pub(super) fn set_outbox_subscriber(&self, worker: &str, interested: bool) {
        let mut subscribers = self
            .outbox_subscribers
            .lock()
            .expect("outbox subscribers lock poisoned");
        if interested {
            if !subscribers.contains(worker) {
                subscribers.insert(Arc::<str>::from(worker));
            }
        } else {
            subscribers.remove(worker);
        }
    }

    pub(super) fn outbox_subscribers_snapshot(&self) -> Vec<Arc<str>> {
        self.outbox_subscribers
            .lock()
            .expect("outbox subscribers lock poisoned")
            .iter()
            .cloned()
            .collect()
    }

    #[inline]
    pub(super) fn can_admit_direct(&self, bytes: usize) -> bool {
        let requests = self.queued_requests.load(Ordering::Acquire);
        let used_bytes = self.queued_bytes.load(Ordering::Acquire);
        requests < self.max_queued_requests
            && used_bytes.saturating_add(bytes) <= self.max_queued_bytes
    }

    pub(super) fn publish_idle_isolate(
        &self,
        worker: &str,
        candidate: Option<(Instant, Arc<str>, u64, u64)>,
    ) {
        let mut index = self.idle_index.lock().expect("idle isolate lock poisoned");
        if let Some(previous) = index.by_worker.remove(worker) {
            index.lru.remove(&previous);
        }
        if let Some(candidate) = candidate {
            let retiring_key = (Arc::clone(&candidate.1), candidate.2, candidate.3);
            if index.retiring.contains(&retiring_key) {
                return;
            }
            let key = if candidate.1.as_ref() == worker {
                Arc::clone(&candidate.1)
            } else {
                Arc::<str>::from(worker)
            };
            index.lru.insert(candidate.clone());
            index.by_worker.insert(key, candidate);
        }
    }

    pub(super) fn clear_retiring(&self, worker: &str, generation: u64, isolate_id: u64) {
        let mut index = self.idle_index.lock().expect("idle isolate lock poisoned");
        let key = (Arc::<str>::from(worker), generation, isolate_id);
        index.retiring.remove(&key);
    }

    /// Directly signals the single oldest non-retiring idle isolate in O(log W)
    /// instead of waking every worker scheduler in the process.
    pub(super) fn request_lru_reclaim(
        &self,
        requester_worker: &str,
        requester_generation: u64,
    ) -> bool {
        loop {
            let victim = {
                let mut index = self.idle_index.lock().expect("idle isolate lock poisoned");
                let Some(oldest) = index.lru.pop_first() else {
                    return false;
                };
                index.by_worker.remove(oldest.1.as_ref());
                let key = (Arc::clone(&oldest.1), oldest.2, oldest.3);
                if !index.retiring.insert(key) {
                    continue;
                }
                oldest
            };
            let (_, victim_worker, generation, isolate_id) = victim;
            if let Some(route) = self.routes.get(victim_worker.as_ref())
                && route
                    .internal
                    .try_send(RuntimeCommand::ReclaimIdle {
                        worker_name: victim_worker.as_ref().to_owned(),
                        generation,
                        isolate_id,
                        requester_worker: requester_worker.to_owned(),
                        requester_generation,
                    })
                    .is_ok()
            {
                return true;
            }
            // Route disappeared or internal channel full; release claim and try next oldest.
            self.clear_retiring(victim_worker.as_ref(), generation, isolate_id);
        }
    }

    pub(super) fn register_scale_up_waiter(&self, worker: &str) {
        let mut waiters = self
            .scale_up_waiters
            .lock()
            .expect("scale-up waiters lock poisoned");
        if waiters.members.contains(worker) {
            return;
        }
        let key = Arc::<str>::from(worker);
        waiters.members.insert(Arc::clone(&key));
        waiters.queue.push_back(key);
    }

    pub(super) fn notify_capacity_available(&self) {
        loop {
            let next_worker = {
                let mut waiters = self
                    .scale_up_waiters
                    .lock()
                    .expect("scale-up waiters lock poisoned");
                let Some(worker) = waiters.queue.pop_front() else {
                    return;
                };
                waiters.members.remove(worker.as_ref());
                worker
            };
            if let Some(route) = self.routes.get(next_worker.as_ref()) {
                match route.internal.try_send(RuntimeCommand::CapacityAvailable {
                    worker_name: next_worker.as_ref().to_owned(),
                }) {
                    Ok(()) => return,
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // Target worker already has unread internal traffic and will wake on its own.
                        return;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => continue,
                }
            }
        }
    }

    pub(super) fn snapshot(&self) -> AdmissionSnapshot {
        let counters = *self
            .counters
            .lock()
            .expect("runtime admission lock poisoned");
        AdmissionSnapshot {
            regular: counters.regular,
            rescue: counters.rescue,
            starting: counters.starting,
        }
    }

    pub(super) fn reserve_queue(
        self: &Arc<Self>,
        bytes: usize,
        internal: bool,
    ) -> Result<QueueAdmission> {
        let limit = self.max_queued_requests
            + if internal {
                self.reserved_internal_requests
            } else {
                0
            };
        let mut requests = self.queued_requests.load(Ordering::Acquire);
        loop {
            if requests >= limit {
                return Err(PlatformError::overloaded(format!(
                    "runtime queue is full (max {limit} queued requests)"
                )));
            }
            match self.queued_requests.compare_exchange_weak(
                requests,
                requests + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => requests = observed,
            }
        }

        let mut used_bytes = self.queued_bytes.load(Ordering::Acquire);
        loop {
            let Some(next_bytes) = used_bytes.checked_add(bytes) else {
                self.queued_requests.fetch_sub(1, Ordering::AcqRel);
                return Err(PlatformError::overloaded(format!(
                    "runtime queue byte budget is full (max {} bytes)",
                    self.max_queued_bytes
                )));
            };
            if next_bytes > self.max_queued_bytes {
                self.queued_requests.fetch_sub(1, Ordering::AcqRel);
                return Err(PlatformError::overloaded(format!(
                    "runtime queue byte budget is full (max {} bytes)",
                    self.max_queued_bytes
                )));
            }
            match self.queued_bytes.compare_exchange_weak(
                used_bytes,
                next_bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => used_bytes = observed,
            }
        }

        Ok(QueueAdmission {
            admission: Arc::clone(self),
            bytes,
            held: AtomicBool::new(true),
        })
    }

    pub(super) fn reserve_isolate(
        self: &Arc<Self>,
        config: &RuntimeConfig,
        policy: IsolateSpawnPolicy,
    ) -> Option<IsolateAdmission> {
        let mut counters = self
            .counters
            .lock()
            .expect("runtime admission lock poisoned");
        let reservation = if counters.regular < config.max_global_isolates
            && !matches!(policy, IsolateSpawnPolicy::InternalRescueOnly)
        {
            counters.regular += 1;
            self.regular_count
                .store(counters.regular, Ordering::Release);
            IsolateSlotReservation::Regular
        } else if !matches!(policy, IsolateSpawnPolicy::WithinGlobalBudget)
            && counters.rescue < config.max_global_isolates
        {
            counters.rescue += 1;
            IsolateSlotReservation::InternalRescue
        } else {
            return None;
        };
        counters.starting += 1;
        Some(IsolateAdmission {
            admission: Arc::clone(self),
            reservation,
            starting: Arc::new(AtomicBool::new(true)),
        })
    }

    pub(super) fn isolate_ready(&self, starting: &AtomicBool) {
        if starting.swap(false, Ordering::AcqRel) {
            self.counters
                .lock()
                .expect("runtime admission lock poisoned")
                .starting -= 1;
        }
    }
}

pub(crate) struct QueueAdmission {
    admission: Arc<RuntimeAdmission>,
    bytes: usize,
    held: AtomicBool,
}

impl QueueAdmission {
    pub(super) fn resize(&mut self, bytes: usize) -> Result<()> {
        if bytes == self.bytes {
            return Ok(());
        }
        if bytes < self.bytes {
            let delta = self.bytes - bytes;
            self.admission
                .queued_bytes
                .fetch_sub(delta, Ordering::AcqRel);
            self.bytes = bytes;
            return Ok(());
        }
        let delta = bytes - self.bytes;
        let mut used = self.admission.queued_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = used.checked_add(delta) else {
                return Err(PlatformError::overloaded(format!(
                    "runtime queue byte budget is full (max {} bytes)",
                    self.admission.max_queued_bytes
                )));
            };
            if next > self.admission.max_queued_bytes {
                return Err(PlatformError::overloaded(format!(
                    "runtime queue byte budget is full (max {} bytes)",
                    self.admission.max_queued_bytes
                )));
            }
            match self.admission.queued_bytes.compare_exchange_weak(
                used,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.bytes = bytes;
                    return Ok(());
                }
                Err(observed) => used = observed,
            }
        }
    }

    pub(super) fn release(&self) {
        if self.held.swap(false, Ordering::AcqRel) {
            self.admission
                .queued_requests
                .fetch_sub(1, Ordering::AcqRel);
            self.admission
                .queued_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

impl Drop for QueueAdmission {
    fn drop(&mut self) {
        self.release();
    }
}

pub(super) struct IsolateAdmission {
    admission: Arc<RuntimeAdmission>,
    pub(super) reservation: IsolateSlotReservation,
    pub(super) starting: Arc<AtomicBool>,
}

impl Drop for IsolateAdmission {
    fn drop(&mut self) {
        let released_regular = {
            let mut counters = self
                .admission
                .counters
                .lock()
                .expect("runtime admission lock poisoned");
            let regular = match self.reservation {
                IsolateSlotReservation::Regular => {
                    counters.regular -= 1;
                    self.admission
                        .regular_count
                        .store(counters.regular, Ordering::Release);
                    true
                }
                IsolateSlotReservation::InternalRescue => {
                    counters.rescue -= 1;
                    false
                }
            };
            if self.starting.swap(false, Ordering::AcqRel) {
                counters.starting -= 1;
            }
            regular
        };
        if released_regular {
            self.admission.notify_capacity_available();
        }
    }
}

impl RuntimeCommand {
    pub(super) fn reject(self, error: PlatformError) {
        match self {
            Self::Admitted { command, .. } => command.reject(error),
            Self::CheckDeployment { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Deploy { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::StageDeployment { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Undeploy { reply, .. }
            | Self::WaitWebsocketFrame { reply, .. }
            | Self::CloseWebsocket { reply, .. }
            | Self::Shutdown { reply } => {
                let _ = reply.send(Err(error));
            }
            Self::Invoke { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::SendWebsocketFrame { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::InvokeInternal(invoke) => {
                let _ = invoke.reply.send(Err(error));
            }
            Self::InvokeStream { ready, .. } => {
                let _ = ready.send(Err(error));
            }
            Self::OpenWebsocket { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::DrainWebsocketFrame { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Stats { reply, .. } => {
                let _ = reply.send(None);
            }
            Self::DebugDump { reply, .. } => {
                let _ = reply.send(None);
            }
            Self::ServiceBindingFetchStart { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Cancel { .. }
            | Self::ScaleUpHint { .. }
            | Self::PairCoLocatedCallee { .. }
            | Self::CapacityAvailable { .. }
            | Self::ReclaimIdle { .. }
            | Self::DiscardStagedDeployment { .. } => {}
            #[cfg(test)]
            Self::ForceFailIsolate { reply, .. } => {
                let _ = reply.send(false);
            }
        }
    }
}

pub(super) async fn run_runtime_coordinator(
    start: RuntimeThreadStart,
    worker_scheduler: Option<tokio::runtime::Handle>,
) {
    let RuntimeThreadStart {
        mut receiver,
        mut cancel_receiver,
        mut cancellation_receiver,
        runtime_fast_sender,
        routes,
        admission,
        worker_http_lanes,
        executor_pool,
        egress_pool,
        asset_catalog,
        bootstrap_snapshot,
        console,
        inspector,
        kv_store,
        memory_store,
        cache_store,
        config,
        storage,
        control_store,
        module_registry,
    } = start;
    let (event_tx, mut event_rx) = mpsc::channel(4096);
    let (memory_outbox_drain_sender, memory_outbox_drain_receiver) = memory_outbox_worker_channel();
    let memory_outbox_worker = tokio::spawn(run_memory_outbox_worker(
        memory_store.clone(),
        event_tx,
        memory_outbox_drain_receiver,
        storage.memory_outbox_max_concurrent_shards,
        memory_outbox_scan_interval(config.scale_tick),
    ));
    let init = WorkerManagerInit {
        bootstrap_snapshot,
        console,
        inspector,
        kv_store,
        memory_store,
        memory_outbox_drain_sender,
        cache_store,
        config,
        hibernation_dir: storage.store_dir.join("hibernation"),
        control_store,
        module_registry,
        runtime_fast_sender,
        asset_catalog,
        admission,
        worker_http_lanes,
        executor_pool: executor_pool.clone(),
        egress_pool,
    };
    let mut workers = JoinSet::new();
    let mut outbox_deliveries = JoinSet::new();
    let shutdown_reply = loop {
        tokio::select! {
            command = async {
                tokio::select! {
                    biased;
                    Some(command) = cancellation_receiver.recv() => Some(command),
                    Some(command) = cancel_receiver.recv() => Some(command),
                    Some(command) = receiver.recv() => Some(command),
                    else => None,
                }
            } => {
                let Some(command) = command else { break None; };
                if let RuntimeCommand::Shutdown { reply } = command {
                    break Some(reply);
                }
                let worker = command.worker_name().expect("worker command has a destination").to_string();
                let mut command = command;
                loop {
                    let route = match routes.get(&worker) {
                        Some(route) if !route.commands.is_closed() => route,
                        _ if matches!(command, RuntimeCommand::Deploy { .. } | RuntimeCommand::StageDeployment { .. }) => {
                            let (commands, command_rx) = mpsc::channel(256);
                            let (internal, internal_rx) = mpsc::channel(super::facade::RUNTIME_FAST_COMMAND_CHANNEL_CAPACITY);
                            let (cancellation, cancellation_rx) = mpsc::unbounded_channel();
                            let (events, events_rx) = mpsc::channel(4096);
                            let assist = Arc::new(IdleScheduler::new());
                            let direct = Arc::new(ArcSwapOption::empty());
                            let route = Arc::new(WorkerRoute {
                                commands,
                                internal,
                                cancellation,
                                events,
                                assist: Arc::clone(&assist),
                                direct: Arc::clone(&direct),
                            });
                            routes.insert(worker.clone(), Arc::clone(&route));
                            let scheduler_worker = worker.clone();
                            let scheduler_init = init.clone();
                            let retired_commands = route.commands.clone();
                            let scheduler_events = route.events.clone();
                            let task = async move {
                                run_worker_scheduler(
                                    scheduler_worker.clone(),
                                    scheduler_init,
                                    command_rx,
                                    internal_rx,
                                    cancellation_rx,
                                    events_rx,
                                    scheduler_events,
                                    assist,
                                    direct,
                                )
                                .await;
                                (scheduler_worker, retired_commands)
                            };
                            if let Some(executor) = &worker_scheduler {
                                workers.spawn_on(task, executor);
                            } else {
                                workers.spawn(task);
                            }
                            route
                        }
                        _ => {
                            if let RuntimeCommand::CheckDeployment { reply, .. } = command {
                                let _ = reply.send(Ok(()));
                                break;
                            }
                            command.reject(PlatformError::not_found(format!("worker {worker} is not deployed")));
                            break;
                        }
                    };
                    if matches!(command, RuntimeCommand::Cancel { .. } | RuntimeCommand::Deploy { .. } | RuntimeCommand::StageDeployment { .. } | RuntimeCommand::DiscardStagedDeployment { .. } | RuntimeCommand::CheckDeployment { .. }) {
                        // A closing scheduler cannot consume this command. Retry against its successor.
                        match route.cancellation.send(command) {
                            Ok(()) => break,
                            Err(error) => command = error.0,
                        }
                    } else {
                        match route.commands.try_send(command) {
                            Ok(()) => break,
                            Err(mpsc::error::TrySendError::Closed(unsent)) => command = unsent,
                            Err(mpsc::error::TrySendError::Full(unsent)) => {
                                unsent.reject(PlatformError::overloaded(format!("worker {worker} command queue is full")));
                                break;
                            }
                        }
                    }
                    routes.remove(&worker, &route.commands);
                }
            }
            Some(event) = event_rx.recv() => {
                match event {
                    RuntimeEvent::MemoryOutboxDelivery { shard_index, claims, saturated, reply } => {
                        let snapshot = routes.all();
                        if claims.is_empty() {
                            for worker in init.admission.outbox_subscribers_snapshot() {
                                if let Some(route) = snapshot.get(worker.as_ref()) {
                                    let (reply, _) = oneshot::channel();
                                    let _ = route.events.try_send(RuntimeEvent::MemoryOutboxDelivery {
                                        shard_index, claims: Vec::new(), saturated: false, reply,
                                    });
                                }
                            }
                            let _ = reply.send(Vec::new());
                            continue;
                        }
                        outbox_deliveries.spawn(async move {
                            let mut grouped = HashMap::<String, Vec<MemoryOutboxClaim>>::new();
                            let mut outcomes = Vec::new();
                            for claim in claims {
                                let worker = claim.namespace.split_once(':').and_then(|(length, suffix)| {
                                    length.parse::<usize>().ok().and_then(|length| suffix.get(..length))
                                });
                                if let Some(worker) = worker.filter(|worker| snapshot.contains_key(*worker)) {
                                    grouped.entry(worker.to_string()).or_default().push(claim);
                                } else {
                                    let action = if super::sessions::deliver_memory_log_effect(&claim) {
                                        MemoryOutboxDeliveryAction::Delivered
                                    } else {
                                        MemoryOutboxDeliveryAction::DroppedTerminal
                                    };
                                    outcomes.push(MemoryOutboxDeliveryOutcome {
                                        namespace: claim.namespace, memory_key: claim.memory_key,
                                        effect_id: claim.record.effect_id,
                                        action,
                                    });
                                }
                            }
                            let deliveries = grouped.into_iter().map(|(worker, claims)| {
                                let destination = snapshot[&worker].events.clone();
                                async move {
                                    let (reply, result) = oneshot::channel();
                                    destination.send(RuntimeEvent::MemoryOutboxDelivery {
                                        shard_index, claims, saturated, reply,
                                    }).await.map_err(|_| PlatformError::internal(format!("worker {worker} outbox channel closed")))?;
                                    result.await.map_err(|_| PlatformError::internal(format!("worker {worker} outbox reply closed")))
                                }
                            });
                            for result in futures_util::future::join_all(deliveries).await {
                                match result {
                                    Ok(delivered) => outcomes.extend(delivered),
                                    Err(error) => warn!(error = %error, "memory outbox delivery interrupted"),
                                }
                            }
                            let _ = reply.send(outcomes);
                        });
                    }
                    RuntimeEvent::MemoryOutboxAckFailed { shard_index } => {
                        let snapshot = routes.all();
                        for worker in init.admission.outbox_subscribers_snapshot() {
                            if let Some(route) = snapshot.get(worker.as_ref()) {
                                let _ = route.events.try_send(RuntimeEvent::MemoryOutboxAckFailed { shard_index });
                            }
                        }
                    }
                    RuntimeEvent::MemoryOutboxWorkerStats {
                        pending_shards, in_flight_shards, parallelism_limit, parallelism_peak,
                        duplicate_schedule_coalesced_count, task_failure_count, shard_requeue_count,
                    } => {
                        init.admission.outbox_stats.update(
                            pending_shards,
                            in_flight_shards,
                            parallelism_limit,
                            parallelism_peak,
                            duplicate_schedule_coalesced_count,
                            task_failure_count,
                            shard_requeue_count,
                        );
                    }
                    _ => unreachable!("isolate events are delivered directly to their worker"),
                }
            }
            Some(result) = workers.join_next() => {
                match result {
                    Ok((worker, commands)) => routes.remove(&worker, &commands),
                    Err(error) => warn!(error = %error, "worker scheduler stopped unexpectedly"),
                }
            }
            Some(result) = outbox_deliveries.join_next() => {
                if let Err(error) = result { warn!(error = %error, "outbox delivery task failed"); }
            }
        }
    };
    receiver.close();
    cancel_receiver.close();
    cancellation_receiver.close();
    let mut shutdown_replies = Vec::new();
    for route in routes.all().values() {
        let (reply, result) = oneshot::channel();
        if route
            .cancellation
            .send(RuntimeCommand::Shutdown { reply })
            .is_ok()
        {
            shutdown_replies.push(result);
        }
    }
    routes.clear();
    let mut shutdown_error = None;
    while let Some(result) = workers.join_next().await {
        if let Err(error) = result {
            shutdown_error = Some(PlatformError::internal(format!(
                "worker scheduler shutdown failed: {error}"
            )));
        }
    }
    for result in shutdown_replies {
        match result.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => shutdown_error = Some(error),
            Err(error) => {
                shutdown_error = Some(PlatformError::internal(format!(
                    "worker shutdown reply closed: {error}"
                )))
            }
        }
    }
    drop(init);
    // All worker schedulers and isolate tasks have finished; stop executor threads.
    executor_pool.shutdown();
    // Queued deliveries own reply senders that the outbox worker awaits.
    drop(event_rx);
    outbox_deliveries.abort_all();
    while outbox_deliveries.join_next().await.is_some() {}
    if let Err(error) = memory_outbox_worker.await {
        shutdown_error = Some(PlatformError::internal(format!(
            "memory outbox shutdown failed: {error}"
        )));
    }
    if let Some(reply) = shutdown_reply {
        let _ = reply.send(shutdown_error.map_or(Ok(()), Err));
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_scheduler(
    worker_name: String,
    init: WorkerManagerInit,
    receiver: mpsc::Receiver<RuntimeCommand>,
    internal_receiver: mpsc::Receiver<RuntimeCommand>,
    cancellation_receiver: mpsc::UnboundedReceiver<RuntimeCommand>,
    event_rx: RuntimeEventReceiver,
    event_tx: RuntimeEventSender,
    assist: Arc<IdleScheduler>,
    direct_pool: Arc<ArcSwapOption<super::direct::DirectPool>>,
) {
    let mut ticker = tokio::time::interval(init.config.scale_tick);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut tick_armed = false;
    let deadline_timer = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(deadline_timer);
    let mut state = Box::new(SchedulerState {
        worker_name: Arc::<str>::from(worker_name.as_str()),
        local_reply: None,
        manager: WorkerManager::new(init, direct_pool),
        receiver,
        internal_receiver,
        cancellation_receiver,
        event_rx,
        published_idle: None,
        poll_cursor: 0,
    });
    let mut shutdown_complete = false;
    loop {
        let wasm_deadline = state.manager.next_wasm_expiry_at;
        if let Some(deadline) = wasm_deadline
            && deadline_timer.deadline() != deadline.into()
        {
            deadline_timer.as_mut().reset(deadline.into());
        }
        let needs_tick = state.manager.needs_periodic_tick();
        if needs_tick && !tick_armed {
            ticker.reset();
        }
        tick_armed = needs_tick;
        let turn = {
            let parked = assist.park(state);
            let (turn, returned) = tokio::select! {
                _ = &mut deadline_timer, if wasm_deadline.is_some() => (Turn::WasmDeadline, parked.take()),
                Some(r) = parked.recv_any() => r,
                _ = ticker.tick(), if needs_tick => (Turn::Tick, parked.take()),
                else => (Turn::Stop, parked.take()),
            };
            state = returned;
            turn
        };
        state.restore_direct_reply();
        let SchedulerState {
            manager,
            receiver,
            internal_receiver,
            cancellation_receiver,
            event_rx,
            published_idle,
            ..
        } = &mut *state;
        manager.begin_runtime_batch();
        let keep_running = match turn {
            Turn::WasmDeadline => {
                manager.expire_inflight_requests(
                    &event_tx,
                    super::dispatch::RequestTimeoutScope::PureWasm,
                );
                true
            }
            Turn::Command(command) => {
                if matches!(command, RuntimeCommand::ReclaimIdle { .. }) {
                    *published_idle = None;
                }
                if matches!(command, RuntimeCommand::Shutdown { .. }) {
                    event_rx.close();
                    shutdown_complete = true;
                }
                manager.handle_command(command, &event_tx).await
            }
            Turn::Event(event) => {
                manager.handle_event(event, &event_tx).await;
                true
            }
            Turn::Tick => {
                manager.expire_temporary_workers();
                manager.expire_queued_requests();
                manager.expire_starting_isolates(&event_tx);
                manager.expire_inflight_requests(
                    &event_tx,
                    super::dispatch::RequestTimeoutScope::AllWorkers,
                );
                manager.retry_pending_memory_outbox_drains();
                manager.scale_down_idle();
                manager.process_scale_up_requests(&event_tx);
                for worker in manager.workers.keys().cloned().collect::<Vec<_>>() {
                    manager.cleanup_drained_generations_for(&worker);
                }
                true
            }
            Turn::Stop => false,
        };
        let keep_running = keep_running
            && drain_ready_runtime_work(manager, receiver, internal_receiver, event_rx, &event_tx)
                .await;
        manager.finish_runtime_batch(&event_tx);
        if receiver.is_empty()
            && internal_receiver.is_empty()
            && cancellation_receiver.is_empty()
            && event_rx.is_empty()
        {
            manager.sync_direct_pool(&worker_name);
        } else {
            manager.disable_direct_pool();
        }
        let idle_candidate = manager.oldest_idle_isolate();
        if published_idle.as_ref() != Some(&idle_candidate) {
            manager
                .admission
                .publish_idle_isolate(&worker_name, idle_candidate.clone());
            *published_idle = Some(idle_candidate);
        }
        if !keep_running {
            break;
        }
        if manager.workers.is_empty()
            && manager.staged_deployment.is_none()
            && manager.exiting_isolate_slots.is_empty()
        {
            receiver.close();
            internal_receiver.close();
            cancellation_receiver.close();
            for commands in [receiver, internal_receiver] {
                while let Ok(command) = commands.try_recv() {
                    if let Err(error) = manager.runtime_fast_sender.coordinator.send(command).await
                    {
                        error.0.reject(PlatformError::internal(
                            "runtime stopped before worker command was rerouted",
                        ));
                    }
                }
            }
            while let Ok(command) = cancellation_receiver.try_recv() {
                // The coordinator sends Shutdown only once it has stopped
                // taking commands, so it cannot take this one back; a
                // scheduler with no workers left has nothing more to stop.
                if let RuntimeCommand::Shutdown { reply } = command {
                    let _ = reply.send(Ok(()));
                    continue;
                }
                if let Err(error) = manager.runtime_fast_sender.coordinator.send(command).await {
                    error.0.reject(PlatformError::internal(
                        "runtime stopped before cancellation was rerouted",
                    ));
                }
            }
            break;
        }
        if !state.mailboxes_empty() {
            tokio::task::yield_now().await;
        }
    }
    let SchedulerState {
        manager, event_rx, ..
    } = &mut *state;
    manager.disable_direct_pool();
    manager.admission.publish_idle_isolate(&worker_name, None);
    manager.admission.set_outbox_subscriber(&worker_name, false);
    event_rx.close();
    if !shutdown_complete && let Err(error) = manager.shutdown_all().await {
        warn!(error = %error, "worker scheduler failed to stop isolates");
    }
}
