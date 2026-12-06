//! Worker manager setup, batching, and shutdown.

use super::*;

mod handling;
mod messages;
mod websocket;

pub(super) use messages::RuntimeEvent;
pub(crate) use messages::{RuntimeCommand, RuntimeFastCommandSender};

impl WorkerManager {
    pub(super) fn new(
        init: WorkerManagerInit,
        direct_pool: Arc<ArcSwapOption<super::direct::DirectPool>>,
    ) -> Self {
        let WorkerManagerInit {
            bootstrap_snapshot,
            console,
            inspector,
            kv_store,
            memory_store,
            memory_outbox_drain_sender,
            cache_store,
            config,
            hibernation_dir,
            control_store,
            module_registry,
            runtime_fast_sender,
            asset_catalog,
            admission,
            worker_http_lanes,
            executor_pool,
            egress_pool,
        } = init;
        let response_byte_budget = Arc::clone(&admission.response_bytes);
        let next_memory_entity_epoch = memory_store.owner_epoch_floor();
        Self {
            config,
            hibernation_dir,
            control_store,
            module_registry,
            bootstrap_snapshot,
            runtime_fast_sender,
            kv_store,
            memory_store,
            memory_outbox_drain_sender,
            cache_store,
            console,
            inspector,
            asset_catalog,
            workers: HashMap::new(),
            staged_deployment: None,
            queue_counters: RuntimeQueueCounters::default(),
            next_queue_expiry_at: None,
            next_wasm_expiry_at: None,
            pre_canceled: HashMap::new(),
            stream_registrations: HashMap::new(),
            response_byte_budget,
            admission,
            direct_pool,
            worker_http_lanes,
            executor_pool,
            egress_pool,
            revalidation_keys: HashSet::new(),
            revalidation_requests: HashMap::new(),
            websocket_sessions: HashMap::new(),
            websocket_handle_index: HashMap::new(),
            websocket_open_handles: HashMap::new(),
            open_handle_registry: crate::ops::MemoryOpenHandleRegistry::default(),
            websocket_outbound_frames: HashMap::new(),
            websocket_close_signals: HashMap::new(),
            websocket_frame_waiters: HashMap::new(),
            websocket_pending_frame_replies: HashMap::new(),
            websocket_open_waiters: HashMap::new(),
            runtime_batch_depth: 0,
            pending_dispatches: HashSet::new(),
            pending_cleanup_workers: HashSet::new(),
            pending_memory_outbox_shards: HashSet::new(),
            scale_up_requests: VecDeque::new(),
            scale_up_request_members: HashSet::new(),
            internal_rescue_isolate_slots: HashSet::new(),
            exiting_isolate_slots: HashMap::new(),
            isolate_thread_tracker: IsolateThreadTracker::default(),
            stats: RuntimeManagerStats::default(),
            next_generation: 1,
            next_isolate_id: 1,
            next_memory_entity_epoch,
        }
    }

    pub(super) fn begin_runtime_batch(&mut self) {
        self.runtime_batch_depth += 1;
    }

    pub(super) fn finish_runtime_batch(&mut self, event_tx: &RuntimeEventSender) {
        debug_assert!(self.runtime_batch_depth > 0);
        if self.runtime_batch_depth == 0 {
            return;
        }
        self.runtime_batch_depth -= 1;
        if self.runtime_batch_depth > 0 {
            return;
        }

        loop {
            let pending_dispatches = mem::take(&mut self.pending_dispatches);
            let pending_cleanup_workers = mem::take(&mut self.pending_cleanup_workers);
            if pending_dispatches.is_empty() && pending_cleanup_workers.is_empty() {
                break;
            }

            for (worker_name, generation) in pending_dispatches {
                self.dispatch_pool(&worker_name, generation, event_tx);
            }
            self.process_scale_up_requests(event_tx);
            for worker_name in pending_cleanup_workers {
                self.cleanup_drained_generations_for(&worker_name);
            }
        }
    }

    pub(super) fn get_pool_mut(
        &mut self,
        worker_name: &str,
        generation: u64,
    ) -> Option<&mut WorkerPool> {
        self.workers
            .get_mut(worker_name)
            .and_then(|entry| entry.pools.get_mut(&generation))
    }

    pub(super) fn disable_direct_pool(&self) {
        if let Some(previous) = self.direct_pool.swap(None) {
            previous.disable();
        }
    }

    pub(super) fn sync_direct_pool(&self, worker_name: &str) {
        if self.staged_deployment.is_some()
            || self.runtime_batch_depth > 0
            || worker_name.trim() != worker_name
            || self.pre_canceled.contains_key(worker_name)
            || self
                .config
                .queue_warn_thresholds
                .first()
                .is_some_and(|&n| n <= 1)
        {
            self.disable_direct_pool();
            return;
        }
        let Some(entry) = self.workers.get(worker_name) else {
            self.disable_direct_pool();
            return;
        };
        if entry.pools.len() != 1 {
            self.disable_direct_pool();
            return;
        }
        let Some(pool) = entry.pools.get(&entry.current_generation) else {
            self.disable_direct_pool();
            return;
        };
        if !pool.queue.is_empty()
            || pool.retired_at.is_some()
            || pool.expires_at_ms.is_some()
            || pool.internal_trace.is_some()
            || matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
        {
            self.disable_direct_pool();
            return;
        }
        let max_inflight = if pool.strict_request_isolation {
            1
        } else {
            self.config.max_inflight_per_isolate
        };
        let mut eligible = Vec::with_capacity(pool.isolates.len());
        let mut regular_count = 0usize;
        let mut has_starting = false;
        for isolate in &pool.isolates {
            if !isolate.internal_rescue {
                regular_count += 1;
            }
            if isolate.startup.is_starting() {
                has_starting = true;
            }
            let can_accept = isolate.startup.is_ready()
                && !isolate.hibernated
                && !isolate.internal_rescue
                && isolate.inflight_count == 0
                && isolate.active_websocket_sessions == 0
                && isolate.pending_wait_until.is_empty();
            isolate.direct.set_accepting(can_accept);
            if can_accept {
                eligible.push(Arc::clone(&isolate.direct));
            }
        }
        if eligible.is_empty() {
            self.disable_direct_pool();
            return;
        }
        let scale_up_allowed = !has_starting && regular_count < self.config.max_isolates_per_worker;
        if let Some(current) = self.direct_pool.load_full()
            && current.matches_topology(
                pool.generation,
                &pool.catalog_entry,
                max_inflight,
                scale_up_allowed,
                &eligible,
            )
        {
            return;
        }
        let next = Arc::new(super::direct::DirectPool::new(
            Arc::clone(&pool.request_context.worker_name),
            pool.generation,
            Arc::clone(&pool.catalog_entry),
            max_inflight,
            self.config.max_request_body_bytes,
            self.config.max_response_body_bytes,
            self.config.request_wall_timeout,
            scale_up_allowed,
            eligible,
        ));
        if let Some(previous) = self.direct_pool.swap(Some(next)) {
            previous.disable();
        }
    }

    pub(super) async fn shutdown_all(&mut self) -> Result<()> {
        self.disable_direct_pool();
        self.abort_staged_deployment(PlatformError::internal("runtime shutting down"));
        let worker_names = self.workers.keys().cloned().collect::<Vec<_>>();
        for worker_name in worker_names {
            self.reap_owned_sessions(&worker_name, None, None);
        }
        let mut clear_request_ids = Vec::new();
        let mut queued_pending = Vec::new();
        let mut dequeued_count = 0usize;
        let mut dequeued_bytes = 0usize;
        let mut exiting_slots = Vec::new();
        for (worker_name, entry) in &mut self.workers {
            for (generation, pool) in &mut entry.pools {
                while let Some(pending) = pool.queue.pop_front() {
                    dequeued_count = dequeued_count.saturating_add(1);
                    dequeued_bytes = dequeued_bytes.saturating_add(pending.queued_bytes);
                    queued_pending.push((worker_name.clone(), pending));
                }
                pool.clear_isolate_indices();
                for isolate in pool.isolates.drain(..) {
                    isolate.fail_and_shutdown(PlatformError::internal("runtime shutting down"));
                    exiting_slots.push((
                        worker_name.clone(),
                        *generation,
                        isolate.id,
                        isolate.startup,
                    ));
                    for (request_id, pending) in isolate.pending_replies {
                        clear_request_ids.push(request_id);
                        let _ = pending
                            .reply
                            .send(Err(PlatformError::internal("runtime shutting down")));
                    }
                }
            }
        }
        for (worker_name, generation, isolate_id, startup) in exiting_slots {
            self.track_exiting_isolate_slot(&worker_name, generation, isolate_id, startup);
        }
        self.account_dequeued_many(dequeued_count, dequeued_bytes);
        for (worker_name, pending) in queued_pending {
            self.reject_pending_invoke(
                &worker_name,
                pending,
                PlatformError::internal("runtime shutting down"),
            );
        }
        for request_id in clear_request_ids {
            self.clear_revalidation_for_request(&request_id);
        }
        for (_, mut registration) in std::mem::take(&mut self.stream_registrations) {
            let error = PlatformError::internal("runtime shutting down");
            if let Some(ready) = registration.ready.take() {
                let _ = ready.send(Err(error.clone()));
            } else if let Some(completion) = registration.completion.take() {
                let _ = completion.send(Err(error));
            }
        }
        for (_, waiter) in std::mem::take(&mut self.websocket_open_waiters) {
            let _ = waiter.send(Err(PlatformError::internal("runtime shutting down")));
        }
        for (_, waiters) in std::mem::take(&mut self.websocket_frame_waiters) {
            for waiter in waiters {
                let _ = waiter.send(Err(PlatformError::internal("runtime shutting down")));
            }
        }
        self.websocket_sessions.clear();
        self.websocket_handle_index.clear();
        self.websocket_open_handles.clear();
        self.open_handle_registry.clear();
        self.websocket_outbound_frames.clear();
        self.websocket_close_signals.clear();

        let thread_tracker = self.isolate_thread_tracker.clone();
        tokio::time::timeout(Duration::from_secs(10), async move {
            thread_tracker.wait_for_empty().await;
            Ok(())
        })
        .await
        .map_err(|_| PlatformError::internal("timed out waiting for isolate shutdown"))?
    }
}
