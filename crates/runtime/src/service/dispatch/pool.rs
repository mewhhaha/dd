//! Pool dispatch and isolate scaling.

use super::*;

impl WorkerManager {
    pub(crate) fn dispatch_pool(
        &mut self,
        worker_name: &str,
        generation: u64,
        event_tx: &RuntimeEventSender,
    ) {
        if self.runtime_batch_depth > 0 {
            self.pending_dispatches
                .insert((worker_name.to_string(), generation));
            return;
        }
        let max_inflight_per_isolate = self.config.max_inflight_per_isolate;
        let max_isolates = self.config.max_isolates_per_worker;
        loop {
            let (selection, spawn_needed) = {
                let Some(pool) = self.get_pool_mut(worker_name, generation) else {
                    return;
                };
                if pool.queue.is_empty() {
                    pool.log_stats("dispatch");
                    return;
                }
                let max_inflight = if pool.strict_request_isolation {
                    1
                } else {
                    max_inflight_per_isolate
                };
                let allow_memory_atomic_overflow = pool.isolates.len() >= max_isolates;
                let selection = select_dispatch_candidate(
                    pool,
                    max_inflight,
                    pool.strict_request_isolation,
                    allow_memory_atomic_overflow,
                );
                let internal_request_needs_capacity =
                    pool.queue.has_internal_request() && !pool.has_dispatch_capacity(max_inflight);
                let external_request_needs_capacity = pool.queue.has_external_request()
                    && !pool.has_regular_dispatch_capacity(max_inflight);
                let spawn_needed = selection.is_none()
                    && (internal_request_needs_capacity || external_request_needs_capacity)
                    && !pool.has_starting_isolate()
                    && (pool
                        .isolates
                        .iter()
                        .filter(|isolate| !isolate.internal_rescue)
                        .count()
                        < max_isolates
                        || internal_request_needs_capacity);
                (selection, spawn_needed)
            };

            if spawn_needed {
                self.request_scale_up(worker_name, generation);
                self.process_scale_up_requests(event_tx);
                return;
            }

            let Some(selection) = selection else {
                return;
            };
            let candidate = match selection {
                DispatchSelection::Dispatch(candidate) => candidate,
                DispatchSelection::DropStaleTarget { queue_key } => {
                    let stale = self
                        .get_pool_mut(worker_name, generation)
                        .and_then(|pool| pool.queue.remove(queue_key));
                    if let Some(stale) = stale {
                        self.account_dequeued_pending(&stale);
                        let _ = stale
                            .reply
                            .send(Err(PlatformError::runtime("target isolate is unavailable")));
                    }
                    continue;
                }
            };
            let isolate_idx = candidate.isolate_idx;
            let Some(pending_invoke) = self
                .get_pool_mut(worker_name, generation)
                .and_then(|pool| pool.queue.remove(candidate.queue_key))
            else {
                return;
            };
            self.account_dequeued_pending(&pending_invoke);

            let runtime_request_id = pending_invoke.runtime_request_id.clone();
            let internal_origin = pending_invoke.internal_origin;
            let pending_memory_key = pending_invoke
                .memory_route
                .as_ref()
                .map(|route| route.owner_key.clone());
            let active_memory_entity = pending_memory_key
                .as_ref()
                .filter(|_| pending_invoke.memory_call.is_some());
            let profile_memory_atomic = active_memory_entity.is_some();
            let memory_outbox_shard = pending_invoke
                .memory_route
                .as_ref()
                .and_then(|route| route.shard_index);
            if profile_memory_atomic {
                self.memory_store.record_profile(
                    MemoryProfileMetricKind::RuntimeSocketQueueWait,
                    duration_us(pending_invoke.enqueued_at.elapsed()),
                    1,
                );
            }
            let debug_tracing_enabled = tracing::enabled!(Level::DEBUG);
            let needs_completion_meta = debug_tracing_enabled
                || self
                    .get_pool_mut(worker_name, generation)
                    .and_then(|pool| pool.internal_trace.as_ref())
                    .is_some();
            let traceparent = if needs_completion_meta {
                traceparent_from_headers(&pending_invoke.request.headers).map(str::to_string)
            } else {
                None
            };
            let dispatch_span = if debug_tracing_enabled {
                let queue_wait_ms = pending_invoke.enqueued_at.elapsed().as_millis() as u64;
                Some(tracing::debug_span!(
                    "runtime.dispatch",
                    worker.name = %worker_name,
                    worker.generation = generation,
                    runtime.request_id = %runtime_request_id,
                    request.id = %pending_invoke.request.request_id,
                    queue.wait_ms = queue_wait_ms
                ))
            } else {
                None
            };
            if let Some(span) = dispatch_span.as_ref() {
                set_span_parent_from_traceparent(span, traceparent.as_deref());
            }
            let _dispatch_guard = dispatch_span.as_ref().map(|span| span.enter());

            let mut pending_reply = Some(pending_invoke.reply);
            let completion_token = next_runtime_token("done");
            let dispatched_at = Instant::now();
            if let Some(registration) = self.stream_registrations.get_mut(&runtime_request_id)
                && registration.worker_name == worker_name
            {
                registration.completion_token = Some(completion_token.clone());
            }
            let stream_response = self.stream_registrations.contains_key(&runtime_request_id);
            let mut send_failed = false;
            let mut pure_wasm = false;
            let active_memory_epoch = if active_memory_entity.is_some() {
                self.next_memory_entity_epoch =
                    self.next_memory_entity_epoch.saturating_add(1).max(1);
                Some(self.next_memory_entity_epoch)
            } else {
                None
            };
            if let Some(pool) = self.get_pool_mut(worker_name, generation) {
                if isolate_idx >= pool.isolates.len() {
                    continue;
                }

                let should_count_reuse = pool.isolates[isolate_idx].total_served_requests() > 0;
                if should_count_reuse {
                    pool.stats.reuse_count += 1;
                }
                let pending_kind = pending_invoke.reply_kind.clone();
                let completion_meta = needs_completion_meta.then(|| PendingReplyMeta {
                    method: pending_invoke.request.method.clone(),
                    url: pending_invoke.request.url.clone(),
                    traceparent: traceparent.clone(),
                    user_request_id: pending_invoke.request.request_id.clone(),
                });
                let active_memory_lease = active_memory_entity.as_ref().map(|owner_key| {
                    let owner_isolate_id = pool.isolates[isolate_idx].id;
                    if let Some(shard_index) = memory_outbox_shard {
                        pool.memory_shard_affinity
                            .insert(shard_index, owner_isolate_id);
                    }
                    pool.acquire_memory_entity_lease(
                        (*owner_key).clone(),
                        owner_isolate_id,
                        active_memory_epoch.expect("memory epoch must be allocated"),
                    )
                });
                let active_memory_route_epoch = active_memory_lease
                    .as_ref()
                    .map(|lease| i64::try_from(lease.epoch).unwrap_or(i64::MAX));
                let memory_route = match (pending_invoke.memory_route, active_memory_route_epoch) {
                    (Some(route), Some(epoch)) => Some(route.with_owner_epoch(epoch)),
                    (route, _) => route,
                };
                pure_wasm = matches!(pool.source, crate::ops::WorkerSource::Wasm(_));
                let wasm_cancel = pure_wasm.then(dd_v8::PureWasmCancellation::default);
                let command = pool.build_execute_command(BuildExecuteCommand {
                    wasm_cancel: wasm_cancel.clone(),
                    runtime_request_id: runtime_request_id.clone(),
                    completion_token: completion_token.clone(),
                    request: pending_invoke.request,
                    request_body: pending_invoke.request_body,
                    stream_response,
                    memory_call: pending_invoke.memory_call,
                    memory_route,
                    dispatched_at,
                    profile_memory_atomic,
                });
                let isolate = &mut pool.isolates[isolate_idx];
                isolate.served_requests += 1;
                isolate.inflight_count += 1;
                isolate.direct.set_accepting(false);
                isolate.pending_replies.insert(
                    runtime_request_id.clone(),
                    PendingReply {
                        wasm_cancel,
                        completion_token,
                        canceled: false,
                        memory_key: pending_memory_key,
                        active_memory_lease: active_memory_lease.clone(),
                        memory_outbox_shard,
                        internal_origin,
                        reply: pending_reply
                            .take()
                            .expect("pending reply must exist before dispatch"),
                        completion_meta,
                        kind: pending_kind,
                        dispatched_at,
                    },
                );
                if isolate.sender.try_send(command).is_err() {
                    isolate.inflight_count = isolate.inflight_count.saturating_sub(1);
                    pending_reply = isolate
                        .pending_replies
                        .remove(&runtime_request_id)
                        .map(|pending| pending.reply);
                    if let Some(lease) = &active_memory_lease {
                        pool.release_memory_entity_lease(lease);
                    }
                    send_failed = true;
                }
            }

            if send_failed {
                let failed = self.remove_isolate(worker_name, generation, isolate_idx);
                self.clear_revalidation_for_request(&runtime_request_id);
                if let Some(reply) = pending_reply.take() {
                    let _ = reply.send(Err(PlatformError::internal("isolate is unavailable")));
                }
                for (request_id, reply) in failed.replies {
                    self.clear_revalidation_for_request(&request_id);
                    let _ = reply.send(Err(PlatformError::internal("isolate is unavailable")));
                }
                self.fail_stream_registration(
                    worker_name,
                    &runtime_request_id,
                    PlatformError::internal("isolate is unavailable"),
                );
                continue;
            }
            if pure_wasm && self.next_wasm_expiry_at.is_none() {
                self.next_wasm_expiry_at =
                    dispatched_at.checked_add(self.config.request_wall_timeout);
            }
            // If every ready regular isolate is now executing at least one request
            // and free global capacity exists, scale up asynchronously so parallel
            // load fans out across CPU cores instead of piling onto one isolate.
            // Once live isolates across all tenants already saturate host CPU cores,
            // require stronger per-worker concurrency before duplicating a tenant.
            let global_used = self.regular_isolate_slots_used();
            let host_parallelism = std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(2)
                .max(2);
            let has_js_service_bindings = self
                .workers
                .get(worker_name)
                .and_then(|entry| entry.pools.get(&generation))
                .is_some_and(|pool| {
                    !matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
                        && !pool.deployment_config.service_bindings.is_empty()
                });
            let oversubscribed = self.executor_pool.distinct_live_workers() > host_parallelism
                && if has_js_service_bindings {
                    self.executor_pool.occupied_slot_count() >= host_parallelism
                } else {
                    global_used >= host_parallelism
                };
            let min_inflight_to_scale = if oversubscribed { 4 } else { 2 };
            let should_hint_scale_up = global_used < self.config.max_global_isolates
                && self
                    .get_pool_mut(worker_name, generation)
                    .is_some_and(|pool| {
                        pool.retired_at.is_none()
                            && !pool.has_starting_isolate()
                            && pool
                                .isolates
                                .iter()
                                .filter(|isolate| !isolate.internal_rescue)
                                .count()
                                < max_isolates
                            && {
                                let mut all_busy = true;
                                let mut has_excess_concurrency = !pool.queue.is_empty();
                                for isolate in pool.isolates.iter().filter(|isolate| {
                                    !isolate.internal_rescue && isolate.startup.is_ready()
                                }) {
                                    let inflight = isolate.total_inflight();
                                    if inflight == 0 {
                                        all_busy = false;
                                        break;
                                    }
                                    if inflight >= min_inflight_to_scale {
                                        has_excess_concurrency = true;
                                    }
                                }
                                all_busy && has_excess_concurrency
                            }
                    });
            if should_hint_scale_up
                && self
                    .spawn_isolate(
                        worker_name,
                        generation,
                        event_tx.clone(),
                        IsolateSpawnPolicy::WithinGlobalBudget,
                    )
                    .is_ok()
            {
                self.pair_co_located_service_callees(worker_name, generation);
            }
        }
    }

    pub(crate) fn ensure_min_isolates(
        &mut self,
        worker_name: &str,
        generation: u64,
        event_tx: &RuntimeEventSender,
    ) {
        let target = self
            .config
            .min_isolates
            .min(self.config.max_isolates_per_worker);
        if target <= 1 {
            return;
        }
        loop {
            if self.regular_isolate_slots_used() >= self.config.max_global_isolates {
                break;
            }
            let needs_more = self
                .workers
                .get(worker_name)
                .and_then(|entry| entry.pools.get(&generation))
                .is_some_and(|pool| {
                    pool.retired_at.is_none()
                        && pool
                            .isolates
                            .iter()
                            .filter(|isolate| !isolate.internal_rescue)
                            .count()
                            < target
                });
            if !needs_more {
                break;
            }
            if self
                .spawn_isolate(
                    worker_name,
                    generation,
                    event_tx.clone(),
                    IsolateSpawnPolicy::WithinGlobalBudget,
                )
                .is_err()
            {
                break;
            }
        }
    }

    pub(crate) fn handle_scale_up_hint(
        &mut self,
        worker_name: &str,
        generation: u64,
        event_tx: &RuntimeEventSender,
    ) {
        let clear_hint =
            |direct_pool: &arc_swap::ArcSwapOption<super::super::direct::DirectPool>| {
                if let Some(pool) = direct_pool.load().as_ref() {
                    pool.clear_scale_up_requested();
                }
            };
        let global_used = self.regular_isolate_slots_used();
        if global_used >= self.config.max_global_isolates {
            clear_hint(&self.direct_pool);
            return;
        }
        let host_parallelism = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(2)
            .max(2);
        let has_js_service_bindings = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .is_some_and(|pool| {
                !matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
                    && !pool.deployment_config.service_bindings.is_empty()
            });
        let oversubscribed = self.executor_pool.distinct_live_workers() > host_parallelism
            && if has_js_service_bindings {
                self.executor_pool.occupied_slot_count() >= host_parallelism
            } else {
                global_used >= host_parallelism
            };
        let active_lane_conns = self.worker_http_lanes.active_connections(worker_name);
        let local_contended = self
            .direct_pool
            .load()
            .as_ref()
            .is_some_and(|pool| pool.take_local_contended());
        let max_isolates = self.config.max_isolates_per_worker;
        const SCALE_UP_COOLDOWN: Duration = Duration::from_millis(35);
        const BURST_SCALE_UP_COOLDOWN: Duration = Duration::from_millis(4);
        let global_remaining = self.config.max_global_isolates.saturating_sub(global_used);
        let now = Instant::now();
        let spawn_count = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .map_or(0, |pool| {
                if pool.retired_at.is_some() || pool.has_starting_isolate() {
                    return 0;
                }
                let regular_count = pool
                    .isolates
                    .iter()
                    .filter(|isolate| !isolate.internal_rescue)
                    .count();
                if regular_count >= max_isolates {
                    return 0;
                }
                if regular_count < self.config.min_isolates {
                    return (self.config.min_isolates - regular_count).min(global_remaining);
                }
                let total_inflight: usize = pool
                    .isolates
                    .iter()
                    .filter(|isolate| !isolate.internal_rescue && isolate.startup.is_ready())
                    .map(|isolate| isolate.total_inflight())
                    .sum::<usize>()
                    .saturating_add(pool.queue.len());
                if oversubscribed {
                    if pool.queue.is_empty()
                        && pool.last_scale_up_at.is_some_and(|last| {
                            now.saturating_duration_since(last) < SCALE_UP_COOLDOWN
                        })
                    {
                        return 0;
                    }
                    if !pool.queue.is_empty()
                        || total_inflight >= regular_count.saturating_mul(4).max(4)
                    {
                        1
                    } else {
                        0
                    }
                } else {
                    let lane_demand = if local_contended {
                        active_lane_conns
                    } else {
                        0
                    };
                    if lane_demand <= regular_count && total_inflight < regular_count {
                        return 0;
                    }
                    let desired = lane_demand
                        .max(total_inflight)
                        .max(regular_count + 1)
                        .min(max_isolates);
                    if desired <= regular_count {
                        return 0;
                    }
                    let burst_cap = host_parallelism.min(max_isolates);
                    let burst_desired = desired.min(burst_cap);
                    let deep_backlog = !pool.queue.is_empty()
                        || total_inflight >= regular_count.saturating_mul(4).max(12);
                    let burst =
                        deep_backlog && burst_desired >= regular_count.saturating_mul(2).max(2);
                    let cooldown = if burst {
                        BURST_SCALE_UP_COOLDOWN
                    } else {
                        SCALE_UP_COOLDOWN
                    };
                    if pool.queue.is_empty()
                        && pool
                            .last_scale_up_at
                            .is_some_and(|last| now.saturating_duration_since(last) < cooldown)
                    {
                        return 0;
                    }
                    let step = if burst {
                        (burst_desired - regular_count).min(regular_count.max(2))
                    } else {
                        1
                    };
                    step.min(max_isolates - regular_count).min(global_remaining)
                }
            });
        if spawn_count > 0 {
            let mut spawned_any = false;
            for _ in 0..spawn_count {
                if self
                    .spawn_isolate(
                        worker_name,
                        generation,
                        event_tx.clone(),
                        IsolateSpawnPolicy::WithinGlobalBudget,
                    )
                    .is_ok()
                {
                    spawned_any = true;
                } else {
                    break;
                }
            }
            if spawned_any {
                if let Some(pool) = self.get_pool_mut(worker_name, generation) {
                    pool.last_scale_up_at = Some(now);
                }
                self.pair_co_located_service_callees(worker_name, generation);
            } else {
                clear_hint(&self.direct_pool);
            }
        } else {
            self.pair_co_located_service_callees(worker_name, generation);
            clear_hint(&self.direct_pool);
        }
    }

    /// When a JS caller scales onto additional executor cores under concurrency,
    /// notify each service-binding callee's own `WorkerManager` so warm JS
    /// callees proactively pair onto those same cores for zero-hop local
    /// dispatch instead of fanning cross-thread into a single callee isolate.
    fn pair_co_located_service_callees(&self, caller_name: &str, caller_generation: u64) {
        let Some(targets) = self
            .workers
            .get(caller_name)
            .and_then(|entry| entry.pools.get(&caller_generation))
            .and_then(|pool| {
                if pool.retired_at.is_some()
                    || matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
                    || pool.deployment_config.service_bindings.is_empty()
                {
                    return None;
                }
                let caller_regular_count = pool
                    .isolates
                    .iter()
                    .filter(|isolate| !isolate.internal_rescue)
                    .count();
                if caller_regular_count < 2 {
                    return None;
                }
                let mut targets = Vec::new();
                for binding in &pool.deployment_config.service_bindings {
                    if binding.service != caller_name && !targets.contains(&binding.service) {
                        targets.push(binding.service.clone());
                    }
                }
                (!targets.is_empty()).then_some(targets)
            })
        else {
            return;
        };

        for callee_name in targets {
            let _ = self
                .runtime_fast_sender
                .try_send(RuntimeCommand::PairCoLocatedCallee {
                    worker_name: callee_name,
                });
        }
    }

    pub(crate) fn handle_pair_co_located_callee(
        &mut self,
        worker_name: &str,
        event_tx: &RuntimeEventSender,
    ) {
        let Some(generation) = self
            .workers
            .get(worker_name)
            .map(|entry| entry.current_generation)
        else {
            return;
        };
        self.try_pair_with_js_callers(worker_name, generation, event_tx);
    }

    /// Spawns one additional isolate for a warm JS callee when an executor
    /// thread hosts a live JS service-binding caller without a co-located
    /// isolate of this worker. Chained from `IsolateReady` so rapid caller
    /// scale-up catches up cleanly across cores without ever exceeding budgets.
    pub(crate) fn try_pair_with_js_callers(
        &mut self,
        worker_name: &str,
        generation: u64,
        event_tx: &RuntimeEventSender,
    ) {
        if self.regular_isolate_slots_used() >= self.config.max_global_isolates {
            return;
        }
        let host_parallelism = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(2)
            .max(2);
        let max_isolates = self.config.max_isolates_per_worker.min(host_parallelism);
        let mut spawned_any = false;
        loop {
            if self.regular_isolate_slots_used() >= self.config.max_global_isolates {
                break;
            }
            let should_pair = self.workers.get(worker_name).is_some_and(|entry| {
                if entry.current_generation != generation {
                    return false;
                }
                let Some(pool) = entry.pools.get(&generation) else {
                    return false;
                };
                if pool.retired_at.is_some()
                    || matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
                {
                    return false;
                }
                let callee_regular_count = pool
                    .isolates
                    .iter()
                    .filter(|isolate| !isolate.internal_rescue)
                    .count();
                callee_regular_count >= 1
                    && callee_regular_count < max_isolates
                    && self.executor_pool.has_any_unpaired_js_caller(worker_name)
            });
            if !should_pair {
                break;
            }
            if self
                .spawn_isolate(
                    worker_name,
                    generation,
                    event_tx.clone(),
                    IsolateSpawnPolicy::WithinGlobalBudget,
                )
                .is_ok()
            {
                spawned_any = true;
            } else {
                break;
            }
        }
        if spawned_any {
            self.pair_co_located_service_callees(worker_name, generation);
        }
    }

    fn spawn_isolate(
        &mut self,
        worker_name: &str,
        generation: u64,
        event_tx: RuntimeEventSender,
        spawn_policy: IsolateSpawnPolicy,
    ) -> Result<()> {
        let Some(admission) = self.admission.reserve_isolate(&self.config, spawn_policy) else {
            self.stats.scale_up_budget_denied_count =
                self.stats.scale_up_budget_denied_count.saturating_add(1);
            return Err(PlatformError::overloaded(format!(
                "runtime isolate budget is exhausted (max {} global isolates)",
                self.config.max_global_isolates
            )));
        };
        let reservation = admission.reservation;
        let isolate_id = self.next_isolate_id;
        self.next_isolate_id += 1;
        let pool = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .ok_or_else(|| PlatformError::not_found("Worker not found"))?;
        let mut isolate = self.launch_isolate(pool, isolate_id, admission, event_tx, None)?;
        if matches!(reservation, IsolateSlotReservation::InternalRescue) {
            isolate.internal_rescue = true;
            self.internal_rescue_isolate_slots
                .insert(IsolateSlotKey::new(worker_name, generation, isolate.id));
        }
        if let Some(pool) = self.get_pool_mut(worker_name, generation) {
            pool.stats.spawn_count += 1;
            pool.push_isolate(isolate);
            pool.log_stats("spawn");
            Ok(())
        } else {
            isolate.request_shutdown();
            self.track_exiting_isolate_slot(worker_name, generation, isolate.id, isolate.startup);
            Err(PlatformError::internal("worker pool missing"))
        }
    }

    pub(in crate::service) fn launch_isolate(
        &self,
        pool: &WorkerPool,
        isolate_id: u64,
        admission: IsolateAdmission,
        event_tx: RuntimeEventSender,
        activate: Option<oneshot::Receiver<()>>,
    ) -> Result<IsolateHandle> {
        let mut co_locate_with = Vec::new();
        if !matches!(pool.source, crate::ops::WorkerSource::Wasm(_)) {
            for binding in &pool.deployment_config.service_bindings {
                if binding.service == pool.worker_name {
                    continue;
                }
                let target: Arc<str> = Arc::from(binding.service.as_str());
                if !co_locate_with.contains(&target) {
                    co_locate_with.push(target);
                }
            }
        }
        spawn_isolate_thread(IsolateThreadStart {
            admission,
            snapshot: pool.snapshot,
            snapshot_preloaded: pool.snapshot_preloaded,
            worker_snapshot: Arc::clone(&pool.worker_snapshot),
            source: pool.source.clone(),
            module_registry: self.module_registry.clone(),
            deployment_config: Arc::clone(&pool.deployment_config),
            request_context: pool.request_context.clone_detached(),
            policy: crate::engine::IsolatePolicy::for_config(&self.config),
            console: self.console.clone(),
            inspector: self.inspector.clone(),
            kv_store: self.kv_store.clone(),
            memory_store: self.memory_store.clone(),
            cache_store: self.cache_store.clone(),
            open_handle_registry: self.open_handle_registry.clone(),
            execution_limits: crate::ops::RuntimeExecutionLimits {
                max_request_body_bytes: self.config.max_request_body_bytes,
                max_response_body_bytes: self.config.max_response_body_bytes,
                max_isolate_heap_bytes: self.config.max_isolate_heap_bytes,
                max_buffered_response_bytes: self.config.max_buffered_response_bytes,
                response_byte_budget: Arc::clone(&self.response_byte_budget),
            },
            io_hibernate_after: self.config.io_hibernate_after,
            idle_hibernate_after: self.config.idle_hibernate_after,
            io_hibernate_storage: self.config.io_hibernate_storage,
            hibernation_dir: self.hibernation_dir.clone(),
            runtime_fast_sender: self.runtime_fast_sender.clone(),
            worker_name: pool.worker_name.clone(),
            generation: pool.generation,
            isolate_id,
            event_tx,
            thread_tracker: self.isolate_thread_tracker.clone(),
            worker_http_lanes: self.worker_http_lanes.clone(),
            executor_pool: self.executor_pool.clone(),
            co_locate_with,
            egress_pool: self.egress_pool.clone(),
            activate,
        })
    }

    fn request_scale_up(&mut self, worker_name: &str, generation: u64) {
        let key = (worker_name.to_string(), generation);
        if self.scale_up_request_members.insert(key.clone()) {
            self.scale_up_requests.push_back(key);
        }
    }

    pub(crate) fn process_scale_up_requests(&mut self, event_tx: &RuntimeEventSender) {
        let mut remaining = self.scale_up_requests.len();
        while remaining > 0 && !self.scale_up_requests.is_empty() {
            remaining -= 1;
            let Some((worker_name, generation)) = self.scale_up_requests.pop_front() else {
                break;
            };
            self.scale_up_request_members
                .remove(&(worker_name.clone(), generation));
            if !self.pool_needs_scale_up(&worker_name, generation) {
                continue;
            }
            let allow_internal_rescue =
                self.internal_rescue_available_for_pool(&worker_name, generation);
            if self.regular_isolate_slots_used() >= self.config.max_global_isolates
                && !allow_internal_rescue
            {
                self.admission.register_scale_up_waiter(&worker_name);
                // Dekker re-check: if a slot freed concurrently while registering,
                // retry immediately instead of sleeping.
                if self.regular_isolate_slots_used() >= self.config.max_global_isolates {
                    self.request_scale_up(&worker_name, generation);
                    let exiting_regular_slots = self
                        .exiting_isolate_slots
                        .keys()
                        .filter(|key| !self.internal_rescue_isolate_slots.contains(*key))
                        .count();
                    let live_slots = self
                        .regular_isolate_slots_used()
                        .saturating_sub(exiting_regular_slots);
                    if live_slots >= self.config.max_global_isolates {
                        self.admission.request_lru_reclaim(&worker_name, generation);
                    }
                    continue;
                }
            }
            let worker_regular_slots = self
                .workers
                .get(&worker_name)
                .and_then(|entry| entry.pools.get(&generation))
                .map(|pool| {
                    pool.isolates
                        .iter()
                        .filter(|isolate| !isolate.internal_rescue)
                        .count()
                })
                .unwrap_or_default();
            let spawn_policy = if allow_internal_rescue
                && worker_regular_slots >= self.config.max_isolates_per_worker
            {
                IsolateSpawnPolicy::InternalRescueOnly
            } else if allow_internal_rescue {
                IsolateSpawnPolicy::AllowInternalRescue
            } else {
                IsolateSpawnPolicy::WithinGlobalBudget
            };
            match self.spawn_isolate(&worker_name, generation, event_tx.clone(), spawn_policy) {
                Ok(()) => {
                    self.pair_co_located_service_callees(&worker_name, generation);
                    self.dispatch_pool(&worker_name, generation, event_tx);
                    if self.pool_needs_scale_up(&worker_name, generation) {
                        self.request_scale_up(&worker_name, generation);
                    }
                }
                Err(error) if error.kind() == ErrorKind::Overloaded => {
                    self.admission.register_scale_up_waiter(&worker_name);
                    self.request_scale_up(&worker_name, generation);
                    if self.regular_isolate_slots_used() >= self.config.max_global_isolates {
                        self.admission.request_lru_reclaim(&worker_name, generation);
                    } else {
                        self.admission.notify_capacity_available();
                    }
                    continue;
                }
                Err(error) => {
                    let pending = self
                        .get_pool_mut(&worker_name, generation)
                        .and_then(|pool| pool.queue.pop_front());
                    if let Some(pending) = pending {
                        self.account_dequeued_pending(&pending);
                        let _ = pending.reply.send(Err(error));
                    }
                }
            }
        }
        if !self.scale_up_requests.is_empty()
            && self.regular_isolate_slots_used() >= self.config.max_global_isolates
        {
            self.stats.scale_up_budget_denied_count =
                self.stats.scale_up_budget_denied_count.saturating_add(1);
        }
    }

    fn pool_needs_scale_up(&mut self, worker_name: &str, generation: u64) -> bool {
        let max_inflight = self.config.max_inflight_per_isolate;
        let max_isolates = self.config.max_isolates_per_worker;
        let Some(pool) = self.get_pool_mut(worker_name, generation) else {
            return false;
        };
        let max_inflight = if pool.strict_request_isolation {
            1
        } else {
            max_inflight
        };
        let internal_request_needs_capacity =
            pool.queue.has_internal_request() && !pool.has_dispatch_capacity(max_inflight);
        let external_request_needs_capacity =
            pool.queue.has_external_request() && !pool.has_regular_dispatch_capacity(max_inflight);
        !pool.queue.is_empty()
            && (internal_request_needs_capacity || external_request_needs_capacity)
            && !pool.has_starting_isolate()
            && (pool
                .isolates
                .iter()
                .filter(|isolate| !isolate.internal_rescue)
                .count()
                < max_isolates
                || internal_request_needs_capacity)
    }

    fn internal_rescue_available_for_pool(&self, worker_name: &str, generation: u64) -> bool {
        self.admission.snapshot().rescue < self.config.max_global_isolates
            && self
                .workers
                .get(worker_name)
                .and_then(|entry| entry.pools.get(&generation))
                .is_some_and(|pool| pool.queue.has_internal_request())
    }

    pub(in crate::service) fn regular_isolate_slots_used(&self) -> usize {
        self.admission.regular_slots_used()
    }

    pub(crate) fn global_isolate_slot_released(
        &mut self,
        key: &IsolateSlotKey,
        _startup: IsolateStartup,
    ) {
        self.internal_rescue_isolate_slots.remove(key);
    }
}
