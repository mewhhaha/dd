//! Isolate readiness, retirement, and worker statistics.

use super::*;

mod deployments;
mod responses;

pub(super) use deployments::deployed_worker_source;
use deployments::release_worker_source_modules;

impl WorkerManager {
    pub(crate) fn fail_isolate(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
        error: PlatformError,
    ) {
        if self
            .staged_deployment
            .as_ref()
            .is_some_and(|candidate| candidate.owns_isolate(worker_name, generation, isolate_id))
        {
            self.abort_staged_deployment(error);
            return;
        }
        if let Some(isolate) = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .and_then(|pool| pool.isolate_idx(isolate_id).map(|idx| &pool.isolates[idx]))
        {
            isolate.direct.set_accepting(false);
            isolate.direct.set_failure(error.clone());
        }
        let failed = self.remove_isolate_by_id(worker_name, generation, isolate_id);
        if !failed.removed {
            return;
        }
        for (request_id, reply) in failed.replies {
            self.clear_revalidation_for_request(&request_id);
            let _ = reply.send(Err(error.clone()));
        }
        self.fail_all_streams_for_worker(worker_name, error);
    }

    pub(crate) fn track_exiting_isolate_slot(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
        startup: IsolateStartup,
    ) {
        if self
            .staged_deployment
            .as_ref()
            .is_some_and(|candidate| candidate.owns_isolate(worker_name, generation, isolate_id))
        {
            self.abort_staged_deployment(PlatformError::runtime("staged isolate exited"));
        }
        let key = IsolateSlotKey::new(worker_name, generation, isolate_id);
        if self.exiting_isolate_slots.insert(key, startup).is_some() {
            warn!(
                worker = %worker_name,
                generation,
                isolate_id,
                "duplicate exiting isolate slot accounting"
            );
        }
    }

    pub(crate) fn handle_isolate_exited(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
    ) {
        let key = IsolateSlotKey::new(worker_name, generation, isolate_id);
        let removed = if self.exiting_isolate_slots.contains_key(&key) {
            RemovedIsolate::default()
        } else {
            self.remove_isolate_by_id(worker_name, generation, isolate_id)
        };

        if let Some(startup) = self.exiting_isolate_slots.remove(&key) {
            self.global_isolate_slot_released(&key, startup);
        } else if !removed.removed {
            warn!(
                worker = %worker_name,
                generation,
                isolate_id,
                "received exit for untracked isolate"
            );
        }

        if !removed.removed {
            return;
        }

        let error = PlatformError::internal("isolate exited");
        for (request_id, reply) in removed.replies {
            self.clear_revalidation_for_request(&request_id);
            let _ = reply.send(Err(error.clone()));
        }
        self.fail_all_streams_for_worker(worker_name, error);
    }

    pub(crate) fn mark_isolate_ready(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
    ) {
        if let Some(candidate) = self.staged_deployment.as_mut()
            && candidate.owns_isolate(worker_name, generation, isolate_id)
        {
            let isolate = &mut candidate.pool.isolates[0];
            isolate.startup = IsolateStartup::Ready;
            isolate.last_used_at = Instant::now();
            self.admission.isolate_ready(&isolate.slot_starting);
            if let Some(ready) = candidate.ready.take()
                && ready.send(Ok(true)).is_err()
            {
                self.abort_staged_deployment(PlatformError::runtime("staged deployment canceled"));
            }
            return;
        }
        let slot_starting;
        {
            let Some(pool) = self.get_pool_mut(worker_name, generation) else {
                return;
            };
            let Some(isolate) = pool
                .isolates
                .iter_mut()
                .find(|isolate| isolate.id == isolate_id)
            else {
                return;
            };
            slot_starting = Arc::clone(&isolate.slot_starting);
            isolate.startup = IsolateStartup::Ready;
            isolate.last_used_at = Instant::now();
            pool.log_stats("ready");
        }
        self.admission.isolate_ready(&slot_starting);
    }

    pub(crate) fn mark_isolate_hibernated(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
        bytes: usize,
    ) {
        let Some(pool) = self.get_pool_mut(worker_name, generation) else {
            return;
        };
        let Some(isolate) = pool
            .isolates
            .iter_mut()
            .find(|isolate| isolate.id == isolate_id)
        else {
            return;
        };
        isolate.hibernated = true;
        isolate.hibernated_bytes = bytes;
        isolate.direct.set_accepting(false);
        pool.stats.hibernate_count = pool.stats.hibernate_count.saturating_add(1);
        pool.log_stats("hibernated");
    }

    pub(crate) fn mark_isolate_woken(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
    ) {
        let Some(pool) = self.get_pool_mut(worker_name, generation) else {
            return;
        };
        let Some(isolate) = pool
            .isolates
            .iter_mut()
            .find(|isolate| isolate.id == isolate_id)
        else {
            return;
        };
        isolate.hibernated = false;
        isolate.hibernated_bytes = 0;
        pool.stats.wake_count = pool.stats.wake_count.saturating_add(1);
        pool.log_stats("woken");
    }

    pub(crate) fn finish_wait_until(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
        request_id: &str,
        completion_token: &str,
    ) {
        if let Some(pool) = self.get_pool_mut(worker_name, generation) {
            if let Some(isolate) = pool
                .isolates
                .iter_mut()
                .find(|isolate| isolate.id == isolate_id)
                && let Some(pending) = isolate.pending_wait_until.get(request_id)
                && pending.completion_token == completion_token
            {
                isolate.pending_wait_until.remove(request_id);
                if isolate.inflight_count == 0 && isolate.pending_wait_until.is_empty() {
                    isolate.last_used_at = Instant::now();
                }
            }
            pool.log_stats("wait_until_done");
        }
    }

    pub(crate) fn retire_worker_completely_with_error(
        &mut self,
        worker_name: &str,
        error: PlatformError,
    ) {
        self.asset_catalog.remove(worker_name);
        let mut clear_request_ids = Vec::new();
        self.reap_owned_sessions(worker_name, None, None);
        if let Some(mut entry) = self.workers.remove(worker_name) {
            for (_, mut pool) in entry.pools.drain() {
                release_worker_source_modules(&self.module_registry, &pool.source);
                self.account_removed_pool_queue(&pool);
                while let Some(pending) = pool.queue.pop_front() {
                    self.reject_pending_invoke(worker_name, pending, error.clone());
                }
                for isolate in pool.isolates {
                    isolate.fail_and_shutdown(error.clone());
                    self.track_exiting_isolate_slot(
                        worker_name,
                        pool.generation,
                        isolate.id,
                        isolate.startup,
                    );
                    for (request_id, pending) in isolate.pending_replies {
                        clear_request_ids.push(request_id);
                        let _ = pending.reply.send(Err(error.clone()));
                    }
                }
            }
        }
        for request_id in clear_request_ids {
            self.clear_revalidation_for_request(&request_id);
        }
        self.fail_all_streams_for_worker(worker_name, error);
    }

    pub(crate) fn remove_isolate(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_idx: usize,
    ) -> RemovedIsolate {
        let mut websocket_open_session_ids = Vec::new();
        let mut replies = Vec::new();
        let mut removed_isolate_id = None;
        let mut stale_targeted_pending = Vec::new();
        let mut stale_targeted_count = 0usize;
        let mut stale_targeted_bytes = 0usize;
        let mut removed = false;
        let mut removed_slot = None;
        if let Some(pool) = self.get_pool_mut(worker_name, generation) {
            if let Some(isolate) = pool.isolates.get_mut(isolate_idx) {
                removed_slot = Some((isolate.id, isolate.startup));
                isolate.startup = IsolateStartup::Retiring;
            }
            if let Some(isolate) = pool.swap_remove_isolate(isolate_idx) {
                let direct_served = isolate.direct.served_requests();
                if isolate.served_requests > 0 {
                    pool.stats.reuse_count = pool.stats.reuse_count.saturating_add(direct_served);
                } else {
                    pool.stats.reuse_count = pool
                        .stats
                        .reuse_count
                        .saturating_add(direct_served.saturating_sub(1));
                }
                isolate.request_shutdown();
                removed_isolate_id = Some(isolate.id);
                pool.memory_shard_affinity
                    .retain(|_, owner_isolate_id| *owner_isolate_id != isolate.id);
                stale_targeted_pending = pool.queue.drain_target_isolate_id(isolate.id);
                stale_targeted_count = stale_targeted_pending.len();
                stale_targeted_bytes = stale_targeted_pending
                    .iter()
                    .map(|pending| pending.queued_bytes)
                    .sum::<usize>();
                replies = Vec::with_capacity(isolate.pending_replies.len());
                for (request_id, pending) in isolate.pending_replies {
                    if let Some(active_memory_lease) = pending.active_memory_lease.as_ref() {
                        pool.release_memory_entity_lease(active_memory_lease);
                    }
                    match &pending.kind {
                        PendingReplyKind::WebsocketOpen { session_id } => {
                            websocket_open_session_ids.push(session_id.clone());
                        }
                        PendingReplyKind::Normal
                        | PendingReplyKind::Stream
                        | PendingReplyKind::WebsocketFrame { .. } => {}
                    }
                    replies.push((request_id, pending.reply));
                }
                removed = true;
            }
        }
        if removed && let Some((isolate_id, startup)) = removed_slot {
            self.track_exiting_isolate_slot(worker_name, generation, isolate_id, startup);
        }
        if let Some(isolate_id) = removed_isolate_id {
            self.reap_owned_sessions(worker_name, Some(generation), Some(isolate_id));
        }
        self.account_dequeued_many(stale_targeted_count, stale_targeted_bytes);
        for pending in stale_targeted_pending {
            self.reject_pending_invoke(
                worker_name,
                pending,
                PlatformError::runtime("target isolate is unavailable"),
            );
        }
        for session_id in websocket_open_session_ids {
            if let Some(waiter) = self.websocket_open_waiters.remove(&session_id) {
                let _ = waiter.send(Err(PlatformError::internal("isolate is unavailable")));
            }
        }
        if removed {
            RemovedIsolate {
                removed: true,
                replies,
            }
        } else {
            RemovedIsolate::default()
        }
    }

    pub(crate) fn remove_isolate_by_id(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
    ) -> RemovedIsolate {
        let isolate_idx = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .and_then(|pool| pool.isolate_idx(isolate_id));
        if let Some(idx) = isolate_idx {
            return self.remove_isolate(worker_name, generation, idx);
        }
        RemovedIsolate::default()
    }

    pub(crate) fn scale_down_idle(&mut self) {
        let now = Instant::now();
        let worker_names: Vec<String> = self.workers.keys().cloned().collect();
        for worker_name in worker_names {
            let generations: Vec<u64> = self
                .workers
                .get(&worker_name)
                .map(|entry| entry.pools.keys().copied().collect())
                .unwrap_or_default();
            for generation in generations {
                self.scale_down_pool(&worker_name, generation, now);
            }
            self.cleanup_drained_generations_for(&worker_name);
        }
        if dd_v8::reclaim_idle_bootstrap_snapshots(Some(Duration::from_millis(500))) {
            dd_v8::reclaim_process_allocator_pages();
        }
    }

    pub(super) fn oldest_idle_isolate(&self) -> Option<(Instant, Arc<str>, u64, u64)> {
        self.workers
            .values()
            .flat_map(|entry| {
                entry.pools.iter().flat_map(move |(generation, pool)| {
                    pool.isolates.iter().filter_map(move |isolate| {
                        if !pool.queue.is_empty()
                            || !isolate.startup.is_ready()
                            || !isolate.is_idle()
                            || !isolate.pending_replies.is_empty()
                        {
                            return None;
                        }
                        Some((
                            isolate.effective_last_used_at(),
                            &pool.request_context.worker_name,
                            *generation,
                            isolate.id,
                        ))
                    })
                })
            })
            .min()
            .map(|(last_used, worker, generation, isolate)| {
                (last_used, Arc::clone(worker), generation, isolate)
            })
    }

    pub(crate) fn needs_periodic_tick(&self) -> bool {
        if self.staged_deployment.is_some()
            || !self.exiting_isolate_slots.is_empty()
            || !self.pending_memory_outbox_shards.is_empty()
            || !self.websocket_sessions.is_empty()
            || !self.pre_canceled.is_empty()
            || !self.scale_up_requests.is_empty()
        {
            return true;
        }
        self.workers.values().any(|entry| {
            entry.pools.len() > 1
                || entry.pools.values().any(|pool| {
                    !pool.isolates.is_empty()
                        || !pool.queue.is_empty()
                        || pool.retired_at.is_some()
                        || pool.expires_at_ms.is_some()
                })
        })
    }

    pub(crate) fn retire_idle_isolate_for_budget(
        &mut self,
        target_worker: &str,
        target_generation: u64,
        target_isolate_id: u64,
        requesting_worker_name: &str,
        requesting_generation: u64,
    ) -> bool {
        if self.regular_isolate_slots_used() < self.config.max_global_isolates {
            self.admission
                .clear_retiring(target_worker, target_generation, target_isolate_id);
            let idle = self.oldest_idle_isolate();
            self.admission.publish_idle_isolate(target_worker, idle);
            return false;
        }
        let target_idx = self
            .workers
            .get(target_worker)
            .and_then(|entry| entry.pools.get(&target_generation))
            .and_then(|pool| {
                if !pool.queue.is_empty() {
                    return None;
                }
                let idx = pool.isolate_idx(target_isolate_id)?;
                let isolate = &pool.isolates[idx];
                if isolate.startup.is_ready()
                    && isolate.is_idle()
                    && isolate.pending_replies.is_empty()
                {
                    Some(idx)
                } else {
                    None
                }
            });
        let (worker_name, generation, isolate_id, isolate_idx) = if let Some(idx) = target_idx {
            (
                target_worker.to_owned(),
                target_generation,
                target_isolate_id,
                idx,
            )
        } else {
            // The originally targeted isolate became busy or exited; release its claim,
            // refresh our idle publication, and forward reclaim to the next global LRU victim.
            self.admission
                .clear_retiring(target_worker, target_generation, target_isolate_id);
            let idle = self.oldest_idle_isolate();
            self.admission.publish_idle_isolate(target_worker, idle);
            self.admission
                .request_lru_reclaim(requesting_worker_name, requesting_generation);
            return false;
        };
        // Dekker handshake: stop direct arrivals first, then verify the isolate
        // is still completely idle before retiring it.
        if let Some(pool) = self.get_pool_mut(&worker_name, generation) {
            let isolate = &pool.isolates[isolate_idx];
            isolate.direct.set_accepting(false);
            if !isolate.is_idle() {
                isolate.direct.set_accepting(true);
                self.admission
                    .clear_retiring(&worker_name, generation, isolate_id);
                let idle = self.oldest_idle_isolate();
                self.admission.publish_idle_isolate(&worker_name, idle);
                self.admission
                    .request_lru_reclaim(requesting_worker_name, requesting_generation);
                return false;
            }
            pool.stats.scale_down_count = pool.stats.scale_down_count.saturating_add(1);
            pool.log_stats("budget_pressure");
        }
        let removed = self.remove_isolate(&worker_name, generation, isolate_idx);
        debug_assert!(removed.removed);
        debug_assert!(removed.replies.is_empty());
        let next_idle = self.oldest_idle_isolate();
        self.admission.publish_idle_isolate(&worker_name, next_idle);
        tracing::debug!(
            worker = %worker_name,
            generation,
            isolate_id,
            requesting_worker = %requesting_worker_name,
            requesting_generation,
            "retired idle isolate under global budget pressure"
        );
        removed.removed
    }

    fn scale_down_pool(&mut self, worker_name: &str, generation: u64, now: Instant) {
        let min_isolates = self.config.min_isolates;
        let idle_ttl = self.config.idle_ttl;
        let internal_rescue_isolate_ids = self
            .internal_rescue_isolate_slots
            .iter()
            .filter(|key| key.worker_name == worker_name && key.generation == generation)
            .map(|key| key.isolate_id)
            .collect::<HashSet<_>>();
        let mut removed = Vec::new();
        let mut removed_slots = Vec::new();
        let mut skipped_busy = HashSet::new();
        if let Some(pool) = self.get_pool_mut(worker_name, generation) {
            if !pool.queue.is_empty() {
                return;
            }
            loop {
                let above_minimum = pool.isolates.len() > min_isolates;
                let candidate = pool
                    .isolates
                    .iter()
                    .enumerate()
                    .filter(|(_, isolate)| !skipped_busy.contains(&isolate.id))
                    .filter(|(_, isolate)| {
                        above_minimum || internal_rescue_isolate_ids.contains(&isolate.id)
                    })
                    .filter(|(_, isolate)| isolate.startup.is_ready() && isolate.is_idle())
                    .filter(|(_, isolate)| {
                        now.saturating_duration_since(isolate.effective_last_used_at()) >= idle_ttl
                    })
                    .min_by_key(|(_, isolate)| {
                        (
                            !internal_rescue_isolate_ids.contains(&isolate.id),
                            isolate.effective_last_used_at(),
                        )
                    });
                let Some((idx, _)) = candidate else {
                    break;
                };
                // Dekker handshake: stop direct arrivals, then re-verify idle.
                let candidate_id = pool.isolates[idx].id;
                pool.isolates[idx].direct.set_accepting(false);
                if !pool.isolates[idx].is_idle() {
                    pool.isolates[idx].direct.set_accepting(true);
                    skipped_busy.insert(candidate_id);
                    continue;
                }
                let isolate = pool
                    .swap_remove_isolate(idx)
                    .expect("selected isolate index must be present");
                let direct_served = isolate.direct.served_requests();
                if isolate.served_requests > 0 {
                    pool.stats.reuse_count = pool.stats.reuse_count.saturating_add(direct_served);
                } else {
                    pool.stats.reuse_count = pool
                        .stats
                        .reuse_count
                        .saturating_add(direct_served.saturating_sub(1));
                }
                removed_slots.push((isolate.id, isolate.startup));
                pool.stats.scale_down_count += 1;
                removed.push(isolate);
            }

            if !removed.is_empty() {
                pool.log_stats("scale_down");
            }
        }
        for (isolate_id, startup) in removed_slots {
            self.track_exiting_isolate_slot(worker_name, generation, isolate_id, startup);
        }

        for isolate in removed {
            isolate.request_shutdown();
            for (request_id, pending) in isolate.pending_replies {
                self.clear_revalidation_for_request(&request_id);
                let _ = pending
                    .reply
                    .send(Err(PlatformError::internal("isolate scaled down")));
            }
        }
    }

    pub(crate) fn cleanup_drained_generations_for(&mut self, worker_name: &str) {
        if self.runtime_batch_depth > 0 {
            self.pending_cleanup_workers.insert(worker_name.to_string());
            return;
        }
        let mut clear_request_ids = Vec::new();
        let mut exiting_slots = Vec::new();
        let retirement_limit = self.config.request_wall_timeout;
        let retirement_expired = self
            .workers
            .get(worker_name)
            .map(|entry| {
                entry
                    .pools
                    .iter()
                    .filter(|(_, pool)| {
                        pool.retired_at
                            .is_some_and(|retired_at| retired_at.elapsed() >= retirement_limit)
                    })
                    .map(|(generation, _)| *generation)
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        for generation in &retirement_expired {
            self.reap_owned_sessions(worker_name, Some(*generation), None);
        }
        let live_websocket_generations: HashSet<u64> = self
            .websocket_sessions
            .values()
            .filter(|session| session.worker_name == worker_name)
            .map(|session| session.generation)
            .collect();
        let drained = {
            let Some(entry) = self.workers.get(worker_name) else {
                return;
            };
            let current_generation = entry.current_generation;
            entry
                .pools
                .iter()
                .filter(|(generation, pool)| {
                    **generation != current_generation
                        && ((pool.is_drained() && !live_websocket_generations.contains(generation))
                            || retirement_expired.contains(generation))
                })
                .map(|(generation, _)| *generation)
                .collect::<Vec<_>>()
        };

        for generation in drained {
            if let Some(mut pool) = self
                .workers
                .get_mut(worker_name)
                .and_then(|entry| entry.pools.remove(&generation))
            {
                release_worker_source_modules(&self.module_registry, &pool.source);
                self.account_removed_pool_queue(&pool);
                while let Some(pending) = pool.queue.pop_front() {
                    self.reject_pending_invoke(worker_name, pending, PlatformError::runtime(
                        format!("worker {worker_name} generation {generation} exceeded its retirement deadline"),
                    ));
                }
                for isolate in pool.isolates {
                    isolate.fail_and_shutdown(PlatformError::runtime(format!(
                        "worker {worker_name} generation {generation} retired"
                    )));
                    exiting_slots.push((generation, isolate.id, isolate.startup));
                    for (request_id, pending) in isolate.pending_replies {
                        self.fail_stream_registration(
                            worker_name,
                            &request_id,
                            PlatformError::runtime(format!(
                                "worker {worker_name} generation {generation} retired"
                            )),
                        );
                        clear_request_ids.push(request_id);
                        let _ = pending
                            .reply
                            .send(Err(PlatformError::internal("worker generation retired")));
                    }
                }
                info!(worker = %pool.worker_name, generation, "retired worker generation");
            }
        }
        for request_id in clear_request_ids {
            self.clear_revalidation_for_request(&request_id);
        }
        for (generation, isolate_id, startup) in exiting_slots {
            self.track_exiting_isolate_slot(worker_name, generation, isolate_id, startup);
        }
    }

    pub(crate) fn worker_stats(&self, worker_name: &str) -> Option<WorkerStats> {
        let admission = self.admission.snapshot();
        let entry = self.workers.get(worker_name)?;
        let pool = entry.pools.get(&entry.current_generation)?;
        let mut stats = pool.stats_snapshot();
        stats.pending_memory_outbox_shards = self.pending_memory_outbox_shards.len();
        stats.max_queued_requests_per_worker = self.config.max_queued_requests_per_worker;
        stats.max_global_queued_bytes = self.config.max_global_queued_bytes;
        stats.runtime_ready_work_budget_exhausted_count =
            self.stats.ready_work_budget_exhausted_count;
        stats.runtime_max_ready_work_batch_size = self.stats.max_ready_work_batch_size;
        stats.global_isolate_budget = self.config.max_global_isolates;
        stats.global_isolates_total = admission.regular + admission.rescue;
        stats.global_isolates_starting = admission.starting;
        stats.global_internal_rescue_isolates = admission.rescue;
        stats.global_isolate_slots_available = self
            .config
            .max_global_isolates
            .saturating_sub(admission.regular);
        stats.scale_up_waiting_pools = self.scale_up_request_members.len();
        stats.scale_up_budget_denied_count = self.stats.scale_up_budget_denied_count;
        stats.memory_outbox_claim_batch_count = self.stats.memory_outbox_claim_batch_count;
        stats.memory_outbox_claim_row_count = self.stats.memory_outbox_claim_row_count;
        stats.memory_outbox_saturated_batch_count = self.stats.memory_outbox_saturated_batch_count;
        stats.memory_outbox_delivery_success_count =
            self.stats.memory_outbox_delivery_success_count;
        stats.memory_outbox_delivery_retry_count = self.stats.memory_outbox_delivery_retry_count;
        stats.memory_outbox_terminal_drop_count = self.stats.memory_outbox_terminal_drop_count;
        stats.memory_outbox_ack_failure_count = self.stats.memory_outbox_ack_failure_count;
        stats.memory_outbox_channel_full_count = self.stats.memory_outbox_channel_full_count;
        stats.memory_outbox_reschedule_count = self.stats.memory_outbox_reschedule_count;
        let outbox = &self.admission.outbox_stats;
        stats.memory_outbox_worker_pending_shards = outbox.pending_shards.load(Ordering::Relaxed);
        stats.memory_outbox_worker_in_flight_shards =
            outbox.in_flight_shards.load(Ordering::Relaxed);
        stats.memory_outbox_worker_parallelism_limit =
            outbox.parallelism_limit.load(Ordering::Relaxed);
        stats.memory_outbox_worker_parallelism_peak =
            outbox.parallelism_peak.load(Ordering::Relaxed);
        stats.memory_outbox_duplicate_schedule_coalesced_count = outbox
            .duplicate_schedule_coalesced_count
            .load(Ordering::Relaxed);
        stats.memory_outbox_task_failure_count = outbox.task_failure_count.load(Ordering::Relaxed);
        stats.memory_outbox_shard_requeue_count =
            outbox.shard_requeue_count.load(Ordering::Relaxed);
        Some(stats)
    }

    pub(crate) fn worker_debug_dump(&self, worker_name: &str) -> Option<WorkerDebugDump> {
        let admission = self.admission.snapshot();
        let entry = self.workers.get(worker_name)?;
        let pool = entry.pools.get(&entry.current_generation)?;
        let mut dump = pool.debug_dump();
        dump.memory_scheduler.max_queued_requests_per_worker =
            self.config.max_queued_requests_per_worker;
        dump.memory_scheduler.max_global_queued_bytes = self.config.max_global_queued_bytes;
        dump.memory_scheduler
            .runtime_ready_work_budget_exhausted_count =
            self.stats.ready_work_budget_exhausted_count;
        dump.memory_scheduler.runtime_max_ready_work_batch_size =
            self.stats.max_ready_work_batch_size;
        dump.memory_scheduler.global_isolate_budget = self.config.max_global_isolates;
        dump.memory_scheduler.global_isolates_total = admission.regular + admission.rescue;
        dump.memory_scheduler.global_isolates_starting = admission.starting;
        dump.memory_scheduler.global_internal_rescue_isolates = admission.rescue;
        dump.memory_scheduler.global_isolate_slots_available = self
            .config
            .max_global_isolates
            .saturating_sub(admission.regular);
        dump.memory_scheduler.scale_up_waiting_pools = self.scale_up_request_members.len();
        dump.memory_scheduler.scale_up_budget_denied_count =
            self.stats.scale_up_budget_denied_count;
        dump.memory_outbox.pending_scheduled_shards = self.pending_memory_outbox_shards.len();
        dump.memory_outbox.claim_batch_count = self.stats.memory_outbox_claim_batch_count;
        dump.memory_outbox.claim_row_count = self.stats.memory_outbox_claim_row_count;
        dump.memory_outbox.saturated_batch_count = self.stats.memory_outbox_saturated_batch_count;
        dump.memory_outbox.delivery_success_count = self.stats.memory_outbox_delivery_success_count;
        dump.memory_outbox.delivery_retry_count = self.stats.memory_outbox_delivery_retry_count;
        dump.memory_outbox.terminal_drop_count = self.stats.memory_outbox_terminal_drop_count;
        dump.memory_outbox.ack_failure_count = self.stats.memory_outbox_ack_failure_count;
        dump.memory_outbox.channel_full_count = self.stats.memory_outbox_channel_full_count;
        dump.memory_outbox.reschedule_count = self.stats.memory_outbox_reschedule_count;
        let outbox = &self.admission.outbox_stats;
        dump.memory_outbox.worker_pending_shards = outbox.pending_shards.load(Ordering::Relaxed);
        dump.memory_outbox.worker_in_flight_shards =
            outbox.in_flight_shards.load(Ordering::Relaxed);
        dump.memory_outbox.worker_parallelism_limit =
            outbox.parallelism_limit.load(Ordering::Relaxed);
        dump.memory_outbox.worker_parallelism_peak =
            outbox.parallelism_peak.load(Ordering::Relaxed);
        dump.memory_outbox.duplicate_schedule_coalesced_count = outbox
            .duplicate_schedule_coalesced_count
            .load(Ordering::Relaxed);
        dump.memory_outbox.task_failure_count = outbox.task_failure_count.load(Ordering::Relaxed);
        dump.memory_outbox.shard_requeue_count = outbox.shard_requeue_count.load(Ordering::Relaxed);
        Some(dump)
    }
}
