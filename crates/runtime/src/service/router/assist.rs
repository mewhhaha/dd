use super::*;
use std::future::poll_fn;
use std::sync::atomic::AtomicU8;
use std::task::Poll;

const HINT_DISPATCH: u8 = 1 << 0;
const HINT_FINISH: u8 = 1 << 1;

pub(super) struct SchedulerState {
    pub(super) worker_name: Arc<str>,
    pub(super) manager: WorkerManager,
    pub(super) local_reply: Option<LocalDirectReply>,
    pub(super) receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) internal_receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) cancellation_receiver: mpsc::UnboundedReceiver<RuntimeCommand>,
    pub(super) event_rx: RuntimeEventReceiver,
    pub(super) published_idle: Option<Option<IdleCandidate>>,
    pub(super) poll_cursor: u8,
}

impl SchedulerState {
    pub(super) fn publish_idle(&mut self) {
        let candidate = self.manager.oldest_idle_isolate();
        if self.published_idle.as_ref() != Some(&candidate) {
            self.manager
                .admission
                .publish_idle_isolate(&self.worker_name, candidate.clone());
            self.published_idle = Some(candidate);
        }
    }

    pub(super) fn mailboxes_empty(&self) -> bool {
        self.receiver.is_empty()
            && self.internal_receiver.is_empty()
            && self.cancellation_receiver.is_empty()
            && self.event_rx.is_empty()
    }

    fn mailboxes_quiet(&self) -> bool {
        self.mailboxes_empty()
            && self.manager.staged_deployment.is_none()
            && self.manager.runtime_batch_depth == 0
    }

    // The scheduler recovered its manager (or a second concurrent direct
    // request arrived) before any ordinary turn can observe, cancel or retire
    // this invocation.
    pub(super) fn restore_direct_reply(&mut self) {
        let Some(reply) = self.local_reply.take() else {
            return;
        };
        let manager = &mut self.manager;
        let pool = manager
            .workers
            .get_mut(reply.worker.as_ref())
            .and_then(|worker| worker.pools.get_mut(&reply.generation))
            .expect("parked direct reply retains its originating pool");
        let isolate = pool
            .isolates
            .iter_mut()
            .find(|isolate| isolate.id == reply.isolate)
            .expect("parked direct reply retains its originating isolate");
        reply.register(
            &mut isolate.pending_replies,
            &mut manager.stream_registrations,
            manager.config.max_response_body_bytes,
        );
        tracing::trace!(target: "dd_direct_admission", "gave direct reply back to worker scheduler");
    }

    fn compute_hints(&self) -> u8 {
        if !self.mailboxes_quiet() {
            return 0;
        }
        let worker = self.worker_name.as_ref();
        let Some(entry) = self.manager.workers.get(worker) else {
            return 0;
        };
        if entry.pools.len() != 1 {
            return 0;
        }
        let Some(pool) = entry.pools.get(&entry.current_generation) else {
            return 0;
        };
        if !pool.queue.is_empty()
            || pool.retired_at.is_some()
            || pool.expires_at_ms.is_some()
            || pool.internal_trace.is_some()
            || matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
        {
            return 0;
        }
        let max_inflight = if pool.strict_request_isolation {
            1
        } else {
            self.manager.config.max_inflight_per_isolate
        };
        let dispatch_allowed = worker.trim() == worker
            && !self.manager.pre_canceled.contains_key(worker)
            && !self
                .manager
                .config
                .queue_warn_thresholds
                .first()
                .is_some_and(|&n| n <= 1);
        let mut hints = 0u8;
        for isolate in &pool.isolates {
            if dispatch_allowed
                && isolate.startup.is_ready()
                && !isolate.hibernated
                && !isolate.internal_rescue
                && isolate.total_inflight() < max_inflight
                && isolate.active_websocket_sessions == 0
                && isolate.total_wait_until() == 0
            {
                hints |= HINT_DISPATCH;
            }
            if isolate.inflight_count > 0 && isolate.pending_wait_until.is_empty() {
                hints |= HINT_FINISH;
            }
            if hints == (HINT_DISPATCH | HINT_FINISH) {
                break;
            }
        }
        hints
    }

    fn select_direct_isolate(&self, target: &InvocationTarget) -> Option<usize> {
        if !self.mailboxes_quiet() {
            return None;
        }
        let worker = target.worker_name();
        if worker.trim() != worker
            || self.manager.pre_canceled.contains_key(worker)
            || self
                .manager
                .config
                .queue_warn_thresholds
                .first()
                .is_some_and(|&n| n <= 1)
            || tracing::enabled!(target: "runtime::service::dispatch::pool", Level::DEBUG)
            || tracing::enabled!(Level::DEBUG)
        {
            return None;
        }
        let entry = self.manager.workers.get(worker)?;
        if entry.pools.len() != 1 {
            return None;
        }
        let pool = entry.pools.get(&entry.current_generation)?;
        if !target.permits(pool)
            || !pool.queue.is_empty()
            || pool.retired_at.is_some()
            || pool.expires_at_ms.is_some()
            || pool.internal_trace.is_some()
            || matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
        {
            return None;
        }
        let max_inflight = if pool.strict_request_isolation {
            1
        } else {
            self.manager.config.max_inflight_per_isolate
        };
        pool.isolates
            .iter()
            .enumerate()
            .filter(|(_, isolate)| {
                isolate.startup.is_ready()
                    && !isolate.hibernated
                    && !isolate.internal_rescue
                    && isolate.total_inflight() < max_inflight
                    && isolate.active_websocket_sessions == 0
                    && isolate.total_wait_until() == 0
            })
            .min_by_key(|(_, isolate)| isolate.total_inflight())
            .map(|(idx, _)| idx)
    }

    // Called with this manager parked and `isolate_idx` validated.
    // A mailbox reservation can fail before any dispatch state is installed.
    #[allow(clippy::result_large_err)]
    fn try_start_direct(
        &mut self,
        worker: &str,
        isolate_idx: usize,
        invoke: AdmittedStream,
    ) -> std::result::Result<(), AdmittedStream> {
        let local_reply_present = self.local_reply.is_some();
        let needs_restore = {
            let entry = self.manager.workers.get(worker).expect("validated worker");
            let pool = entry
                .pools
                .get(&entry.current_generation)
                .expect("validated pool");
            let isolate = &pool.isolates[isolate_idx];
            if isolate.sender.capacity() == 0 {
                return Err(invoke);
            }
            let use_local_reply = !local_reply_present
                && pool.isolates.len() == 1
                && isolate.inflight_count == 0
                && isolate.pending_replies.is_empty();
            !use_local_reply && local_reply_present
        };
        if needs_restore {
            self.restore_direct_reply();
        }
        let has_local_reply = self.local_reply.is_some();
        let manager = &mut self.manager;
        let entry = manager.workers.get_mut(worker).expect("validated worker");
        let generation = entry.current_generation;
        let pool = entry.pools.get_mut(&generation).expect("validated pool");
        let use_local_reply = !has_local_reply
            && pool.isolates.len() == 1
            && pool.isolates[isolate_idx].inflight_count == 0
            && pool.isolates[isolate_idx].pending_replies.is_empty();
        let isolate = &mut pool.isolates[isolate_idx];
        // The manager owns the isolate producers. Checking an empty mailbox
        // under the parked manager lock lets a local isolate take the command
        // directly without reserving and immediately dropping a channel permit.
        let local = (use_local_reply && isolate.sender.capacity() == isolate.sender.max_capacity())
            .then(|| super::super::local_execution::available(worker, generation, isolate.id))
            .flatten();
        let permit = if local.is_none() {
            let Ok(permit) = isolate.sender.try_reserve() else {
                return Err(invoke);
            };
            Some(permit)
        } else {
            None
        };
        let AdmittedStream {
            runtime_request_id,
            request,
            ready,
        } = invoke;
        let dispatched_at = Instant::now();
        let completion_token = next_runtime_token_compact("done");
        let payload = IsolateExecutePayload {
            wasm_cancel: None,
            runtime_request_id: runtime_request_id.clone(),
            completion_token: completion_token.clone(),
            request_context: Some(pool.request_context.clone()),
            request,
            request_body: None,
            stream_response: true,
            memory_call: None,
            memory_route: None,
            dispatched_at,
            profile_memory_atomic: false,
            direct_reply: None,
        };
        if isolate.served_requests > 0 {
            pool.stats.reuse_count += 1;
        }
        isolate.served_requests += 1;
        isolate.inflight_count += 1;
        isolate.direct.set_accepting(false);
        let isolate_id = isolate.id;
        let reply = LocalDirectReply {
            generation,
            isolate: isolate_id,
            request: runtime_request_id,
            completion: completion_token,
            worker: Arc::clone(&pool.request_context.worker_name),
            dispatched_at,
            completion_meta: None,
            ready,
        };
        if let Some(local) = local {
            drop(permit);
            local.schedule(payload);
        } else {
            permit
                .expect("non-local direct start holds a mailbox permit")
                .send(IsolateCommand::Execute(Box::new(payload)));
        }
        if use_local_reply {
            pool.log_stats("dispatch");
            self.local_reply = Some(reply);
        } else {
            reply.register(
                &mut isolate.pending_replies,
                &mut manager.stream_registrations,
                manager.config.max_response_body_bytes,
            );
            pool.log_stats("dispatch");
        }
        Ok(())
    }
}

#[allow(clippy::large_enum_variant)]
pub(super) enum Turn {
    Command(RuntimeCommand),
    Event(RuntimeEvent),
    WasmDeadline,
    Tick,
    Stop,
}

/// The single-inflight reply stays with the parked manager while only the
/// direct dispatch and finish paths can observe it. Any scheduler turn or
/// concurrent direct request promotes it into normal registrations.
pub(super) struct LocalDirectReply {
    generation: u64,
    isolate: u64,
    request: crate::ops::CompactToken,
    completion: crate::ops::CompactToken,
    worker: Arc<str>,
    dispatched_at: Instant,
    completion_meta: Option<PendingReplyMeta>,
    ready: super::super::local_execution::StreamReplySender,
}

impl LocalDirectReply {
    fn register(
        self,
        pending_replies: &mut HashMap<String, PendingReply>,
        streams: &mut HashMap<String, StreamRegistration>,
        max_bytes: usize,
    ) {
        let request_id = self.request.to_string();
        let completion = self.completion.to_string();
        pending_replies.insert(
            request_id.clone(),
            PendingReply {
                wasm_cancel: None,
                completion_token: completion.clone(),
                canceled: false,
                memory_key: None,
                active_memory_lease: None,
                memory_outbox_shard: None,
                internal_origin: false,
                reply: InvocationReply::Stream,
                completion_meta: self.completion_meta,
                kind: PendingReplyKind::Stream,
                dispatched_at: self.dispatched_at,
            },
        );
        streams.insert(
            request_id,
            StreamRegistration {
                worker_name: self.worker.to_string(),
                completion_token: Some(completion),
                ready: Some(self.ready),
                body_sender: None,
                completion: None,
                pending_send: None,
                bytes_sent: 0,
                max_bytes,
            },
        );
    }

    fn complete(
        self,
        output: WorkerOutput,
        body: Bytes,
        body_permit: Option<crate::ops::ResponseBytePermit>,
        known_content_type: Option<&'static str>,
    ) -> CompletedStreamDelivery {
        CompletedStreamDelivery {
            unused_reply: None,
            ready: self.ready,
            output: WorkerStreamOutput {
                status: output.status,
                headers: output.headers,
                shared_headers: None,
                known_content_type,
                body: WorkerStreamBody::completed_admitted(body, body_permit),
            },
        }
    }
}

struct AdmittedStream {
    runtime_request_id: crate::ops::CompactToken,
    request: WorkerInvocation,
    ready: super::super::local_execution::StreamReplySender,
}

pub(in crate::service) struct IdleScheduler {
    hints: AtomicU8,
    state: StdMutex<Option<Box<SchedulerState>>>,
}

impl IdleScheduler {
    pub(super) fn new() -> Self {
        Self {
            hints: AtomicU8::new(0),
            state: StdMutex::new(None),
        }
    }

    #[inline]
    pub(super) fn can_dispatch_fast(&self) -> bool {
        (self.hints.load(Ordering::Acquire) & HINT_DISPATCH) != 0
    }

    #[inline]
    pub(in crate::service) fn can_finish_fast(&self) -> bool {
        (self.hints.load(Ordering::Acquire) & HINT_FINISH) != 0
    }

    pub(super) fn park(&self, state: Box<SchedulerState>) -> Parked<'_> {
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        let hints = state.compute_hints();
        assert!(slot.replace(state).is_none());
        self.hints.store(hints, Ordering::Release);
        Parked {
            scheduler: self,
            taken: AtomicBool::new(false),
        }
    }

    /// Dispatches a bodyless GET/HEAD public stream directly to a ready isolate
    /// without constructing a `RuntimeCommand` enum or boxing the command.
    #[allow(clippy::result_large_err)]
    pub(super) fn try_dispatch_direct_parts(
        &self,
        target: InvocationTarget,
        runtime_request_id: crate::ops::CompactToken,
        request: WorkerInvocation,
        ready: local_execution::StreamReplySender,
    ) -> std::result::Result<
        (),
        (
            InvocationTarget,
            crate::ops::CompactToken,
            WorkerInvocation,
            local_execution::StreamReplySender,
        ),
    > {
        if !self.can_dispatch_fast() || !super::direct::is_direct_eligible_request(&request) {
            return Err((target, runtime_request_id, request, ready));
        }
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        let Some(worker) = slot.as_mut() else {
            return Err((target, runtime_request_id, request, ready));
        };
        if request.body.len() > worker.manager.config.max_request_body_bytes {
            return Err((target, runtime_request_id, request, ready));
        }
        let Some(isolate_idx) = worker.select_direct_isolate(&target) else {
            self.hints.store(worker.compute_hints(), Ordering::Release);
            return Err((target, runtime_request_id, request, ready));
        };
        let invoke = AdmittedStream {
            runtime_request_id,
            request,
            ready,
        };
        match worker.try_start_direct(target.worker_name(), isolate_idx, invoke) {
            Ok(()) => {
                worker.publish_idle();
                self.hints.store(worker.compute_hints(), Ordering::Release);
                tracing::trace!(target: "dd_direct_admission", worker_name = target.worker_name(), "dispatched without a queue");
                Ok(())
            }
            Err(unsent) => {
                self.hints.store(worker.compute_hints(), Ordering::Release);
                Err((
                    target,
                    unsent.runtime_request_id,
                    unsent.request,
                    unsent.ready,
                ))
            }
        }
    }

    /// Dispatches a bodyless GET/HEAD InvokeStream directly to a ready isolate
    /// without reserving/dropping queue admission or boxing the command.
    #[allow(clippy::result_large_err)]
    pub(super) fn try_dispatch_direct(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<(), RuntimeCommand> {
        if !self.can_dispatch_fast() {
            return Err(command);
        }
        let RuntimeCommand::InvokeStream {
            target,
            request: http,
            request_body: None,
            ..
        } = &command
        else {
            return Err(command);
        };
        if !super::direct::is_direct_eligible_request(http) {
            return Err(command);
        }
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        let Some(worker) = slot.as_mut() else {
            return Err(command);
        };
        if http.body.len() > worker.manager.config.max_request_body_bytes {
            return Err(command);
        }
        let Some(isolate_idx) = worker.select_direct_isolate(target) else {
            self.hints.store(worker.compute_hints(), Ordering::Release);
            return Err(command);
        };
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
        let invoke = AdmittedStream {
            runtime_request_id,
            request,
            ready,
        };
        match worker.try_start_direct(target.worker_name(), isolate_idx, invoke) {
            Ok(()) => {
                worker.publish_idle();
                self.hints.store(worker.compute_hints(), Ordering::Release);
                tracing::trace!(target: "dd_direct_admission", worker_name = target.worker_name(), "dispatched without a queue");
                Ok(())
            }
            Err(unsent) => {
                self.hints.store(worker.compute_hints(), Ordering::Release);
                Err(RuntimeCommand::InvokeStream {
                    target,
                    runtime_request_id: unsent.runtime_request_id,
                    request: unsent.request,
                    request_body: None,
                    ready: unsent.ready,
                })
            }
        }
    }

    #[allow(clippy::result_large_err)]
    pub(in crate::service) fn try_finish(
        &self,
        event: RuntimeEvent,
    ) -> std::result::Result<(), RuntimeEvent> {
        if !self.can_finish_fast()
            || tracing::enabled!(Level::DEBUG)
            || tracing::enabled!(target: "runtime::service::dispatch::completion", Level::DEBUG)
        {
            return Err(event);
        }
        let RuntimeEvent::RequestFinished {
            worker_name,
            generation,
            isolate_id,
            request_id,
            completion_token,
            finished_at,
            wait_until_count: 0,
            completed_stream_body: Some(_),
            body_permit: _,
            known_content_type: _,
            result: Ok(_),
        } = &event
        else {
            return Err(event);
        };
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        let Some(state) = slot.as_mut() else {
            return Err(event);
        };
        if !state.mailboxes_quiet() {
            self.hints.store(0, Ordering::Release);
            return Err(event);
        }
        let Some(entry) = state.manager.workers.get_mut(worker_name.as_ref()) else {
            return Err(event);
        };
        if entry.current_generation != *generation || entry.pools.len() != 1 {
            return Err(event);
        }
        let Some(pool) = entry.pools.get_mut(generation) else {
            return Err(event);
        };
        if pool.retired_at.is_some() || !pool.queue.is_empty() || pool.internal_trace.is_some() {
            return Err(event);
        }
        let Some(isolate_idx) = pool
            .isolates
            .iter()
            .position(|isolate| isolate.id == *isolate_id)
        else {
            return Err(event);
        };
        let isolate = &mut pool.isolates[isolate_idx];
        if isolate.inflight_count == 0 || !isolate.pending_wait_until.is_empty() {
            return Err(event);
        }
        let matches_local = state.local_reply.as_ref().is_some_and(|reply| {
            reply.generation == *generation
                && reply.isolate == *isolate_id
                && &reply.request == request_id
                && &reply.completion == completion_token
                && reply.worker.as_ref() == worker_name.as_ref()
        });
        if matches_local {
            let reply = state.local_reply.as_ref().expect("checked local reply");
            if finished_at.saturating_duration_since(reply.dispatched_at)
                >= state.manager.config.request_wall_timeout
            {
                return Err(event);
            }
            isolate.inflight_count -= 1;
            if isolate.inflight_count == 0 {
                isolate.last_used_at = *finished_at;
            }
            pool.log_stats("complete");
            let RuntimeEvent::RequestFinished {
                worker_name,
                request_id,
                finished_at,
                completed_stream_body,
                body_permit,
                known_content_type,
                result,
                ..
            } = event
            else {
                unreachable!()
            };
            let reply = state.local_reply.take().expect("checked local reply");
            let delivery = reply.complete(
                result.expect("checked successful direct reply"),
                completed_stream_body.expect("checked completed direct reply body"),
                body_permit,
                known_content_type,
            );
            state.manager.clear_revalidation_for_request(&request_id);
            state.publish_idle();
            state.manager.sync_direct_pool(&worker_name);
            self.hints.store(state.compute_hints(), Ordering::Release);
            drop(slot);
            tracing::trace!(target: "dd_direct_admission", worker_name = %worker_name, "completed without dispatching a pool");
            if delivery.deliver_local_sync() {
                super::super::local_execution::mark_delivered(finished_at);
            }
            return Ok(());
        }
        let Some(pending) = isolate.pending_replies.get(request_id.as_str()) else {
            return Err(event);
        };
        let Some(stream) = state.manager.stream_registrations.get(request_id.as_str()) else {
            return Err(event);
        };
        if finished_at.saturating_duration_since(pending.dispatched_at)
            >= state.manager.config.request_wall_timeout
            || pending.canceled
            || pending.internal_origin
            || !matches!(pending.kind, PendingReplyKind::Stream)
            || &pending.completion_token != completion_token
            || pending.active_memory_lease.is_some()
            || pending.memory_outbox_shard.is_some()
            || stream.worker_name.as_str() != worker_name.as_ref()
            || stream.completion_token.as_deref() != Some(completion_token.as_str())
            || stream.ready.is_none()
            || stream.pending_send.is_some()
            || stream.body_sender.is_some()
            || stream.completion.is_some()
        {
            return Err(event);
        }
        isolate.inflight_count -= 1;
        if isolate.inflight_count == 0 {
            isolate.last_used_at = *finished_at;
        }
        isolate.pending_replies.remove(request_id.as_str());
        pool.log_stats("complete");
        let RuntimeEvent::RequestFinished {
            worker_name,
            request_id,
            completion_token,
            finished_at,
            completed_stream_body,
            body_permit,
            known_content_type,
            result,
            ..
        } = event
        else {
            unreachable!()
        };
        let delivery = state.manager.complete_stream_registration(
            &worker_name,
            &request_id,
            &completion_token,
            result,
            completed_stream_body,
            body_permit,
            known_content_type,
        );
        state.manager.clear_revalidation_for_request(&request_id);
        state.publish_idle();
        state.manager.sync_direct_pool(&worker_name);
        self.hints.store(state.compute_hints(), Ordering::Release);
        drop(slot);
        tracing::trace!(target: "dd_direct_admission", worker_name = %worker_name, "completed without dispatching a pool");
        if let Some(delivery) = delivery
            && delivery.deliver_local_sync()
        {
            super::super::local_execution::mark_delivered(finished_at);
        }
        Ok(())
    }
}

pub(super) struct Parked<'a> {
    scheduler: &'a IdleScheduler,
    taken: AtomicBool,
}

impl Parked<'_> {
    pub(super) fn take(&self) -> Box<SchedulerState> {
        let mut slot = self
            .scheduler
            .state
            .lock()
            .expect("scheduler lock poisoned");
        self.scheduler.hints.store(0, Ordering::Release);
        self.taken.store(true, Ordering::Relaxed);
        slot.take().expect("parked scheduler")
    }

    pub(super) async fn recv_any(&self) -> Option<(Turn, Box<SchedulerState>)> {
        poll_fn(|cx| {
            let mut slot = self
                .scheduler
                .state
                .lock()
                .expect("scheduler lock poisoned");
            let state = slot.as_mut().expect("parked scheduler");
            let mut all_closed = match state.cancellation_receiver.poll_recv(cx) {
                Poll::Ready(Some(command)) => {
                    self.scheduler.hints.store(0, Ordering::Release);
                    self.taken.store(true, Ordering::Relaxed);
                    return Poll::Ready(Some((
                        Turn::Command(command),
                        slot.take().expect("parked scheduler"),
                    )));
                }
                Poll::Ready(None) => true,
                Poll::Pending => false,
            };
            let start = state.poll_cursor;
            state.poll_cursor = (start + 1) % 3;
            for offset in 0..3 {
                let polled = match (start + offset) % 3 {
                    0 => state
                        .internal_receiver
                        .poll_recv(cx)
                        .map(|c| c.map(Turn::Command)),
                    1 => state.event_rx.poll_recv(cx).map(|e| e.map(Turn::Event)),
                    _ => state.receiver.poll_recv(cx).map(|c| c.map(Turn::Command)),
                };
                match polled {
                    Poll::Ready(Some(turn)) => {
                        self.scheduler.hints.store(0, Ordering::Release);
                        self.taken.store(true, Ordering::Relaxed);
                        return Poll::Ready(Some((turn, slot.take().expect("parked scheduler"))));
                    }
                    Poll::Ready(None) => {}
                    Poll::Pending => {
                        all_closed = false;
                    }
                }
            }
            if all_closed {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        if !*self.taken.get_mut() {
            // An aborted scheduler future must release the parked manager and route references.
            let mut slot = self
                .scheduler
                .state
                .lock()
                .expect("scheduler lock poisoned");
            self.scheduler.hints.store(0, Ordering::Release);
            let state = slot.take();
            drop(slot);
            drop(state);
        }
    }
}
