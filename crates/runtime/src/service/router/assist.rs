use super::*;
use std::future::poll_fn;
use std::task::Poll;

pub(super) struct SchedulerState {
    pub(super) manager: WorkerManager,
    pub(super) offered: bool,
    pub(super) ticket: Option<AdmittedTicket>,
    pub(super) receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) internal_receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) cancellation_receiver: mpsc::UnboundedReceiver<RuntimeCommand>,
    pub(super) event_rx: RuntimeEventReceiver,
    pub(super) published_idle: Option<Option<IdleCandidate>>,
}

impl SchedulerState {
    pub(super) fn publish_idle(&mut self, worker: &str) {
        let candidate = self.manager.oldest_idle_isolate();
        if self.published_idle.as_ref() != Some(&candidate) {
            self.manager
                .admission
                .publish_idle_isolate(worker, candidate.clone());
            self.published_idle = Some(candidate);
        }
    }

    // The scheduler recovered its manager before any ordinary turn can
    // observe, cancel or retire this invocation.
    pub(super) fn restore_direct_reply(&mut self) {
        let Some(ticket) = &mut self.ticket else {
            return;
        };
        let Some(reply) = ticket.local_reply.take() else {
            return;
        };
        let manager = &mut self.manager;
        let pool = manager
            .workers
            .get_mut(reply.worker.as_ref())
            .and_then(|worker| worker.pools.get_mut(&ticket.generation))
            .expect("parked direct reply retains its originating pool");
        let isolate = pool
            .isolates
            .iter_mut()
            .find(|isolate| isolate.id == ticket.isolate)
            .expect("parked direct reply retains its originating isolate");
        reply.register(
            &ticket.request,
            &ticket.completion,
            &mut isolate.pending_replies,
            &mut manager.stream_registrations,
            manager.config.max_response_body_bytes,
        );
        tracing::trace!(target: "dd_direct_admission", "gave direct reply back to worker scheduler");
    }

    fn eligible(&self, target: &InvocationTarget) -> bool {
        if !self.receiver.is_empty()
            || !self.internal_receiver.is_empty()
            || !self.cancellation_receiver.is_empty()
            || !self.event_rx.is_empty()
            || self.manager.staged_deployment.is_some()
            || self.manager.runtime_batch_depth != 0
        {
            return false;
        }
        let Some(entry) = self.manager.workers.get(target.worker_name()) else {
            return false;
        };
        let Some(pool) = entry.pools.get(&entry.current_generation) else {
            return false;
        };
        let [isolate] = pool.isolates.as_slice() else {
            return false;
        };
        target.permits(pool)
            && entry.pools.len() == 1
            && pool.queue.is_empty()
            && pool.retired_at.is_none()
            && pool.expires_at_ms.is_none()
            && !matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
            && isolate.startup.is_ready()
            && !isolate.hibernated
            && !isolate.internal_rescue
            && isolate.inflight_count == 0
            && isolate.active_websocket_sessions == 0
            && isolate.pending_replies.is_empty()
            && isolate.pending_wait_until.is_empty()
    }

    // Called with this manager parked and the unique live isolate validated.
    // A mailbox reservation can fail before any dispatch state is installed.
    #[allow(clippy::result_large_err)]
    fn try_start_direct(
        &mut self,
        worker: &str,
        invoke: AdmittedStream,
        keep_local_reply: bool,
    ) -> std::result::Result<AdmittedTicket, AdmittedStream> {
        let manager = &mut self.manager;
        if worker.trim() != worker
            || manager.pre_canceled.contains_key(worker)
            || manager
                .config
                .queue_warn_thresholds
                .first()
                .is_some_and(|&n| n <= 1)
            || tracing::enabled!(target: "runtime::service::dispatch::pool", Level::DEBUG)
        {
            return Err(invoke);
        }
        let entry = manager.workers.get_mut(worker).expect("validated worker");
        let generation = entry.current_generation;
        let pool = entry.pools.get_mut(&generation).expect("validated pool");
        if pool.internal_trace.is_some() {
            return Err(invoke);
        }
        let isolate = &mut pool.isolates[0];
        // The manager owns the isolate producers. Checking an empty mailbox
        // under the parked manager lock lets a local isolate take the command
        // directly without reserving and immediately dropping a channel permit.
        let local = (keep_local_reply
            && isolate.sender.capacity() == isolate.sender.max_capacity())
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
            admission,
            runtime_request_id,
            request,
            ready,
        } = invoke;
        let dispatched_at = Instant::now();
        let completion_token = next_runtime_token_compact("done");
        let completion_meta = tracing::enabled!(Level::DEBUG).then(|| PendingReplyMeta {
            method: request.method.clone(),
            url: request.url.clone(),
            traceparent: None,
            user_request_id: request.request_id.clone(),
        });
        let payload = IsolateExecutePayload {
            wasm_cancel: None,
            runtime_request_id: runtime_request_id.clone(),
            completion_token: completion_token.clone(),
            request_context: pool.request_context.clone(),
            request,
            request_body: None,
            stream_response: true,
            memory_call: None,
            memory_route: None,
            dispatched_at,
            profile_memory_atomic: false,
        };
        if isolate.served_requests > 0 {
            pool.stats.reuse_count += 1;
        }
        isolate.served_requests += 1;
        isolate.inflight_count += 1;
        let reply = DirectStreamReply {
            worker: Arc::clone(&pool.request_context.worker_name),
            dispatched_at,
            completion_meta,
            ready,
        };
        let local_reply = if keep_local_reply {
            Some(reply)
        } else {
            reply.register(
                &runtime_request_id,
                &completion_token,
                &mut isolate.pending_replies,
                &mut manager.stream_registrations,
                manager.config.max_response_body_bytes,
            );
            None
        };
        let ticket = AdmittedTicket {
            generation,
            isolate: isolate.id,
            request: runtime_request_id,
            completion: completion_token,
            direct: true,
            local_reply,
        };
        drop(admission);
        if let Some(local) = local {
            drop(permit);
            local.schedule(payload);
        } else {
            permit
                .expect("non-local direct start holds a mailbox permit")
                .send(IsolateCommand::Execute(Box::new(payload)));
        }
        pool.log_stats("dispatch");
        Ok(ticket)
    }
}

#[allow(clippy::large_enum_variant)]
pub(super) enum Turn {
    Command(RuntimeCommand),
    Event(RuntimeEvent),
    WasmDeadline,
    Capacity,
    Reclaim,
    Tick,
    Stop,
}

pub(super) enum Mailbox {
    Request,
    Internal,
    Cancellation,
    Event,
}

// A parked scheduler lends its *only* manager and mailboxes. No state about a
// request, route generation or a completion ever has to be reconciled later.
pub(super) struct AdmittedTicket {
    generation: u64,
    isolate: u64,
    request: crate::ops::CompactToken,
    completion: crate::ops::CompactToken,
    direct: bool,
    local_reply: Option<DirectStreamReply>,
}

/// The reply stays with the parked manager while only the direct dispatch and
/// finish paths can observe it. Any scheduler turn restores normal registrations.
struct DirectStreamReply {
    worker: Arc<str>,
    dispatched_at: Instant,
    completion_meta: Option<PendingReplyMeta>,
    ready: super::super::local_execution::StreamReplySender,
}

impl DirectStreamReply {
    fn register(
        self,
        request_id: &str,
        completion: &str,
        pending_replies: &mut HashMap<String, PendingReply>,
        streams: &mut HashMap<String, StreamRegistration>,
        max_bytes: usize,
    ) {
        pending_replies.insert(
            request_id.to_string(),
            PendingReply {
                wasm_cancel: None,
                completion_token: completion.to_string(),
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
            request_id.to_string(),
            StreamRegistration {
                worker_name: self.worker.to_string(),
                completion_token: Some(completion.to_string()),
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
        body_permit: Option<tokio::sync::OwnedSemaphorePermit>,
        known_content_type: Option<&'static str>,
    ) -> CompletedStreamDelivery {
        CompletedStreamDelivery {
            unused_reply: None,
            ready: self.ready,
            output: WorkerStreamOutput {
                status: output.status,
                headers: output.headers,
                known_content_type,
                body: WorkerStreamBody::completed_admitted(body, body_permit),
            },
        }
    }
}

struct AdmittedStream {
    admission: Option<QueueAdmission>,
    runtime_request_id: crate::ops::CompactToken,
    request: WorkerInvocation,
    ready: super::super::local_execution::StreamReplySender,
}

pub(in crate::service) struct IdleScheduler {
    pub(super) terminal: bool,
    direct: bool,
    local_reply: bool,
    state: StdMutex<Option<Box<SchedulerState>>>,
}

impl IdleScheduler {
    pub(super) fn new() -> Self {
        Self {
            state: StdMutex::new(None),
            terminal: std::env::var("DD_IDLE_MANAGER_FINISH").as_deref() == Ok("1"),
            direct: std::env::var("DD_IDLE_MANAGER_DIRECT").as_deref() == Ok("1"),
            local_reply: std::env::var("DD_IDLE_MANAGER_LOCAL_REPLY").as_deref() == Ok("1"),
        }
    }

    pub(super) fn park(&self, mut state: Box<SchedulerState>) -> Parked<'_> {
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        state.offered = true;
        assert!(slot.replace(state).is_none());
        Parked(self)
    }

    /// Dispatches a bodyless GET/HEAD public stream directly to an idle local
    /// isolate without constructing a `RuntimeCommand` enum or boxing the command.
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
        if !self.direct
            || !matches!(request.method.as_str(), "GET" | "HEAD")
            || !request.body.is_empty()
        {
            return Err((target, runtime_request_id, request, ready));
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return Err((target, runtime_request_id, request, ready));
        };
        let Some(worker) = slot.as_mut() else {
            return Err((target, runtime_request_id, request, ready));
        };
        if !worker.offered || !worker.eligible(&target) {
            return Err((target, runtime_request_id, request, ready));
        }
        let invoke = AdmittedStream {
            admission: None,
            runtime_request_id,
            request,
            ready,
        };
        match worker.try_start_direct(
            target.worker_name(),
            invoke,
            self.terminal && self.local_reply,
        ) {
            Ok(ticket) => {
                worker.offered = false;
                if self.terminal {
                    worker.ticket = Some(ticket);
                }
                worker.publish_idle(target.worker_name());
                tracing::trace!(target: "dd_direct_admission", worker_name = target.worker_name(), "dispatched without a queue");
                Ok(())
            }
            Err(unsent) => Err((
                target,
                unsent.runtime_request_id,
                unsent.request,
                unsent.ready,
            )),
        }
    }

    /// Dispatches a bodyless GET/HEAD InvokeStream directly to an idle local
    /// isolate without reserving/dropping queue admission or boxing the command.
    #[allow(clippy::result_large_err)]
    pub(super) fn try_dispatch_direct(
        &self,
        command: RuntimeCommand,
    ) -> std::result::Result<(), RuntimeCommand> {
        if !self.direct {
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
        if !matches!(http.method.as_str(), "GET" | "HEAD") || !http.body.is_empty() {
            return Err(command);
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return Err(command);
        };
        let Some(worker) = slot.as_mut() else {
            return Err(command);
        };
        if !worker.offered || !worker.eligible(target) {
            return Err(command);
        }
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
            admission: None,
            runtime_request_id,
            request,
            ready,
        };
        match worker.try_start_direct(
            target.worker_name(),
            invoke,
            self.terminal && self.local_reply,
        ) {
            Ok(ticket) => {
                worker.offered = false;
                if self.terminal {
                    worker.ticket = Some(ticket);
                }
                worker.publish_idle(target.worker_name());
                tracing::trace!(target: "dd_direct_admission", worker_name = target.worker_name(), "dispatched without a queue");
                Ok(())
            }
            Err(unsent) => Err(RuntimeCommand::InvokeStream {
                target,
                runtime_request_id: unsent.runtime_request_id,
                request: unsent.request,
                request_body: None,
                ready: unsent.ready,
            }),
        }
    }

    #[allow(clippy::result_large_err)]
    pub(super) fn try_dispatch(
        &self,
        command: RuntimeCommand,
        event_tx: &RuntimeEventSender,
    ) -> std::result::Result<(), RuntimeCommand> {
        let RuntimeCommand::Admitted {
            command: request, ..
        } = &command
        else {
            return Err(command);
        };
        let RuntimeCommand::InvokeStream {
            target,
            request: http,
            request_body: None,
            ..
        } = request.as_ref()
        else {
            return Err(command);
        };
        if !matches!(http.method.as_str(), "GET" | "HEAD") || !http.body.is_empty() {
            return Err(command);
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return Err(command);
        };
        let Some(worker) = slot.as_mut() else {
            return Err(command);
        };
        if !worker.offered || !worker.eligible(target) {
            return Err(command);
        }
        worker.offered = false;
        let RuntimeCommand::Admitted { command, admission } = command else {
            unreachable!()
        };
        let RuntimeCommand::InvokeStream {
            target,
            runtime_request_id,
            request,
            request_body: None,
            ready,
        } = *command
        else {
            unreachable!()
        };
        let invoke = AdmittedStream {
            admission: Some(admission),
            runtime_request_id,
            request,
            ready,
        };
        let invoke = if self.direct {
            match worker.try_start_direct(
                target.worker_name(),
                invoke,
                self.terminal && self.local_reply,
            ) {
                Ok(ticket) => {
                    if self.terminal {
                        worker.ticket = Some(ticket);
                    }
                    worker.publish_idle(target.worker_name());
                    tracing::trace!(target: "dd_direct_admission", worker_name = target.worker_name(), "dispatched without a queue");
                    return Ok(());
                }
                Err(unsent) => unsent,
            }
        } else {
            invoke
        };
        let AdmittedStream {
            admission,
            runtime_request_id,
            request,
            ready,
        } = invoke;
        let worker_name = target.worker_name().to_string();
        let tag = self.terminal.then(|| runtime_request_id.clone());
        let target_generation = target.generation();
        worker.manager.enqueue_stream_request(
            admission,
            target.into_worker_name(),
            target_generation,
            runtime_request_id.to_string(),
            request,
            None,
            ready,
            event_tx,
        );
        if let Some(request) = tag {
            worker.ticket = (|| {
                let entry = worker.manager.workers.get(&worker_name)?;
                let pool = entry.pools.get(&entry.current_generation)?;
                let [isolate] = pool.isolates.as_slice() else {
                    return None;
                };
                let pending = isolate.pending_replies.get(request.as_str())?;
                Some(AdmittedTicket {
                    generation: entry.current_generation,
                    isolate: isolate.id,
                    request,
                    completion: crate::ops::CompactToken::from(pending.completion_token.as_str()),
                    direct: false,
                    local_reply: None,
                })
            })();
        }
        worker.publish_idle(&worker_name);
        if tracing::enabled!(tracing::Level::TRACE) {
            tracing::trace!(target: "dd_scheduler_assist", worker_name, "caller dispatched admitted stream");
        }
        Ok(())
    }
    #[allow(clippy::result_large_err)]
    pub(in crate::service) fn try_finish(
        &self,
        event: RuntimeEvent,
        event_tx: &RuntimeEventSender,
    ) -> std::result::Result<(), RuntimeEvent> {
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
        let Ok(mut slot) = self.state.try_lock() else {
            return Err(event);
        };
        let Some(state) = slot.as_mut() else {
            return Err(event);
        };
        let Some(ticket) = &state.ticket else {
            return Err(event);
        };
        if ticket.generation != *generation
            || ticket.isolate != *isolate_id
            || &ticket.request != request_id
            || &ticket.completion != completion_token
            || !state.receiver.is_empty()
            || !state.internal_receiver.is_empty()
            || !state.cancellation_receiver.is_empty()
            || !state.event_rx.is_empty()
            || state.manager.staged_deployment.is_some()
            || state.manager.runtime_batch_depth != 0
        {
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
        let [isolate] = pool.isolates.as_mut_slice() else {
            return Err(event);
        };
        if pool.retired_at.is_some()
            || !pool.queue.is_empty()
            || pool.internal_trace.is_some()
            || isolate.id != *isolate_id
            || isolate.inflight_count != 1
            || !isolate.pending_wait_until.is_empty()
            || isolate.pending_replies.len() != usize::from(ticket.local_reply.is_none())
        {
            return Err(event);
        }
        let direct = ticket.direct
            && !tracing::enabled!(target: "runtime::service::dispatch::completion", Level::DEBUG);
        if let Some(reply) = &ticket.local_reply {
            if !direct
                || finished_at.saturating_duration_since(reply.dispatched_at)
                    >= state.manager.config.request_wall_timeout
                || reply.worker.as_ref() != worker_name.as_ref()
            {
                return Err(event);
            }
        } else {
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
        }
        let RuntimeEvent::RequestFinished {
            worker_name,
            generation,
            isolate_id,
            request_id,
            completion_token,
            finished_at,
            wait_until_count,
            completed_stream_body,
            body_permit,
            known_content_type,
            result,
        } = event
        else {
            unreachable!()
        };
        let ticket = state.ticket.take().expect("checked terminal ticket");
        if direct {
            isolate.inflight_count -= 1;
            isolate.last_used_at = finished_at;
            if ticket.local_reply.is_none() {
                isolate.pending_replies.remove(request_id.as_str());
            }
            pool.log_stats("complete");
            let delivery = if let Some(reply) = ticket.local_reply {
                Some(reply.complete(
                    result.expect("checked successful direct reply"),
                    completed_stream_body.expect("checked completed direct reply body"),
                    body_permit,
                    known_content_type,
                ))
            } else {
                state.manager.complete_stream_registration(
                    &worker_name,
                    &request_id,
                    &completion_token,
                    result,
                    completed_stream_body,
                    body_permit,
                    known_content_type,
                )
            };
            state.manager.clear_revalidation_for_request(&request_id);
            state.publish_idle(&worker_name);
            state.offered = true;
            drop(slot);
            tracing::trace!(target: "dd_direct_admission", worker_name = %worker_name, "completed without dispatching a pool");
            if let Some(delivery) = delivery
                && delivery.deliver_local_sync()
            {
                super::super::local_execution::mark_delivered(finished_at);
            }
            return Ok(());
        }
        let delivery = state.manager.finish_request(
            FinishRequest {
                worker_name: worker_name.as_ref().to_owned(),
                generation,
                isolate_id,
                request_id: request_id.to_string(),
                completion_token: completion_token.to_string(),
                finished_at,
                wait_until_count,
                completed_stream_body,
                body_permit,
                known_content_type,
                result,
            },
            event_tx,
        );
        state
            .manager
            .dispatch_pool(&worker_name, generation, event_tx);
        state.manager.cleanup_drained_generations_for(&worker_name);
        state.publish_idle(&worker_name);
        state.offered = true;
        drop(slot);
        if tracing::enabled!(tracing::Level::TRACE) {
            tracing::trace!(target:"dd_scheduler_assist", worker_name = %worker_name, "isolate completed admitted stream");
        }
        if let Some(delivery) = delivery {
            delivery.deliver();
        }
        Ok(())
    }
}

pub(super) struct Parked<'a>(&'a IdleScheduler);
impl Parked<'_> {
    pub(super) fn take(&self) -> Box<SchedulerState> {
        self.0
            .state
            .lock()
            .expect("scheduler lock poisoned")
            .take()
            .expect("parked scheduler")
    }

    pub(super) async fn recv(&self, which: Mailbox) -> Option<(Turn, Box<SchedulerState>)> {
        poll_fn(|cx| {
            let mut slot = self.0.state.lock().expect("scheduler lock poisoned");
            let state = slot.as_mut().expect("parked scheduler");
            let polled = match which {
                Mailbox::Request => state.receiver.poll_recv(cx).map(|c| c.map(Turn::Command)),
                Mailbox::Internal => state
                    .internal_receiver
                    .poll_recv(cx)
                    .map(|c| c.map(Turn::Command)),
                Mailbox::Cancellation => state
                    .cancellation_receiver
                    .poll_recv(cx)
                    .map(|c| c.map(Turn::Command)),
                Mailbox::Event => state.event_rx.poll_recv(cx).map(|e| e.map(Turn::Event)),
            };
            match polled {
                Poll::Ready(Some(turn)) => {
                    Poll::Ready(Some((turn, slot.take().expect("parked scheduler"))))
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        // An aborted scheduler future must release the parked manager and route references.
        let state = self.0.state.lock().expect("scheduler lock poisoned").take();
        drop(state);
    }
}
