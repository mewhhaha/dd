//! Response streams and cache revalidation.

use super::*;
use crate::service::dispatch::estimate_pending_invoke_bytes;

const RESPONSE_STREAM_CHANNEL_CAPACITY: usize = 16;

impl WorkerManager {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_direct_stream_start(
        &mut self,
        worker_name: &str,
        generation: u64,
        isolate_id: u64,
        request_id: &str,
        completion_token: &str,
        dispatched_at: Instant,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
        ready: super::super::local_execution::StreamReplySender,
        transfer: super::super::direct::DirectInflightTransfer,
    ) {
        let Some(pool) = self.get_pool_mut(worker_name, generation) else {
            let _ = ready.send(Err(PlatformError::internal(
                "worker generation retired before stream started",
            )));
            return;
        };
        let Some(isolate) = pool
            .isolates
            .iter_mut()
            .find(|isolate| isolate.id == isolate_id)
        else {
            let _ = ready.send(Err(PlatformError::internal("isolate is unavailable")));
            return;
        };
        isolate.inflight_count += 1;
        isolate.direct.set_accepting(false);
        isolate.pending_replies.insert(
            request_id.to_owned(),
            PendingReply {
                wasm_cancel: None,
                completion_token: completion_token.to_owned(),
                canceled: false,
                memory_key: None,
                active_memory_lease: None,
                memory_outbox_shard: None,
                internal_origin: false,
                reply: InvocationReply::Stream,
                completion_meta: None,
                kind: PendingReplyKind::Stream,
                dispatched_at,
            },
        );
        transfer.consume();
        self.stream_registrations.insert(
            request_id.to_owned(),
            StreamRegistration {
                worker_name: worker_name.to_owned(),
                completion_token: Some(completion_token.to_owned()),
                ready: Some(ready),
                body_sender: None,
                completion: None,
                pending_send: None,
                bytes_sent: 0,
                max_bytes: self.config.max_response_body_bytes,
            },
        );
        self.handle_response_start(
            worker_name,
            request_id,
            completion_token,
            status,
            headers,
            first_chunk,
        );
    }

    pub(crate) fn handle_response_start(
        &mut self,
        worker_name: &str,
        request_id: &str,
        completion_token: &str,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
    ) {
        let Some(registration) = self.stream_registrations.get_mut(request_id) else {
            return;
        };
        if registration.body_sender.is_some() || registration.worker_name != worker_name {
            return;
        }
        if registration.completion_token.as_deref() != Some(completion_token) {
            return;
        }
        let (sender, body) = mpsc::channel(RESPONSE_STREAM_CHANNEL_CAPACITY);
        if let Some(chunk) = first_chunk {
            // Pre-admitted bytes fit in the empty channel before headers are exposed.
            registration.bytes_sent = chunk.len();
            if sender.try_send(chunk).is_err() {
                return;
            }
        }
        let (completion, completed) = oneshot::channel();
        registration.body_sender = Some(sender);
        registration.completion = Some(completion);
        if let Some(ready) = registration.ready.take()
            && ready
                .send(Ok(WorkerStreamOutput {
                    status,
                    headers,
                    shared_headers: None,
                    known_content_type: None,
                    body: WorkerStreamBody::new(body, completed),
                }))
                .is_err()
        {
            self.fail_stream_registration(
                worker_name,
                request_id,
                PlatformError::runtime("request was aborted"),
            );
        }
    }

    pub(crate) fn handle_response_chunk(
        &mut self,
        worker_name: &str,
        request_id: &str,
        completion_token: &str,
        chunk: Bytes,
        event_tx: &RuntimeEventSender,
        reply: oneshot::Sender<Result<()>>,
    ) {
        let send = {
            let Some(registration) = self.stream_registrations.get_mut(request_id) else {
                let _ = reply.send(Err(PlatformError::internal(
                    "stream registration is unavailable",
                )));
                return;
            };
            if registration.worker_name != worker_name {
                let _ = reply.send(Err(PlatformError::internal(
                    "stream registration worker mismatch",
                )));
                return;
            }
            if registration.completion_token.as_deref() != Some(completion_token) {
                let _ = reply.send(Err(PlatformError::internal(
                    "stream registration completion token mismatch",
                )));
                return;
            }
            let next_bytes = registration.bytes_sent.saturating_add(chunk.len());
            if next_bytes > registration.max_bytes {
                Err(PlatformError::runtime(format!(
                    "response body exceeded max_response_body_bytes ({} bytes)",
                    registration.max_bytes
                )))
            } else {
                registration.bytes_sent = next_bytes;
                registration
                    .body_sender
                    .clone()
                    .ok_or_else(|| PlatformError::internal("response chunk arrived before headers"))
            }
        };

        let sender = match send {
            Ok(sender) => sender,
            Err(error) => {
                self.fail_stream_registration(worker_name, request_id, error.clone());
                self.cancel_invoke(worker_name.to_string(), request_id.to_string(), event_tx);
                let _ = reply.send(Err(error));
                return;
            }
        };

        match sender.try_send(chunk) {
            Ok(()) => {
                let _ = reply.send(Ok(()));
            }
            Err(mpsc::error::TrySendError::Full(chunk)) => {
                // The producer waits for this acknowledgment before emitting another chunk.
                let task = tokio::spawn(async move {
                    let result = sender
                        .send(chunk)
                        .await
                        .map_err(|_| PlatformError::internal("stream response receiver closed"));
                    let _ = reply.send(result);
                });
                self.stream_registrations
                    .get_mut(request_id)
                    .expect("validated stream registration must exist")
                    .pending_send = Some(task);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                let error = PlatformError::internal("stream response receiver closed");
                self.fail_stream_registration(worker_name, request_id, error.clone());
                self.cancel_invoke(worker_name.to_string(), request_id.to_string(), event_tx);
                let _ = reply.send(Err(error));
            }
        }
    }

    pub(crate) fn schedule_cache_revalidate(
        &mut self,
        worker_name: &str,
        generation: u64,
        request: CacheRevalidatePayload,
        event_tx: &RuntimeEventSender,
    ) {
        let Some(entry) = self.workers.get(worker_name) else {
            return;
        };
        if entry.current_generation != generation {
            return;
        }

        if request.cache_name.trim().is_empty()
            || request.method.trim().is_empty()
            || request.url.trim().is_empty()
        {
            warn!(
                worker = %worker_name,
                generation,
                "ignoring invalid cache revalidate payload"
            );
            return;
        }

        let method = request.method.trim().to_ascii_uppercase();
        if method != "GET" {
            return;
        }
        let revalidate_span = tracing::debug_span!(
            "runtime.cache.revalidate_schedule",
            worker.name = %worker_name,
            worker.generation = generation,
            cache.name = %request.cache_name,
            http.method = %method,
            http.url = %request.url
        );
        set_span_parent_from_traceparent(
            &revalidate_span,
            traceparent_from_headers(&request.headers),
        );
        let _revalidate_guard = revalidate_span.enter();

        let key = cache_revalidation_key(worker_name, generation, &request);
        if !self.revalidation_keys.insert(key.clone()) {
            tracing::debug!("skipping duplicate cache revalidation");
            return;
        }

        let runtime_request_id = Uuid::new_v4().to_string();
        let request_id = format!("cache-revalidate-{runtime_request_id}");
        let mut headers = request.headers.clone();
        if !headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("x-dd-cache-bypass-stale"))
        {
            headers.push(("x-dd-cache-bypass-stale".to_string(), "1".to_string()));
        }

        let invocation = WorkerInvocation {
            method,
            url: request.url,
            headers,
            body: Vec::new(),
            request_id,
        };
        let (reply, _receiver) = oneshot::channel::<Result<WorkerOutput>>();
        let warn_thresholds = self.config.queue_warn_thresholds.clone();
        let queued_bytes = estimate_pending_invoke_bytes(&invocation, false);
        let admission_error = self
            .workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&generation))
            .and_then(|pool| self.queue_admission_error(pool, false));
        if let Some(error) = admission_error {
            self.revalidation_keys.remove(&key);
            warn!(
                worker = %worker_name,
                generation,
                error = %error,
                "skipping cache revalidation because worker queue is overloaded"
            );
            return;
        }
        let queue_admission = match self.admission.reserve_queue(queued_bytes, false) {
            Ok(admission) => Some(admission),
            Err(error) => {
                self.revalidation_keys.remove(&key);
                warn!(error = %error, "cache revalidation queue is overloaded");
                return;
            }
        };
        if let Some(pool) = self.get_pool_mut(worker_name, generation) {
            pool.queue.push_back(PendingInvoke {
                queue_admission,
                runtime_request_id: runtime_request_id.clone(),
                request: invocation,
                request_body: None,
                memory_route: None,
                memory_call: None,
                target_isolate_id: None,
                internal_origin: false,
                reply: reply.into(),
                reply_kind: PendingReplyKind::Normal,
                enqueued_at: Instant::now(),
                queued_bytes,
            });
            pool.update_queue_warning(&warn_thresholds);
            self.account_queued_pending(queued_bytes);
            self.revalidation_requests.insert(runtime_request_id, key);
            self.dispatch_pool(worker_name, generation, event_tx);
            tracing::debug!("scheduled background cache revalidation");
        } else {
            self.revalidation_keys.remove(&key);
        }
    }

    pub(crate) fn clear_revalidation_for_request(&mut self, request_id: &str) {
        if let Some(key) = self.revalidation_requests.remove(request_id) {
            self.revalidation_keys.remove(&key);
        }
    }

    pub(crate) fn fail_stream_registration(
        &mut self,
        worker_name: &str,
        request_id: &str,
        error: PlatformError,
    ) {
        let Some(mut registration) = self.stream_registrations.remove(request_id) else {
            return;
        };
        if registration.worker_name != worker_name {
            self.stream_registrations
                .insert(request_id.to_string(), registration);
            return;
        }
        if let Some(ready) = registration.ready.take() {
            let _ = ready.send(Err(error));
            return;
        }
        if let Some(completion) = registration.completion.take() {
            let _ = completion.send(Err(error));
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn complete_stream_registration(
        &mut self,
        worker_name: &str,
        request_id: &str,
        completion_token: &str,
        result: Result<WorkerOutput>,
        completed_stream_body: Option<Bytes>,
        body_permit: Option<crate::ops::ResponseBytePermit>,
        known_content_type: Option<&'static str>,
    ) -> Option<CompletedStreamDelivery> {
        let mut registration = self.stream_registrations.remove(request_id)?;
        if registration.worker_name != worker_name {
            self.stream_registrations
                .insert(request_id.to_string(), registration);
            return None;
        }
        if registration.completion_token.as_deref() != Some(completion_token) {
            self.stream_registrations
                .insert(request_id.to_string(), registration);
            return None;
        }

        let completion_result = match result {
            Ok(output) if completed_stream_body.is_some() && registration.ready.is_some() => {
                if let (Some(body), Some(ready)) =
                    (completed_stream_body, registration.ready.take())
                {
                    return Some(CompletedStreamDelivery {
                        unused_reply: None,
                        ready,
                        output: WorkerStreamOutput {
                            status: output.status,
                            headers: output.headers,
                            shared_headers: None,
                            known_content_type,
                            body: WorkerStreamBody::completed_admitted(body, body_permit),
                        },
                    });
                }
                return None;
            }
            Ok(_) if registration.body_sender.is_some() => Ok(()),
            Ok(_) => Err(PlatformError::internal(format!(
                "worker {worker_name} completed streamed request {request_id} without response headers"
            ))),
            Err(error) => Err(error),
        };
        if let Some(ready) = registration.ready.take() {
            let error = completion_result
                .as_ref()
                .expect_err("unstarted stream must fail")
                .clone();
            let _ = ready.send(Err(error));
        }
        if let Some(completion) = registration.completion.take() {
            let _ = completion.send(completion_result);
        }
        None
    }

    pub(super) fn fail_all_streams_for_worker(&mut self, worker_name: &str, error: PlatformError) {
        let request_ids: Vec<String> = self
            .stream_registrations
            .iter()
            .filter(|(_, registration)| registration.worker_name == worker_name)
            .map(|(request_id, _)| request_id.clone())
            .collect();

        for request_id in request_ids {
            self.fail_stream_registration(worker_name, &request_id, error.clone());
        }
    }
}
