use super::*;

impl WorkerManager {
    pub(super) fn start_service_binding_fetch(&mut self, fetch: ServiceBindingFetchStart) {
        let ServiceBindingFetchStart {
            queue_admission,
            owner_worker,
            owner_generation,
            binding,
            target_worker,
            request,
            mut cancellation,
            reply,
        } = fetch;
        if cancellation.is_canceled() {
            let _ = reply.send(Err(PlatformError::runtime(
                "service binding request was aborted",
            )));
            return;
        }
        let allowed_target = self
            .workers
            .get(&owner_worker)
            .and_then(|entry| entry.pools.get(&owner_generation))
            .and_then(|pool| pool.request_context.service_bindings.get(binding.trim()))
            .cloned();
        match allowed_target {
            Some(allowed_target) if allowed_target == target_worker => {}
            Some(_) => {
                let _ = reply.send(Err(PlatformError::runtime(format!(
                    "service binding target mismatch: {binding}"
                ))));
                return;
            }
            None => {
                let _ = reply.send(Err(PlatformError::runtime(format!(
                    "service binding is not allowed: {binding}"
                ))));
                return;
            }
        }

        let runtime_request_id = next_runtime_token("svc");
        let (inner_reply_tx, inner_reply_rx) = oneshot::channel();
        let cancel_sender = self.runtime_fast_sender.clone();
        let cancel_worker = target_worker.clone();
        let cancel_request_id = runtime_request_id.clone();
        let wall_timeout = self.config.request_wall_timeout;
        // The listener exists before dispatch, so a racing abort can cancel a
        // queued child too. The scheduler remembers cancellation before enqueue.
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    cancel_sender.cancel_request(cancel_worker, cancel_request_id).await;
                    Err(PlatformError::runtime("service binding request was aborted"))
                },
                output = tokio::time::timeout(wall_timeout, inner_reply_rx) => {
                    match output {
                        Ok(Ok(output)) => output,
                        Ok(Err(_)) => Err(PlatformError::internal(
                            "service binding invoke response channel closed",
                        )),
                        Err(_) => {
                            cancel_sender.cancel_request(cancel_worker, cancel_request_id).await;
                            Err(PlatformError::runtime(format!(
                                "service binding invoke timed out after {}ms",
                                wall_timeout.as_millis()
                            )))
                        }
                    }
                }
            };
            let _ = reply.send(result);
        });
        if let Err(error) = self
            .runtime_fast_sender
            .try_send(RuntimeCommand::InvokeInternal(EnqueueInvokeRequest {
                queue_admission,
                worker_name: target_worker,
                runtime_request_id,
                request,
                request_body: None,
                memory_route: None,
                memory_call: None,
                target_isolate_id: None,
                target_generation: None,
                internal_origin: true,
                reply: inner_reply_tx.into(),
                reply_kind: PendingReplyKind::Normal,
            }))
        {
            error.into_inner().reject(PlatformError::overloaded(
                "service worker command queue is full",
            ));
        }
    }
}
