use super::*;

static SERVICE_FETCH_REQUEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn service_binding_owner_for_request(
    state: &OpState,
    request_context_handle: u32,
    binding: &str,
) -> Result<(String, u64, String)> {
    let binding = binding.trim();
    if binding.is_empty() {
        return Err(PlatformError::bad_request(
            "service binding must not be empty",
        ));
    }
    if request_context_handle == 0 {
        return Err(PlatformError::bad_request(
            "service binding request context handle must not be empty",
        ));
    }
    let contexts = state.borrow::<RequestSecretContexts>();
    let context = contexts
        .get(request_context_handle)
        .ok_or_else(|| PlatformError::runtime("service binding request scope is unavailable"))?;
    let execution = context
        .execution
        .as_ref()
        .or_else(|| state.try_borrow::<RequestExecutionContext>())
        .ok_or_else(|| {
            PlatformError::runtime("service binding execution context is unavailable")
        })?;
    let target_worker = execution
        .service_bindings
        .get(binding)
        .cloned()
        .ok_or_else(|| {
            PlatformError::runtime(format!("service binding is not allowed: {binding}"))
        })?;
    Ok((
        execution.worker_name.as_ref().to_string(),
        execution.generation,
        target_worker,
    ))
}

struct ServiceFetchAbortGuard {
    aborts: ServiceFetchAborts,
    call_id: u32,
    generation: u64,
}

impl Drop for ServiceFetchAbortGuard {
    fn drop(&mut self) {
        self.aborts
            .remove_if_generation(self.call_id, self.generation);
    }
}

/// Cancels an in-flight `op_service_binding_fetch` call when the caller's
/// `AbortSignal` fires.
pub(super) fn op_service_binding_abort(state: &mut OpState, call_id: u32) {
    state.borrow::<ServiceFetchAborts>().cancel(call_id);
}

/// Dispatches a fetch against the service named by `binding` and awaits its
/// response natively on Tokio.
#[allow(clippy::too_many_arguments)]
pub(super) async fn op_service_binding_fetch(
    state: Rc<RefCell<OpState>>,
    binding: String,
    method: String,
    url: String,
    request_context_handle: u32,
    headers_handle: u32,
    body_handle: u32,
    call_id: u32,
) -> std::result::Result<ServiceFetchReply, OpError> {
    let (
        mut prepared_headers,
        mut prepared_bodies,
        aborts,
        command_sender,
        owner_worker,
        owner_generation,
        target_worker,
        caller_request_id,
        request,
        parent_canceled,
        parent_notify,
    ) = {
        let mut op_state = state.borrow_mut();
        let headers = if headers_handle > 0 {
            op_state
                .borrow_mut::<HttpPreparedHeaders>()
                .take(headers_handle)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let body = if body_handle > 0 {
            op_state
                .borrow_mut::<HttpPreparedBodies>()
                .take(body_handle)
                .unwrap_or_default()
        } else {
            Bytes::new()
        };
        let caller_request_id = op_state
            .borrow::<ActiveRequestContextHandles>()
            .get_handle(request_context_handle)
            .map(|context| context.request_id.clone())
            .ok_or_else(|| OpError::new("service binding fetch request context is unavailable"))?;
        let (owner_worker, owner_generation, target_worker) =
            service_binding_owner_for_request(&op_state, request_context_handle, &binding)
                .map_err(js_error)?;
        let Some(parent) = op_state
            .borrow::<RequestSecretContexts>()
            .get(request_context_handle)
        else {
            return Err(OpError::new("service binding request scope is unavailable"));
        };
        if parent.is_canceled() {
            return Err(OpError::new("service binding request was aborted"));
        }
        let (parent_canceled, parent_notify) = parent.cancellation();
        let request = WorkerInvocation {
            method,
            url,
            headers,
            body: Vec::from(body),
            request_id: String::new(),
        };
        (
            op_state.borrow::<HttpPreparedHeaders>().clone(),
            op_state.borrow::<HttpPreparedBodies>().clone(),
            (call_id > 0).then(|| op_state.borrow::<ServiceFetchAborts>().clone()),
            op_state
                .borrow::<crate::service::RuntimeFastCommandSender>()
                .clone(),
            owner_worker,
            owner_generation,
            target_worker,
            caller_request_id,
            request,
            parent_canceled,
            parent_notify,
        )
    };

    let (cancel_rx, _abort_guard) = if let Some(aborts) = aborts {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let generation = aborts.insert(call_id, cancel_tx)?;
        (
            Some(cancel_rx),
            Some(ServiceFetchAbortGuard {
                aborts,
                call_id,
                generation,
            }),
        )
    } else {
        (None, None)
    };
    let mut cancellation = ServiceFetchCancellation::new(cancel_rx, parent_canceled, parent_notify);

    // Fast path: dispatch directly to a warm isolate in the target worker's
    // DirectPool without hopping through WorkerManager, ServiceBindingFetchStart,
    // InvokeInternal, or spawning an extra Tokio coordinator task.
    let request = if !cancellation.is_canceled() {
        match command_sender
            .0
            .try_dispatch_direct_internal_stream(&target_worker, request)
        {
            Ok(direct) => {
                struct DirectServiceAbortGuard {
                    isolate: Arc<crate::service::direct::DirectIsolate>,
                    runtime_request_id: CompactToken,
                    armed: bool,
                }
                impl Drop for DirectServiceAbortGuard {
                    fn drop(&mut self) {
                        if self.armed {
                            self.isolate
                                .abort_request(self.runtime_request_id.to_string());
                        }
                    }
                }

                let deadline = tokio::time::Instant::now() + direct.wall_timeout;
                let mut guard = DirectServiceAbortGuard {
                    isolate: direct.isolate,
                    runtime_request_id: direct.runtime_request_id,
                    armed: true,
                };
                let cancel_fut = cancellation.cancelled();
                tokio::pin!(cancel_fut);
                let mut output = tokio::select! {
                    biased;
                    _ = &mut cancel_fut => {
                        return Err(js_error(PlatformError::runtime(
                            "service binding request was aborted",
                        )));
                    }
                    result = tokio::time::timeout_at(deadline, direct.ready_rx) => {
                        match result {
                            Ok(Ok(Ok(output))) => output,
                            Ok(Ok(Err(error))) => {
                                guard.armed = false;
                                return Err(js_error(error));
                            }
                            Ok(Err(_)) => {
                                guard.armed = false;
                                return Err(OpError::new(
                                    "service binding invoke response channel closed",
                                ));
                            }
                            Err(_) => {
                                return Err(js_error(PlatformError::runtime(format!(
                                    "service binding invoke timed out after {}ms",
                                    direct.wall_timeout.as_millis()
                                ))));
                            }
                        }
                    }
                };

                const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
                let (body_handle, inline_text) =
                    if let Some((bytes, _permit)) = output.body.take_completed_admitted() {
                        guard.armed = false;
                        if bytes.len() > direct.max_response_body_bytes {
                            return Err(js_error(PlatformError::runtime(format!(
                                "response body exceeded max_response_body_bytes ({} bytes)",
                                direct.max_response_body_bytes
                            ))));
                        }
                        if bytes.is_empty() {
                            (0, None)
                        } else if bytes.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
                            && !bytes.starts_with(b"\xef\xbb\xbf")
                            && let Ok(text) = std::str::from_utf8(&bytes)
                        {
                            (0, Some(text.to_owned()))
                        } else {
                            (prepared_bodies.try_insert(bytes)?, None)
                        }
                    } else {
                        let mut collected = Vec::new();
                        loop {
                            let next = tokio::select! {
                                biased;
                                _ = &mut cancel_fut => {
                                    drop(output.body);
                                    return Err(js_error(PlatformError::runtime(
                                        "service binding request was aborted",
                                    )));
                                }
                                chunk = tokio::time::timeout_at(deadline, output.body.recv()) => {
                                    match chunk {
                                        Ok(chunk) => chunk,
                                        Err(_) => {
                                            drop(output.body);
                                            return Err(js_error(PlatformError::runtime(format!(
                                                "service binding invoke timed out after {}ms",
                                                direct.wall_timeout.as_millis()
                                            ))));
                                        }
                                    }
                                }
                            };
                            let Some(chunk) = next else {
                                guard.armed = false;
                                break;
                            };
                            let chunk = chunk.map_err(|error| {
                                guard.armed = false;
                                js_error(error)
                            })?;
                            if collected.len().saturating_add(chunk.len())
                                > direct.max_response_body_bytes
                            {
                                drop(output.body);
                                return Err(js_error(PlatformError::runtime(format!(
                                    "response body exceeded max_response_body_bytes ({} bytes)",
                                    direct.max_response_body_bytes
                                ))));
                            }
                            collected.extend_from_slice(&chunk);
                        }
                        if collected.is_empty() {
                            (0, None)
                        } else if collected.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
                            && !collected.starts_with(b"\xef\xbb\xbf")
                            && let Ok(text) = String::from_utf8(collected.clone())
                        {
                            (0, Some(text))
                        } else {
                            (prepared_bodies.try_insert_owned(collected)?, None)
                        }
                    };

                let mut headers = if let Some(shared) = output.shared_headers {
                    shared.to_vec()
                } else {
                    output.headers
                };
                let known_content_type = if headers.is_empty() {
                    match output.known_content_type {
                        Some("text/plain;charset=UTF-8") => 1,
                        Some("application/json") => 2,
                        Some("text/html;charset=UTF-8") => 3,
                        Some(other) => {
                            headers.push(("content-type".to_string(), other.to_string()));
                            0
                        }
                        None => 0,
                    }
                } else {
                    if let Some(content_type) = output.known_content_type {
                        headers.push(("content-type".to_string(), content_type.to_string()));
                    }
                    crate::web::normalize_headers(&mut headers)?;
                    0
                };
                let headers_handle = if headers.is_empty() {
                    0
                } else {
                    prepared_headers.insert(headers)
                };
                let boundary = current_time_boundary();
                return Ok(ServiceFetchReply {
                    status: output.status,
                    headers_handle,
                    known_content_type,
                    body_handle,
                    inline_text,
                    boundary_now_ms: boundary.now_ms,
                    boundary_perf_ms: boundary.perf_ms,
                });
            }
            Err(request) => request,
        }
    } else {
        request
    };

    let mut request = request;
    if request.request_id.is_empty() {
        request.request_id = format!(
            "{}:service:{}",
            caller_request_id,
            SERVICE_FETCH_REQUEST_SEQ.fetch_add(1, Ordering::Relaxed)
        );
    }

    let (reply_tx, reply_rx) = oneshot::channel();
    if command_sender
        .0
        .try_send(crate::service::RuntimeCommand::ServiceBindingFetchStart {
            owner_worker,
            owner_generation,
            binding,
            target_worker,
            request,
            cancellation,
            reply: reply_tx,
        })
        .is_err()
    {
        return Err(OpError::new("service binding runtime is unavailable"));
    }

    let mut output = reply_rx
        .await
        .map_err(|_| OpError::new("service binding invoke response channel closed"))?
        .map_err(js_error)?;
    crate::web::normalize_headers(&mut output.headers)?;
    let (body_handle, inline_text) = if output.body.is_empty() {
        (0, None)
    } else if output.body.len() <= 16 * 1024
        && !output.body.starts_with(b"\xef\xbb\xbf")
        && std::str::from_utf8(&output.body).is_ok()
    {
        (0, String::from_utf8(output.body).ok())
    } else {
        (prepared_bodies.try_insert_owned(output.body)?, None)
    };
    let headers_handle = if output.headers.is_empty() {
        0
    } else {
        prepared_headers.insert(output.headers)
    };
    let boundary = current_time_boundary();
    Ok(ServiceFetchReply {
        status: output.status,
        headers_handle,
        known_content_type: 0,
        body_handle,
        inline_text,
        boundary_now_ms: boundary.now_ms,
        boundary_perf_ms: boundary.perf_ms,
    })
}
