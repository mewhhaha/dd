use super::*;
use crate::WorkerStreamOutput;

static SERVICE_FETCH_REQUEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn service_binding_owner_for_request<'a>(
    state: &'a OpState,
    request_context_handle: u32,
    binding: &str,
) -> Result<(&'a str, u64, &'a str)> {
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
        .map(String::as_str)
        .ok_or_else(|| {
            PlatformError::runtime(format!("service binding is not allowed: {binding}"))
        })?;
    Ok((
        execution.worker_name.as_ref(),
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

struct DeferredLocalServiceFetch {
    pending_id: u32,
    request_context_handle: u32,
    direct: crate::service::DirectInternalDispatch,
}

#[derive(Default)]
struct DeferredLocalServiceFetches(Vec<DeferredLocalServiceFetch>);

fn try_start_local_service_binding_fetch(
    state: &mut OpState,
    binding: &str,
    method: &str,
    url: &str,
    request_context_handle: u32,
    body_handle: u32,
) -> u32 {
    if body_handle > 0 {
        return 0;
    }
    if state
        .borrow::<ActiveRequestContextHandles>()
        .get_handle(request_context_handle)
        .is_none()
    {
        return 0;
    }
    let Ok((_, _, target_worker)) =
        service_binding_owner_for_request(state, request_context_handle, binding)
    else {
        return 0;
    };
    let Some(parent) = state
        .borrow::<RequestSecretContexts>()
        .get(request_context_handle)
    else {
        return 0;
    };
    if parent.is_canceled() {
        return 0;
    }
    let Some(direct) = state
        .borrow::<crate::service::RuntimeFastCommandSender>()
        .0
        .try_dispatch_direct_internal_stream_local_only(target_worker, method, url)
    else {
        return 0;
    };
    let pending_id = state.alloc_pending_id();
    if !state.has::<DeferredLocalServiceFetches>() {
        state.put(DeferredLocalServiceFetches::default());
    }
    state
        .borrow_mut::<DeferredLocalServiceFetches>()
        .0
        .push(DeferredLocalServiceFetch {
            pending_id,
            request_context_handle,
            direct,
        });
    pending_id
}

pub(super) fn op_service_binding_fetch_local_start(
    state: &mut OpState,
    binding: String,
    method: String,
    url: String,
    request_context_handle: u32,
    body_handle: u32,
) -> u32 {
    try_start_local_service_binding_fetch(
        state,
        &binding,
        &method,
        &url,
        request_context_handle,
        body_handle,
    )
}

pub(super) fn op_service_binding_fetch_local_start_fast(
    state: &mut OpState,
    binding: &str,
    method: &str,
    url: &str,
    request_context_handle: u32,
    body_handle: u32,
) -> Option<dd_v8::FastSyncValue> {
    Some(dd_v8::FastSyncValue::Number(
        try_start_local_service_binding_fetch(
            state,
            binding,
            method,
            url,
            request_context_handle,
            body_handle,
        ),
    ))
}

/// Settles any same-thread co-located service-binding calls started via
/// `op_service_binding_fetch_local_start` after `drain_pending_local_service()`
/// has executed the callees. Sync callees settle directly with a borrowed
/// scratch string (zero `FuturesUnordered`/`Box::pin` overhead); async or
/// streaming callees are seamlessly promoted into the runtime's async op queue.
pub(crate) fn drain_deferred_local_service_fetches(
    runtime: &mut dd_v8::JsRuntime,
) -> std::result::Result<bool, dd_v8::Error> {
    thread_local! {
        static LOCAL_REPLY_SCRATCH: RefCell<String> = RefCell::new(String::with_capacity(256));
    }

    let op_state = runtime.op_state();
    let batch: Vec<DeferredLocalServiceFetch> = {
        let mut state = op_state.borrow_mut();
        let Some(pending) = state.try_borrow_mut::<DeferredLocalServiceFetches>() else {
            return Ok(false);
        };
        if pending.0.is_empty() {
            return Ok(false);
        }
        std::mem::take(&mut pending.0)
    };

    // Preserve JS microtask ordering if the caller queued microtasks before
    // yielding for the local service call.
    if runtime.has_pending_microtasks() {
        runtime.drain_microtasks()?;
    }

    for DeferredLocalServiceFetch {
        pending_id,
        request_context_handle,
        mut direct,
    } in batch
    {
        if let Some(ready) = direct.ready_rx.try_take_ready() {
            let output = match ready {
                Ok(Ok(output)) => output,
                Ok(Err(error)) => {
                    runtime.deliver_local_async_err(pending_id, &js_error(error))?;
                    continue;
                }
                Err(_) => {
                    runtime.deliver_local_async_err(
                        pending_id,
                        &OpError::new("service binding invoke response channel closed"),
                    )?;
                    continue;
                }
            };
            let canceled = op_state
                .borrow()
                .borrow::<RequestSecretContexts>()
                .get(request_context_handle)
                .is_some_and(RequestSecretContext::is_canceled);
            if canceled {
                runtime.deliver_local_async_err(
                    pending_id,
                    &js_error(PlatformError::runtime(
                        "service binding request was aborted",
                    )),
                )?;
                continue;
            }
            if output.body.is_completed_admitted() {
                let deliver_res = LOCAL_REPLY_SCRATCH.with_borrow_mut(|scratch| {
                    try_encode_fast_local_service_reply(
                        output,
                        direct.max_response_body_bytes,
                        &op_state,
                        scratch,
                    )
                });
                match deliver_res {
                    FastLocalReply::Scratch => {
                        LOCAL_REPLY_SCRATCH.with_borrow(|scratch| {
                            runtime.deliver_local_async_str(pending_id, scratch)
                        })?;
                    }
                    FastLocalReply::Owned(text) => {
                        runtime.deliver_local_async_str(pending_id, &text)?;
                    }
                    FastLocalReply::Err(err) => {
                        runtime.deliver_local_async_err(pending_id, &err)?;
                    }
                }
            } else {
                let state_rc = Rc::clone(&op_state);
                runtime.push_deferred_async_string_op(
                    pending_id,
                    "op_service_binding_fetch",
                    async move {
                        await_direct_streaming_service_reply(
                            state_rc,
                            direct,
                            output,
                            request_context_handle,
                            0,
                        )
                        .await
                    },
                );
            }
        } else {
            let parent_cancel = {
                let state = op_state.borrow();
                state
                    .borrow::<RequestSecretContexts>()
                    .get(request_context_handle)
                    .map(|parent| (parent.is_canceled(), parent.cancellation()))
            };
            let Some((already_canceled, (parent_canceled, parent_notify))) = parent_cancel else {
                runtime.deliver_local_async_err(
                    pending_id,
                    &OpError::new("service binding request scope is unavailable"),
                )?;
                continue;
            };
            if already_canceled {
                runtime.deliver_local_async_err(
                    pending_id,
                    &js_error(PlatformError::runtime(
                        "service binding request was aborted",
                    )),
                )?;
                continue;
            }
            let state_rc = Rc::clone(&op_state);
            runtime.push_deferred_async_string_op(
                pending_id,
                "op_service_binding_fetch",
                async move {
                    await_direct_pending_service_reply(
                        state_rc,
                        direct,
                        None,
                        parent_canceled,
                        parent_notify,
                        0,
                    )
                    .await
                },
            );
        }
    }

    Ok(true)
}

enum FastLocalReply {
    Scratch,
    Owned(String),
    Err(OpError),
}

fn try_encode_fast_local_service_reply(
    mut output: WorkerStreamOutput,
    max_response_body_bytes: usize,
    state: &Rc<RefCell<OpState>>,
    scratch: &mut String,
) -> FastLocalReply {
    const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
    let Some((bytes, _permit)) = output.body.take_completed_admitted() else {
        return FastLocalReply::Err(OpError::new(
            "direct immediate response missing completed body",
        ));
    };
    if bytes.len() > max_response_body_bytes {
        return FastLocalReply::Err(js_error(PlatformError::runtime(format!(
            "response body exceeded max_response_body_bytes ({max_response_body_bytes} bytes)"
        ))));
    }
    if output.status == 200
        && output.headers.is_empty()
        && output.shared_headers.is_none()
        && !bytes.is_empty()
        && bytes.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
        && !bytes.starts_with(b"\xef\xbb\xbf")
        && let Some(tag) = match output.known_content_type {
            None => Some(0u8),
            Some("text/plain;charset=UTF-8") => Some(1u8),
            Some("application/json") => Some(2u8),
            Some("text/html;charset=UTF-8") => Some(3u8),
            Some(_) => None,
        }
        && let Ok(text) = std::str::from_utf8(&bytes)
    {
        record_frozen_clock(&mut state.borrow_mut(), current_time_boundary());
        scratch.clear();
        scratch.reserve(1 + text.len());
        scratch.push(char::from(tag));
        scratch.push_str(text);
        return FastLocalReply::Scratch;
    }
    match encode_direct_service_reply_slow(
        output.status,
        output.headers,
        output.shared_headers,
        output.known_content_type,
        bytes,
        state,
    ) {
        Ok(encoded) => FastLocalReply::Owned(encoded),
        Err(err) => FastLocalReply::Err(err),
    }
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
) -> std::result::Result<String, OpError> {
    enum InitialDispatch {
        DirectDeferred(crate::service::DirectInternalDispatch),
        DirectImmediate(crate::service::DirectInternalDispatch, WorkerStreamOutput),
        Slow(Box<SlowServiceDispatch>),
    }

    enum SlowServiceDispatch {
        DirectPending {
            direct: crate::service::DirectInternalDispatch,
            aborts: Option<ServiceFetchAborts>,
            parent_canceled: Arc<AtomicBool>,
            parent_notify: Arc<Notify>,
        },
        Fallback {
            aborts: Option<ServiceFetchAborts>,
            command_sender: crate::service::RuntimeFastCommandSender,
            owner_worker: String,
            owner_generation: u64,
            target_worker: String,
            caller_request_id: CompactToken,
            request: WorkerInvocation,
            parent_canceled: Arc<AtomicBool>,
            parent_notify: Arc<Notify>,
        },
    }

    let initial = {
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
        if op_state
            .borrow::<ActiveRequestContextHandles>()
            .get_handle(request_context_handle)
            .is_none()
        {
            return Err(OpError::new(
                "service binding fetch request context is unavailable",
            ));
        }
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
        let request = WorkerInvocation {
            method,
            url,
            headers,
            body: Vec::from(body),
            request_id: String::new(),
        };
        match op_state
            .borrow::<crate::service::RuntimeFastCommandSender>()
            .0
            .try_dispatch_direct_internal_stream(target_worker, request)
        {
            Ok(mut direct) => {
                if direct.deferred_local && call_id == 0 {
                    InitialDispatch::DirectDeferred(direct)
                } else if let Some(ready) = direct.ready_rx.try_take_ready() {
                    let output = ready
                        .map_err(|_| {
                            OpError::new("service binding invoke response channel closed")
                        })?
                        .map_err(js_error)?;
                    InitialDispatch::DirectImmediate(direct, output)
                } else {
                    let (parent_canceled, parent_notify) = parent.cancellation();
                    let aborts =
                        (call_id > 0).then(|| op_state.borrow::<ServiceFetchAborts>().clone());
                    InitialDispatch::Slow(Box::new(SlowServiceDispatch::DirectPending {
                        direct,
                        aborts,
                        parent_canceled,
                        parent_notify,
                    }))
                }
            }
            Err(request) => {
                let target_worker_owned = target_worker.to_owned();
                let owner_worker_owned = owner_worker.to_owned();
                let (parent_canceled, parent_notify) = parent.cancellation();
                let caller_request_id = op_state
                    .borrow::<ActiveRequestContextHandles>()
                    .get_handle(request_context_handle)
                    .map(|context| context.request_id.clone())
                    .ok_or_else(|| {
                        OpError::new("service binding fetch request context is unavailable")
                    })?;
                let aborts = (call_id > 0).then(|| op_state.borrow::<ServiceFetchAborts>().clone());
                let command_sender = op_state
                    .borrow::<crate::service::RuntimeFastCommandSender>()
                    .clone();
                InitialDispatch::Slow(Box::new(SlowServiceDispatch::Fallback {
                    aborts,
                    command_sender,
                    owner_worker: owner_worker_owned,
                    owner_generation,
                    target_worker: target_worker_owned,
                    caller_request_id,
                    request,
                    parent_canceled,
                    parent_notify,
                }))
            }
        }
    };

    // When dispatched to a parked sibling JS isolate on this same executor
    // thread (`DirectDeferred`), yield once so the caller unwinds out of
    // `scriptw`'s execution stack and `drain_pending_local_service()` runs the
    // callee top-level on the cached fiber. On the very next poll, synchronous
    // callees have already populated `ready_rx` with zero timer or guard setup.
    let initial = match initial {
        InitialDispatch::DirectDeferred(mut direct) => {
            struct YieldOnce(bool);
            impl std::future::Future for YieldOnce {
                type Output = ();
                fn poll(
                    mut self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                ) -> std::task::Poll<()> {
                    if !self.0 {
                        self.0 = true;
                        std::task::Poll::Pending
                    } else {
                        std::task::Poll::Ready(())
                    }
                }
            }
            YieldOnce(false).await;
            if let Some(ready) = direct.ready_rx.try_take_ready() {
                let output = ready
                    .map_err(|_| OpError::new("service binding invoke response channel closed"))?
                    .map_err(js_error)?;
                let canceled = state
                    .borrow()
                    .borrow::<RequestSecretContexts>()
                    .get(request_context_handle)
                    .is_some_and(RequestSecretContext::is_canceled);
                if canceled {
                    return Err(js_error(PlatformError::runtime(
                        "service binding request was aborted",
                    )));
                }
                InitialDispatch::DirectImmediate(direct, output)
            } else {
                let (parent_canceled, parent_notify) = {
                    let op_state = state.borrow();
                    let Some(parent) = op_state
                        .borrow::<RequestSecretContexts>()
                        .get(request_context_handle)
                    else {
                        return Err(OpError::new("service binding request scope is unavailable"));
                    };
                    if parent.is_canceled() {
                        return Err(js_error(PlatformError::runtime(
                            "service binding request was aborted",
                        )));
                    }
                    parent.cancellation()
                };
                InitialDispatch::Slow(Box::new(SlowServiceDispatch::DirectPending {
                    direct,
                    aborts: None,
                    parent_canceled,
                    parent_notify,
                }))
            }
        }
        other => other,
    };

    match initial {
        InitialDispatch::DirectDeferred(_) => unreachable!("DirectDeferred resolved above"),
        InitialDispatch::DirectImmediate(direct, output) if output.body.is_completed_admitted() => {
            encode_direct_service_reply(output, direct.max_response_body_bytes, &state)
        }
        InitialDispatch::DirectImmediate(direct, output) => {
            Box::pin(await_direct_streaming_service_reply(
                state,
                direct,
                output,
                request_context_handle,
                call_id,
            ))
            .await
        }
        InitialDispatch::Slow(slow) => match *slow {
            SlowServiceDispatch::DirectPending {
                direct,
                aborts,
                parent_canceled,
                parent_notify,
            } => {
                Box::pin(await_direct_pending_service_reply(
                    state,
                    direct,
                    aborts,
                    parent_canceled,
                    parent_notify,
                    call_id,
                ))
                .await
            }
            SlowServiceDispatch::Fallback {
                aborts,
                command_sender,
                owner_worker,
                owner_generation,
                target_worker,
                caller_request_id,
                request,
                parent_canceled,
                parent_notify,
            } => {
                Box::pin(await_fallback_service_reply(
                    state,
                    binding,
                    call_id,
                    aborts,
                    command_sender,
                    owner_worker,
                    owner_generation,
                    target_worker,
                    caller_request_id,
                    request,
                    parent_canceled,
                    parent_notify,
                ))
                .await
            }
        },
    }
}

fn encode_direct_service_reply(
    mut output: WorkerStreamOutput,
    max_response_body_bytes: usize,
    state: &Rc<RefCell<OpState>>,
) -> std::result::Result<String, OpError> {
    const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
    let Some((bytes, _permit)) = output.body.take_completed_admitted() else {
        return Err(OpError::new(
            "direct immediate response missing completed body",
        ));
    };
    if bytes.len() > max_response_body_bytes {
        return Err(js_error(PlatformError::runtime(format!(
            "response body exceeded max_response_body_bytes ({max_response_body_bytes} bytes)"
        ))));
    }
    if output.status == 200
        && output.headers.is_empty()
        && output.shared_headers.is_none()
        && !bytes.is_empty()
        && bytes.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
        && !bytes.starts_with(b"\xef\xbb\xbf")
        && let Some(tag) = match output.known_content_type {
            None => Some(0u8),
            Some("text/plain;charset=UTF-8") => Some(1u8),
            Some("application/json") => Some(2u8),
            Some("text/html;charset=UTF-8") => Some(3u8),
            Some(_) => None,
        }
        && let Ok(text) = std::str::from_utf8(&bytes)
    {
        record_frozen_clock(&mut state.borrow_mut(), current_time_boundary());
        let mut out = String::with_capacity(1 + text.len());
        out.push(char::from(tag));
        out.push_str(text);
        return Ok(out);
    }
    encode_direct_service_reply_slow(
        output.status,
        output.headers,
        output.shared_headers,
        output.known_content_type,
        bytes,
        state,
    )
}

fn encode_direct_service_reply_slow(
    status: u16,
    output_headers: Vec<(String, String)>,
    shared_headers: Option<Arc<[(String, String)]>>,
    output_known_content_type: Option<&'static str>,
    bytes: Bytes,
    state: &Rc<RefCell<OpState>>,
) -> std::result::Result<String, OpError> {
    const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
    let (body_handle, inline_text) = if bytes.is_empty() {
        (0, None)
    } else if bytes.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
        && !bytes.starts_with(b"\xef\xbb\xbf")
        && let Ok(text) = std::str::from_utf8(&bytes)
    {
        (0, Some(text.to_owned()))
    } else {
        let handle = state
            .borrow_mut()
            .borrow_mut::<HttpPreparedBodies>()
            .try_insert(bytes)?;
        (handle, None)
    };
    let mut headers = if let Some(shared) = shared_headers {
        shared.to_vec()
    } else {
        output_headers
    };
    let known_content_type = if headers.is_empty() {
        match output_known_content_type {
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
        if let Some(content_type) = output_known_content_type {
            headers.push(("content-type".to_string(), content_type.to_string()));
        }
        crate::web::normalize_headers(&mut headers)?;
        0
    };
    let headers_handle = if headers.is_empty() {
        0
    } else {
        state
            .borrow_mut()
            .borrow_mut::<HttpPreparedHeaders>()
            .insert(headers)
    };
    let boundary = current_time_boundary();
    Ok(ServiceFetchReply {
        status,
        headers_handle,
        known_content_type,
        body_handle,
        inline_text,
        boundary_now_ms: boundary.now_ms,
        boundary_perf_ms: boundary.perf_ms,
    }
    .encode_compact())
}

#[cold]
async fn await_direct_streaming_service_reply(
    state: Rc<RefCell<OpState>>,
    direct: crate::service::DirectInternalDispatch,
    output: WorkerStreamOutput,
    request_context_handle: u32,
    call_id: u32,
) -> std::result::Result<String, OpError> {
    let (parent_canceled, parent_notify, aborts) = {
        let op_state = state.borrow();
        let Some(parent) = op_state
            .borrow::<RequestSecretContexts>()
            .get(request_context_handle)
        else {
            return Err(OpError::new("service binding request scope is unavailable"));
        };
        let (pc, pn) = parent.cancellation();
        let aborts = (call_id > 0).then(|| op_state.borrow::<ServiceFetchAborts>().clone());
        (pc, pn, aborts)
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
    let cancellation = ServiceFetchCancellation::new(cancel_rx, parent_canceled, parent_notify);
    collect_direct_service_stream(direct, output, cancellation, &state).await
}

#[cold]
async fn await_direct_pending_service_reply(
    state: Rc<RefCell<OpState>>,
    direct: crate::service::DirectInternalDispatch,
    aborts: Option<ServiceFetchAborts>,
    parent_canceled: Arc<AtomicBool>,
    parent_notify: Arc<Notify>,
    call_id: u32,
) -> std::result::Result<String, OpError> {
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
    let cancellation = ServiceFetchCancellation::new(cancel_rx, parent_canceled, parent_notify);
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
        isolate: Arc::clone(&direct.isolate),
        runtime_request_id: direct.runtime_request_id.clone(),
        armed: true,
    };
    let cancel_fut = cancellation.cancelled();
    tokio::pin!(cancel_fut);
    let output = tokio::select! {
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
    if output.body.is_completed_admitted() {
        guard.armed = false;
        return encode_direct_service_reply(output, direct.max_response_body_bytes, &state);
    }
    guard.armed = false;
    collect_direct_service_stream_with_cancel(
        direct.isolate,
        direct.runtime_request_id,
        deadline,
        direct.wall_timeout,
        direct.max_response_body_bytes,
        output,
        &mut cancel_fut,
        &state,
    )
    .await
}

#[cold]
#[allow(clippy::too_many_arguments)]
async fn await_fallback_service_reply(
    state: Rc<RefCell<OpState>>,
    binding: String,
    call_id: u32,
    aborts: Option<ServiceFetchAborts>,
    command_sender: crate::service::RuntimeFastCommandSender,
    owner_worker: String,
    owner_generation: u64,
    target_worker: String,
    caller_request_id: CompactToken,
    mut request: WorkerInvocation,
    parent_canceled: Arc<AtomicBool>,
    parent_notify: Arc<Notify>,
) -> std::result::Result<String, OpError> {
    const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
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
    let cancellation = ServiceFetchCancellation::new(cancel_rx, parent_canceled, parent_notify);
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
    } else if output.body.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
        && !output.body.starts_with(b"\xef\xbb\xbf")
        && std::str::from_utf8(&output.body).is_ok()
    {
        (0, String::from_utf8(output.body).ok())
    } else {
        let handle = state
            .borrow_mut()
            .borrow_mut::<HttpPreparedBodies>()
            .try_insert_owned(output.body)?;
        (handle, None)
    };
    let headers_handle = if output.headers.is_empty() {
        0
    } else {
        state
            .borrow_mut()
            .borrow_mut::<HttpPreparedHeaders>()
            .insert(output.headers)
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
    }
    .encode_compact())
}

async fn collect_direct_service_stream(
    direct: crate::service::DirectInternalDispatch,
    output: WorkerStreamOutput,
    cancellation: ServiceFetchCancellation,
    state: &Rc<RefCell<OpState>>,
) -> std::result::Result<String, OpError> {
    let deadline = tokio::time::Instant::now() + direct.wall_timeout;
    let cancel_fut = cancellation.cancelled();
    tokio::pin!(cancel_fut);
    collect_direct_service_stream_with_cancel(
        direct.isolate,
        direct.runtime_request_id,
        deadline,
        direct.wall_timeout,
        direct.max_response_body_bytes,
        output,
        &mut cancel_fut,
        state,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn collect_direct_service_stream_with_cancel<F: std::future::Future<Output = ()>>(
    isolate: Arc<crate::service::direct::DirectIsolate>,
    runtime_request_id: CompactToken,
    deadline: tokio::time::Instant,
    wall_timeout: Duration,
    max_response_body_bytes: usize,
    mut output: WorkerStreamOutput,
    cancel_fut: &mut std::pin::Pin<&mut F>,
    state: &Rc<RefCell<OpState>>,
) -> std::result::Result<String, OpError> {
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
    const MAX_INLINE_SERVICE_TEXT_BYTES: usize = 16 * 1024;
    let mut guard = DirectServiceAbortGuard {
        isolate,
        runtime_request_id,
        armed: true,
    };
    let mut collected = Vec::new();
    loop {
        let next = tokio::select! {
            biased;
            _ = cancel_fut.as_mut() => {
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
                            wall_timeout.as_millis()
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
        if collected.len().saturating_add(chunk.len()) > max_response_body_bytes {
            drop(output.body);
            return Err(js_error(PlatformError::runtime(format!(
                "response body exceeded max_response_body_bytes ({max_response_body_bytes} bytes)"
            ))));
        }
        collected.extend_from_slice(&chunk);
    }
    let (body_handle, inline_text) = if collected.is_empty() {
        (0, None)
    } else if collected.len() <= MAX_INLINE_SERVICE_TEXT_BYTES
        && !collected.starts_with(b"\xef\xbb\xbf")
        && std::str::from_utf8(&collected).is_ok()
    {
        (0, String::from_utf8(collected).ok())
    } else {
        let handle = state
            .borrow_mut()
            .borrow_mut::<HttpPreparedBodies>()
            .try_insert_owned(collected)?;
        (handle, None)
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
        state
            .borrow_mut()
            .borrow_mut::<HttpPreparedHeaders>()
            .insert(headers)
    };
    let boundary = current_time_boundary();
    Ok(ServiceFetchReply {
        status: output.status,
        headers_handle,
        known_content_type,
        body_handle,
        inline_text,
        boundary_now_ms: boundary.now_ms,
        boundary_perf_ms: boundary.perf_ms,
    }
    .encode_compact())
}
