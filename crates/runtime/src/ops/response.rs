use super::*;
use dd_v8::{InlineResponse, InlineResponseHeaders};

pub(crate) fn op_response_complete(
    state: &mut OpState,
    completion_handle: u32,
    status: u16,
    headers_handle: u32,
    body_handle: u32,
) {
    // Always consume transferred handles even when the completion handle is stale.
    let headers = state
        .borrow_mut::<HttpPreparedHeaders>()
        .take(headers_handle)
        .unwrap_or_default();
    let body = state
        .borrow_mut::<HttpPreparedBodies>()
        .take(body_handle)
        .unwrap_or_default();
    let Some(context) = active_request_context_for_completion(state, completion_handle) else {
        return;
    };
    emit_completion_result(
        state,
        context.request_id,
        context.completion_token,
        context.request_context_handle,
        context.wait_until_count,
        Ok(WorkerOutput {
            status,
            headers: crate::web::sorted_headers(headers),
            body: Vec::from(body),
        }),
    );
}

pub(super) fn complete_buffered_inline(
    state: &mut OpState,
    response: InlineResponse,
) -> (u64, f64) {
    let InlineResponse {
        completion_handle,
        request_context_handle,
        memory_scope_handle,
        status,
        headers,
        body,
        finish_wait_until,
    } = response;
    let mut skip_wait_until_event = false;
    if let Some(context) = active_request_context_for_completion(state, completion_handle) {
        skip_wait_until_event = context.wait_until_count == 0
            && !context.wait_until_done_sent
            && request_context_handle > 0;
        let headers = match headers {
            InlineResponseHeaders::KnownContentType(ct) => {
                vec![("content-type".to_owned(), ct.to_owned())]
            }
            InlineResponseHeaders::Custom(headers) => crate::web::sorted_headers(headers),
        };
        emit_completion_result(
            state,
            context.request_id,
            context.completion_token,
            context.request_context_handle,
            context.wait_until_count,
            Ok(WorkerOutput {
                status,
                headers,
                body,
            }),
        );
    }
    finish_inline_response(
        state,
        completion_handle,
        request_context_handle,
        memory_scope_handle,
        finish_wait_until,
        skip_wait_until_event,
    )
}

fn finish_inline_response(
    state: &mut OpState,
    completion_handle: u32,
    request_context_handle: u32,
    memory_scope_handle: u32,
    finish_wait_until: bool,
    skip_wait_until_event: bool,
) -> (u64, f64) {
    let should_cleanup = if !finish_wait_until {
        false
    } else if skip_wait_until_event {
        // `emit_completion_result` already ran `clear_memory_handles`, `WorkerManager`
        // skips `pending_wait_until` when `wait_until_count == 0`, and
        // `clear_request_secret_context` immediately removes the active request context.
        true
    } else {
        op_request_wait_until_finish(state, completion_handle)
    };
    if should_cleanup {
        if memory_scope_handle > 0 {
            clear_memory_request_scope(state, memory_scope_handle);
        }
        if request_context_handle > 0 {
            clear_request_secret_context(state, request_context_handle);
        }
    }
    let time = current_time_boundary();
    (time.now_ms, time.perf_ms)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn op_response_complete_inline(
    state: &mut OpState,
    completion_handle: u32,
    request_context_handle: u32,
    memory_scope_handle: u32,
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
    finish_wait_until: bool,
) -> (u64, f64) {
    complete_buffered_inline(
        state,
        InlineResponse {
            completion_handle,
            request_context_handle,
            memory_scope_handle,
            status,
            headers: InlineResponseHeaders::Custom(headers),
            body: body.into_bytes(),
            finish_wait_until,
        },
    )
}

/// Send a prepared-body response (e.g. from `caches.default.match`) in one
/// zero-copy call when the stream has room for it. Leaves `body_handle` intact
/// and returns `None` if admission fails so JS can fall back to streaming.
#[allow(clippy::too_many_arguments)]
pub(crate) fn op_try_response_complete_prepared_inline(
    state: &mut OpState,
    completion_handle: u32,
    request_context_handle: u32,
    memory_scope_handle: u32,
    status: u16,
    body_handle: u32,
    finish_wait_until: u32,
    flat_headers: String,
) -> Option<(u64, f64)> {
    let body_len = if body_handle == 0 {
        0
    } else {
        state.borrow::<HttpPreparedBodies>().peek_len(body_handle)?
    };
    let body_permit = if body_len == 0 {
        None
    } else {
        let limits = state.borrow::<RuntimeExecutionLimits>();
        if body_len
            > limits
                .max_response_body_bytes
                .min(response_chunk_limit(limits))
        {
            return None;
        }
        Some(
            limits
                .response_byte_budget
                .clone()
                .try_acquire_many_owned(body_len as u32)
                .ok()?,
        )
    };
    let context = active_request_context_for_completion(state, completion_handle)?;
    let body = if body_handle == 0 {
        Bytes::new()
    } else {
        state
            .borrow_mut::<HttpPreparedBodies>()
            .take(body_handle)
            .unwrap_or_default()
    };
    let mut headers = Vec::new();
    if !flat_headers.is_empty() {
        let mut parts = flat_headers.split('\0');
        while let (Some(name), Some(value)) = (parts.next(), parts.next()) {
            headers.push((name.to_owned(), value.to_owned()));
        }
    }
    let headers = crate::web::sorted_headers(headers);
    let finished_at = Instant::now();
    emit_isolate_event(
        state,
        IsolateEventPayload::Completion {
            request_id: context.request_id,
            completion_token: context.completion_token,
            wait_until_count: context.wait_until_count,
            completed_stream_body: Some(body),
            body_permit,
            known_content_type: None,
            finished_at: Some(finished_at),
            result: Ok(WorkerOutput {
                status,
                headers,
                body: Vec::new(),
            }),
        },
    )
    .ok()?;
    if context.wait_until_count == 0 {
        clear_memory_handles(state, context.request_context_handle);
    }
    if finish_wait_until != 0 {
        if memory_scope_handle > 0 {
            clear_memory_request_scope(state, memory_scope_handle);
        }
        if request_context_handle > 0 {
            clear_request_secret_context(state, request_context_handle);
        }
    }
    let time = current_time_boundary_at(finished_at);
    Some((time.now_ms, time.perf_ms))
}

/// Send a static text response in one call when the stream has room for it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn op_try_response_complete_stream_inline(
    state: &mut OpState,
    completion_handle: u32,
    request_context_handle: u32,
    memory_scope_handle: u32,
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
    finish_wait_until: bool,
) -> Option<(u64, f64)> {
    try_complete_stream_inline(
        state,
        InlineResponse {
            completion_handle,
            request_context_handle,
            memory_scope_handle,
            status,
            headers: InlineResponseHeaders::Custom(headers),
            body: body.into_bytes(),
            finish_wait_until,
        },
    )
}

pub(super) fn try_complete_stream_inline(
    state: &mut OpState,
    response: InlineResponse,
) -> Option<(u64, f64)> {
    let InlineResponse {
        completion_handle,
        request_context_handle,
        memory_scope_handle,
        status,
        headers,
        body,
        finish_wait_until,
    } = response;
    let context = active_request_context_for_completion(state, completion_handle)?;
    let (body, body_permit) = if body.is_empty() {
        (Bytes::new(), None)
    } else {
        let (bytes, permit) = try_admit_complete_body(state, body)?;
        (bytes, Some(permit))
    };
    let (known_content_type, headers) = match headers {
        InlineResponseHeaders::KnownContentType(ct) => (Some(ct), Vec::new()),
        InlineResponseHeaders::Custom(headers) => (None, crate::web::sorted_headers(headers)),
    };
    let finished_at = Instant::now();
    emit_isolate_event(
        state,
        IsolateEventPayload::Completion {
            request_id: context.request_id,
            completion_token: context.completion_token,
            wait_until_count: context.wait_until_count,
            completed_stream_body: Some(body),
            body_permit,
            known_content_type,
            finished_at: Some(finished_at),
            result: Ok(WorkerOutput {
                status,
                headers,
                body: Vec::new(),
            }),
        },
    )
    .ok()?;
    if context.wait_until_count == 0 {
        clear_memory_handles(state, context.request_context_handle);
    }
    if finish_wait_until {
        if memory_scope_handle > 0 {
            clear_memory_request_scope(state, memory_scope_handle);
        }
        if request_context_handle > 0 {
            clear_request_secret_context(state, request_context_handle);
        }
    }
    let time = current_time_boundary_at(finished_at);
    Some((time.now_ms, time.perf_ms))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn op_response_complete_inline_bytes(
    state: &mut OpState,
    completion_handle: u32,
    request_context_handle: u32,
    memory_scope_handle: u32,
    status: u16,
    headers: Vec<(String, String)>,
    body: JsBuffer,
    finish_wait_until: bool,
) -> (u64, f64) {
    complete_buffered_inline(
        state,
        InlineResponse {
            completion_handle,
            request_context_handle,
            memory_scope_handle,
            status,
            headers: InlineResponseHeaders::Custom(headers),
            body: body.into_vec(),
            finish_wait_until,
        },
    )
}

pub(crate) fn op_response_fail(state: &mut OpState, completion_handle: u32, error: String) {
    let Some(context) = active_request_context_for_completion(state, completion_handle) else {
        return;
    };
    let message = if error.is_empty() {
        "worker execution failed".to_string()
    } else {
        error
    };
    emit_completion_result(
        state,
        context.request_id,
        context.completion_token,
        context.request_context_handle,
        context.wait_until_count,
        Err(PlatformError::runtime(message)),
    );
}

fn emit_completion_result(
    state: &mut OpState,
    request_id: CompactToken,
    completion_token: CompactToken,
    request_context_handle: u32,
    wait_until_count: usize,
    result: Result<WorkerOutput>,
) {
    if wait_until_count == 0 && request_context_handle > 0 {
        clear_memory_handles(state, request_context_handle);
    }
    let _ = emit_isolate_event(
        state,
        IsolateEventPayload::Completion {
            request_id,
            completion_token,
            wait_until_count,
            completed_stream_body: None,
            body_permit: None,
            known_content_type: None,
            finished_at: None,
            result,
        },
    );
}

pub(crate) fn op_request_wait_until_finish(state: &mut OpState, completion_handle: u32) -> bool {
    let Some(context) = state
        .borrow_mut::<ActiveRequestContextHandles>()
        .mark_wait_until_done(completion_handle)
    else {
        return false;
    };
    let request_context_handle = context.request_context_handle;
    if request_context_handle > 0 {
        clear_memory_handles(state, request_context_handle);
    }
    let _ = emit_isolate_event(
        state,
        IsolateEventPayload::WaitUntilDone {
            request_id: context.request_id.to_string(),
            completion_token: context.completion_token.to_string(),
        },
    );
    true
}

/// Start streaming and return whether the first chunk was admitted with the headers.
pub(crate) fn op_response_start(
    state: &mut OpState,
    completion_handle: u32,
    status: u16,
    headers_handle: u32,
    static_body: Option<JsBuffer>,
) -> bool {
    let headers = state
        .borrow_mut::<HttpPreparedHeaders>()
        .take(headers_handle)
        .unwrap_or_default();
    let Some(context) = active_request_context_for_completion(state, completion_handle) else {
        return false;
    };

    let first_chunk = static_body.and_then(|body| try_admit_response_chunk(state, body.into_vec()));
    let admitted = first_chunk.is_some();
    emit_isolate_event(
        state,
        IsolateEventPayload::ResponseStart {
            request_id: context.request_id.to_string(),
            completion_token: context.completion_token.to_string(),
            status,
            headers: crate::web::sorted_headers(headers),
            first_chunk,
        },
    )
    .is_ok()
        && admitted
}

fn try_admit_complete_body(
    state: &OpState,
    body: Vec<u8>,
) -> Option<(Bytes, tokio::sync::OwnedSemaphorePermit)> {
    let limits = state.borrow::<RuntimeExecutionLimits>();
    if body.is_empty()
        || body.len()
            > limits
                .max_response_body_bytes
                .min(response_chunk_limit(limits))
    {
        return None;
    }
    let permit = limits
        .response_byte_budget
        .clone()
        .try_acquire_many_owned(body.len() as u32)
        .ok()?;
    Some((Bytes::from(body), permit))
}

fn try_admit_response_chunk(state: &OpState, body: Vec<u8>) -> Option<Bytes> {
    let (bytes, permit) = try_admit_complete_body(state, body)?;
    Some(admitted_response_chunk(bytes, permit))
}

fn response_chunk_limit(limits: &RuntimeExecutionLimits) -> usize {
    limits.max_buffered_response_bytes.min(64 * 1024)
}

fn admitted_response_chunk(bytes: Bytes, permit: tokio::sync::OwnedSemaphorePermit) -> Bytes {
    Bytes::from_owner(BufferedResponseChunk {
        bytes,
        _permit: permit,
    })
}

struct BufferedResponseChunk {
    bytes: Bytes,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for BufferedResponseChunk {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

struct ResponseSink {
    context: ActiveRequestContext,
    limits: RuntimeExecutionLimits,
    sender: Rc<dyn Fn(IsolateEventPayload) -> bool>,
    canceled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl ResponseSink {
    fn new(state: &OpState, completion: u32) -> Result<Self> {
        let missing = || PlatformError::runtime("response request context is unavailable");
        let context =
            active_request_context_for_completion(state, completion).ok_or_else(missing)?;
        let request = state
            .borrow::<RequestSecretContexts>()
            .get(context.request_context_handle)
            .ok_or_else(missing)?;
        let (canceled, notify) = request.cancellation();
        Ok(Self {
            context,
            limits: state.borrow::<RuntimeExecutionLimits>().clone(),
            sender: state.borrow::<IsolateEventSender>().0.clone(),
            canceled,
            notify,
        })
    }

    async fn until_canceled<T>(
        &self,
        task: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let canceled = || PlatformError::runtime("response request was canceled");
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.canceled.load(Ordering::SeqCst) {
            return Err(canceled());
        }
        tokio::select! { biased; _ = notified => Err(canceled()), result = task => result }
    }

    async fn write(&self, mut bytes: Bytes) -> Result<()> {
        let max_chunk = response_chunk_limit(&self.limits);
        while !bytes.is_empty() {
            let len = bytes.len().min(max_chunk);
            let permit = self
                .limits
                .response_byte_budget
                .clone()
                .acquire_many_owned(len as u32)
                .await
                .map_err(|_| PlatformError::internal("response byte budget closed"))?;
            // Unknown slices may retain an allocation larger than their payload.
            let owned = Vec::from(bytes.split_to(len)).into_boxed_slice().into();
            self.send_chunk(admitted_response_chunk(owned, permit))
                .await?;
        }
        Ok(())
    }

    async fn write_owned(&self, bytes: Bytes) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        // Every slice retains the entire allocation. Charge it once until the
        // final slice is released, and fall back to bounded chunks under pressure.
        let permit = u32::try_from(bytes.len()).ok().and_then(|len| {
            self.limits
                .response_byte_budget
                .clone()
                .try_acquire_many_owned(len)
                .ok()
        });
        let Some(permit) = permit else {
            return self.write(bytes).await;
        };
        let mut admitted = admitted_response_chunk(bytes, permit);
        let max_chunk = response_chunk_limit(&self.limits);
        while !admitted.is_empty() {
            self.send_chunk(admitted.split_to(admitted.len().min(max_chunk)))
                .await?;
        }
        Ok(())
    }

    async fn send_chunk(&self, chunk: Bytes) -> Result<()> {
        let (reply, ack) = oneshot::channel();
        if !(self.sender)(IsolateEventPayload::ResponseChunk {
            request_id: self.context.request_id.to_string(),
            completion_token: self.context.completion_token.to_string(),
            chunk,
            reply,
        }) {
            return Err(PlatformError::internal(
                "runtime response stream is unavailable",
            ));
        }
        ack.await
            .map_err(|_| PlatformError::internal("response stream acknowledgment channel closed"))?
    }
}

pub(crate) async fn op_response_write(
    state: Rc<RefCell<OpState>>,
    completion: u32,
    chunk: JsBuffer,
) -> std::result::Result<(), OpError> {
    let sink = ResponseSink::new(&state.borrow(), completion).map_err(js_error)?;
    sink.until_canceled(sink.write_owned(chunk.into_vec().into_boxed_slice().into()))
        .await
        .map_err(js_error)
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ForwardSource {
    Response(u32),
    Prepared(u32),
    Incoming(u32),
    Blob(String),
}

pub(crate) async fn op_response_forward(
    state: Rc<RefCell<OpState>>,
    completion: u32,
    source: ForwardSource,
    streaming: bool,
    limit: usize,
) -> std::result::Result<u32, OpError> {
    let (sink, mut bodies) = {
        let state = state.borrow();
        (
            ResponseSink::new(&state, completion).map_err(js_error)?,
            state.borrow::<HttpPreparedBodies>().clone(),
        )
    };
    let limit = limit.min(sink.limits.max_response_body_bytes);
    match source {
        ForwardSource::Response(handle) => {
            let mut read = {
                let state = state.borrow();
                ResponseRead::begin(&state, handle)
                    .ok_or_else(|| OpError::new("Upstream response is unavailable"))?
            };
            let upstream = read.upstream.as_mut().unwrap();
            let forward = async {
                let mut buffered = Vec::new();
                while let Some(chunk) = upstream.chunk().await.map_err(|e| {
                    PlatformError::runtime(format!("error reading a host fetch body: {e}"))
                })? {
                    if streaming {
                        sink.write(chunk).await?;
                    } else {
                        if chunk.len() > limit - buffered.len() {
                            return Err(PlatformError::runtime(format!(
                                "response body exceeded max_response_body_bytes ({limit} bytes)"
                            )));
                        }
                        buffered.extend_from_slice(&chunk);
                    }
                }
                Ok(if streaming {
                    0
                } else {
                    bodies
                        .try_insert_owned(buffered)
                        .map_err(|error| PlatformError::runtime(error.to_string()))?
                })
            };
            sink.until_canceled(async {
                tokio::select! {
                    biased;
                    _ = &mut read.canceled => Err(PlatformError::runtime("Host fetch body was canceled")),
                    result = forward => result,
                }
            })
            .await
            .map_err(js_error)
        }
        ForwardSource::Prepared(handle) => {
            let body = bodies
                .take_prepared(handle)
                .ok_or_else(|| OpError::new("Prepared body is unavailable"))?;
            sink.until_canceled(async {
                if streaming {
                    if body.exact_backing {
                        sink.write_owned(body.bytes).await?;
                    } else {
                        sink.write(body.bytes).await?;
                    }
                    Ok(0)
                } else {
                    if body.bytes.len() > limit {
                        return Err(PlatformError::runtime(format!(
                            "response body exceeded max_response_body_bytes ({limit} bytes)"
                        )));
                    }
                    bodies
                        .insert(body)
                        .map_err(|error| PlatformError::runtime(error.to_string()))
                }
            })
            .await
            .map_err(js_error)
        }
        ForwardSource::Blob(id) => {
            let blob = crate::web::get_blob(&mut state.borrow_mut(), &id)?;
            sink.until_canceled(async {
                if streaming {
                    let mut offset = 0usize;
                    while offset < blob.len {
                        let chunk = blob.chunk(offset);
                        offset += chunk.len();
                        sink.write(chunk).await?;
                    }
                    Ok(0)
                } else {
                    if blob.len > limit {
                        return Err(PlatformError::runtime(format!(
                            "response body exceeded max_response_body_bytes ({limit} bytes)"
                        )));
                    }
                    let bytes = blob
                        .collect()
                        .map_err(|error| PlatformError::runtime(error.to_string()))?;
                    bodies
                        .try_insert(bytes)
                        .map_err(|error| PlatformError::runtime(error.to_string()))
                }
            })
            .await
            .map_err(js_error)
        }
        ForwardSource::Incoming(handle) => {
            let stream = state
                .borrow()
                .borrow::<RequestBodyStreams>()
                .get(handle)
                .cloned()
                .ok_or_else(|| OpError::new("Request stream unavailable"))?;
            let forward = async {
                let canceled = stream.canceled_notify.notified();
                tokio::pin!(canceled);
                canceled.as_mut().enable();
                let mut receiver = stream.receiver.lock().await;
                let mut buffered = Vec::new();
                loop {
                    if stream.is_canceled() {
                        return Err(PlatformError::runtime("request body stream canceled"));
                    }
                    let chunk = tokio::select! {
                        biased;
                        _ = &mut canceled => return Err(PlatformError::runtime("request body stream canceled")),
                        chunk = receiver.recv() => chunk,
                    };
                    let Some(chunk) = chunk else { break };
                    let chunk = chunk.map_err(PlatformError::runtime)?;
                    let previous = stream.bytes_read.fetch_add(chunk.len(), Ordering::SeqCst);
                    if previous.saturating_add(chunk.len()) > stream.max_bytes {
                        return Err(PlatformError::runtime(format!(
                            "request body exceeded max_request_body_bytes ({} bytes)",
                            stream.max_bytes
                        )));
                    }
                    if streaming {
                        sink.write(chunk).await?;
                    } else {
                        if chunk.len() > limit - buffered.len() {
                            return Err(PlatformError::runtime(format!(
                                "response body exceeded max_response_body_bytes ({limit} bytes)"
                            )));
                        }
                        buffered.extend_from_slice(&chunk);
                    }
                }
                Ok(if streaming {
                    0
                } else {
                    bodies
                        .try_insert_owned(buffered)
                        .map_err(|error| PlatformError::runtime(error.to_string()))?
                })
            };
            sink.until_canceled(forward).await.map_err(js_error)
        }
    }
}
