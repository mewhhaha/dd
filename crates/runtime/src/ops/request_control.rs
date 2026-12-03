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
        request,
        parent_canceled,
        parent_notify,
    ) = {
        let mut op_state = state.borrow_mut();
        let headers = op_state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(headers_handle)
            .unwrap_or_default();
        let body = op_state
            .borrow_mut::<HttpPreparedBodies>()
            .take(body_handle)
            .unwrap_or_default();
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
        let subrequest_id = format!(
            "{}:service:{}",
            caller_request_id,
            SERVICE_FETCH_REQUEST_SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let request = WorkerInvocation {
            method,
            url,
            headers,
            body: Vec::from(body),
            request_id: subrequest_id,
        };
        (
            op_state.borrow::<HttpPreparedHeaders>().clone(),
            op_state.borrow::<HttpPreparedBodies>().clone(),
            op_state.borrow::<ServiceFetchAborts>().clone(),
            op_state
                .borrow::<crate::service::RuntimeFastCommandSender>()
                .clone(),
            owner_worker,
            owner_generation,
            target_worker,
            request,
            parent_canceled,
            parent_notify,
        )
    };

    let (cancel_tx, cancel_rx) = oneshot::channel();
    let (reply_tx, reply_rx) = oneshot::channel();
    let generation = aborts.insert(call_id, cancel_tx)?;
    let _abort_guard = ServiceFetchAbortGuard {
        aborts,
        call_id,
        generation,
    };
    let cancellation = ServiceFetchCancellation::new(cancel_rx, parent_canceled, parent_notify);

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
    let body_handle = prepared_bodies.try_insert_owned(output.body)?;
    let headers_handle = prepared_headers.insert(output.headers);
    let boundary = current_time_boundary();
    Ok(ServiceFetchReply {
        status: output.status,
        headers_handle,
        body_handle,
        boundary_now_ms: boundary.now_ms,
        boundary_perf_ms: boundary.perf_ms,
    })
}
