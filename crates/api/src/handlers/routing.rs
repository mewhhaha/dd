use super::*;
pub async fn handle_private_request<B>(
    state: AppState,
    request: Request<B>,
) -> Response<ResponseBody>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    if request_may_run_while_draining(request.method(), request.uri().path()) {
        return respond(route_private_request(state, request).await);
    }
    let Some(active_request) = state.operations.try_begin_request() else {
        return respond(Err(PlatformError::overloaded("service is draining").into()));
    };
    track_response(
        respond(route_private_request(state, request).await),
        active_request,
    )
}

pub(crate) enum PublicRequestStart {
    Ready(Response<ResponseBody>),
    DirectStream {
        stream: runtime::PendingDirectStream,
        response_headers: HeaderMap,
        active_request: ActiveRequestGuard,
    },
    Slow {
        future: Pin<Box<dyn std::future::Future<Output = Response<ResponseBody>> + Send>>,
        allow_affinity: bool,
    },
}

pub(crate) fn start_public_request<B>(state: &AppState, request: Request<B>) -> PublicRequestStart
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let method = request.method();
    let path = request.uri().path();
    if request_may_run_while_draining(method, path) {
        return PublicRequestStart::Slow {
            future: Box::pin(handle_public_request(state.clone(), request)),
            allow_affinity: false,
        };
    }
    let Some(active_request) = state.operations.try_begin_request() else {
        return PublicRequestStart::Ready(respond(Err(PlatformError::overloaded(
            "service is draining",
        )
        .into())));
    };
    let single_host_header = request.headers().len() == 1 && request.headers().contains_key(HOST);
    if (*method == Method::GET && matches!(path, "/healthz" | "/readyz"))
        || (*method == Method::POST && path == "/v1/deploy")
        || public_route_is_reserved(path)
        || (!single_host_header && is_websocket_upgrade(request.headers()))
        || !request_method_forbids_body(method)
        || !request.body().is_end_stream()
    {
        let state = state.clone();
        return PublicRequestStart::Slow {
            future: Box::pin(async move {
                track_response(
                    respond(route_public_request(state, request).await),
                    active_request,
                )
            }),
            allow_affinity: false,
        };
    }
    // Extract and drop `Request<B>` synchronously before Hyper's `poll_read`
    // immediately calls `poll_read_keep_alive` -> `read_buf.reserve(8192)`, so
    // `BytesMut` sees `is_unique() == true` and reclaims the 8 KiB read buffer
    // in place without allocating. Clearing `parts.headers` releases all header
    // `Bytes` references synchronously while retaining the HeaderMap backing
    // buffers for the outgoing response.
    let (mut parts, body) = request.into_parts();
    drop(body);
    let prepared = invocation::prepare_public_get_sync(state, &parts, single_host_header);
    let mut response_headers = std::mem::take(&mut parts.headers);
    if response_headers.capacity() > 32 {
        response_headers = HeaderMap::new();
    } else {
        response_headers.clear();
    }
    drop(parts);
    match prepared {
        Ok(invocation::PreparedInvocation::Direct(response)) => {
            PublicRequestStart::Ready(track_response(response, active_request))
        }
        Ok(invocation::PreparedInvocation::Run {
            invoke_span,
            target: runtime::InvocationTarget::Public(route),
            invocation,
            request_body_stream: None,
            cache_deployment: None,
        }) if invoke_span.is_disabled() => {
            match state
                .runtime
                .try_start_direct_public_stream(route, invocation)
            {
                Ok(stream) => PublicRequestStart::DirectStream {
                    stream,
                    response_headers,
                    active_request,
                },
                Err((route, invocation)) => {
                    let state = state.clone();
                    let fallback = invocation::PreparedInvocation::Run {
                        invoke_span,
                        target: runtime::InvocationTarget::Public(route),
                        invocation,
                        request_body_stream: None,
                        cache_deployment: None,
                    };
                    PublicRequestStart::Slow {
                        future: Box::pin(async move {
                            track_response(
                                respond(execute_prepared_invocation(state, fallback).await),
                                active_request,
                            )
                        }),
                        allow_affinity: true,
                    }
                }
            }
        }
        Ok(prepared) => {
            let allow_affinity = matches!(
                &prepared,
                invocation::PreparedInvocation::Run {
                    cache_deployment: None,
                    request_body_stream: None,
                    ..
                }
            );
            let state = state.clone();
            PublicRequestStart::Slow {
                future: Box::pin(async move {
                    track_response(
                        respond(execute_prepared_invocation(state, prepared).await),
                        active_request,
                    )
                }),
                allow_affinity,
            }
        }
        Err(error) => {
            PublicRequestStart::Ready(track_response(respond(Err(error)), active_request))
        }
    }
}

pub async fn handle_public_request<B>(
    state: AppState,
    request: Request<B>,
) -> Response<ResponseBody>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    if request_may_run_while_draining(request.method(), request.uri().path()) {
        return Box::pin(async move { respond(route_public_request(state, request).await) }).await;
    }
    let Some(active_request) = state.operations.try_begin_request() else {
        return respond(Err(PlatformError::overloaded("service is draining").into()));
    };
    track_response(
        respond(route_public_request(state, request).await),
        active_request,
    )
}

async fn route_private_request<B>(
    state: AppState,
    mut request: Request<B>,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let path = request.uri().path().to_string();
    if request.method() == Method::GET && path == "/healthz" {
        return Ok(json_response(
            StatusCode::OK,
            &serde_json::json!({"ok": true}),
        )?);
    }
    if request.method() == Method::GET && path == "/readyz" {
        return readiness_response(&state).await;
    }
    if private_route_requires_auth(&path)
        && !private_request_is_authorized(&state, request.headers())
    {
        return Ok(private_auth_response());
    }
    if request.method() == Method::GET && path == "/v1/admin/status" {
        return observability::status_response(&state).await;
    }
    if request.method() == Method::GET && path == "/metrics" {
        return observability::metrics_response(&state).await;
    }
    if request.method() == Method::POST && path == "/v1/admin/drain" {
        state.operations.begin_drain();
        let timeout = std::time::Duration::from_secs(20);
        let started_at = std::time::Instant::now();
        let requests_drained = state.operations.wait_for_drain(timeout).await;
        let runtime_drained = state
            .runtime
            .wait_for_quiescence(timeout.saturating_sub(started_at.elapsed()))
            .await;
        let drained = requests_drained && runtime_drained;
        return Ok(json_response(
            StatusCode::OK,
            &serde_json::json!({
                "ok": true,
                "draining": true,
                "drained": drained,
                "requests_drained": requests_drained,
                "runtime_drained": runtime_drained,
                "active_requests": state.operations.active_requests(),
                "active_control_operations": state.operations.active_control_operations(),
            }),
        )?);
    }
    if request.method() == Method::POST && path == "/v1/admin/resume" {
        if !state.operations.resume() {
            return Err(PlatformError::conflict(
                "service shutdown is in progress and cannot be resumed",
            )
            .into());
        }
        return Ok(json_response(
            StatusCode::OK,
            &serde_json::json!({"ok": true, "draining": false}),
        )?);
    }
    if request.method() == Method::POST && path == "/v1/admin/checkpoint" {
        return observability::checkpoint_response(&state).await;
    }
    if request.method() == Method::GET && path == "/v1/admin/deployments" {
        let worker = query_parameter(request.uri(), "worker");
        let response = DeploymentListResponse {
            ok: true,
            deployments: state.runtime.deployments(worker.as_deref()).await?,
        };
        return Ok(json_response(StatusCode::OK, &response)?);
    }
    if request.method() == Method::GET && path == "/v1/admin/deployment" {
        let deployment_id = query_parameter(request.uri(), "id")
            .ok_or_else(|| PlatformError::bad_request("missing deployment id"))?;
        let response = DeploymentInspectResponse {
            ok: true,
            deployment: state.runtime.deployment(&deployment_id).await?,
        };
        return Ok(json_response(StatusCode::OK, &response)?);
    }
    if request.method() == Method::POST && path == "/v1/admin/undeploy" {
        let (payload, _upload_permit): (WorkerNameRequest, _) =
            read_control_json_body(&state, request.into_body()).await?;
        let worker = validate_worker_name(&payload.worker)?;
        state.runtime.undeploy(worker.clone()).await?;
        return Ok(json_response(
            StatusCode::OK,
            &UndeployResponse { ok: true, worker },
        )?);
    }
    if request.method() == Method::POST && path == "/v1/admin/rollback" {
        let (payload, _upload_permit): (RollbackRequest, _) =
            read_control_json_body(&state, request.into_body()).await?;
        let worker = validate_worker_name(&payload.worker)?;
        if payload.deployment_id.trim().is_empty() {
            return Err(PlatformError::bad_request("deployment id must not be empty").into());
        }
        let deployment_id = state
            .runtime
            .rollback(worker.clone(), payload.deployment_id)
            .await?;
        return Ok(json_response(
            StatusCode::OK,
            &RollbackResponse {
                ok: true,
                worker,
                deployment_id,
            },
        )?);
    }
    if request.method() == Method::POST && path == "/v1/deploy" {
        let (payload, upload_permit): (DeployRequest, _) =
            read_control_json_body(&state, request.into_body()).await?;
        let response = deploy_admitted_worker(state, payload, upload_permit).await?;
        return Ok(json_response(StatusCode::OK, &response)?);
    }
    if request.method() == Method::POST && path == "/v1/admin/tokens" {
        let (payload, _upload_permit): (DeployTokenMintRequest, _) =
            read_control_json_body(&state, request.into_body()).await?;
        let response = mint_deploy_token(state, payload).await?;
        return Ok(json_response(StatusCode::OK, &response)?);
    }
    if request.method() == Method::GET && path == "/v1/admin/tokens" {
        let response = list_tokens(state).await?;
        return Ok(json_response(StatusCode::OK, &response)?);
    }
    if let Some(token_id) = token_id_from_path(&path) {
        if request.method() == Method::GET {
            let response = get_token(state, token_id).await?;
            return Ok(json_response(StatusCode::OK, &response)?);
        }
        if request.method() == Method::DELETE {
            let response = delete_token(state, token_id).await?;
            return Ok(json_response(StatusCode::OK, &response)?);
        }
    }
    if path == "/v1/invoke" || path.starts_with("/v1/invoke/") {
        let ws_upgrade = if is_websocket_upgrade(request.headers()) {
            Some(prepare_websocket_upgrade(&mut request)?)
        } else {
            None
        };
        return invoke_worker_private(state, request, ws_upgrade).await;
    }
    Err(PlatformError::not_found("not found").into())
}

async fn route_public_request<B>(
    state: AppState,
    mut request: Request<B>,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let path = request.uri().path();
    if request.method() == Method::GET && path == "/healthz" {
        return Ok(json_response(
            StatusCode::OK,
            &serde_json::json!({"ok": true}),
        )?);
    }
    if request.method() == Method::GET && path == "/readyz" {
        return Box::pin(readiness_response(&state)).await;
    }
    if request.method() == Method::POST && path == "/v1/deploy" {
        return Box::pin(handle_public_deploy(state, request)).await;
    }
    if public_route_is_reserved(path) {
        return Err(PlatformError::not_found("not found").into());
    }
    let ws_upgrade = if is_websocket_upgrade(request.headers()) {
        Some(prepare_websocket_upgrade(&mut request)?)
    } else {
        None
    };
    invoke_worker_public(state, request, ws_upgrade).await
}

async fn handle_public_deploy<B>(
    state: AppState,
    request: Request<B>,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let token = bearer_token_from_headers(request.headers())
        .ok_or_else(|| PlatformError::unauthorized("public deploy requires a token"))?
        .to_string();
    state.deploy_tokens.preflight(&token).await?;
    let (payload, upload_permit): (DeployRequest, _) =
        read_control_json_body(&state, request.into_body()).await?;
    validate_deploy_request(&payload)?;
    state
        .deploy_tokens
        .authorize_deploy(&token, &payload)
        .await?;
    let response = deploy_admitted_worker(state, payload, upload_permit).await?;
    Ok(json_response(StatusCode::OK, &response)?)
}

async fn readiness_response(state: &AppState) -> ApiResult<Response<ResponseBody>> {
    let runtime = state.runtime.readiness().await;
    let ready = state.operations.is_ready() && runtime.ready;
    json_response(
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        &serde_json::json!({
            "ok": ready,
            "ready": ready,
            "draining": state.operations.is_draining(),
            "shutting_down": state.operations.is_shutting_down(),
            "active_requests": state.operations.active_requests(),
            "runtime_ready": runtime.runtime_ready,
            "migrations_ready": runtime.migrations_ready,
            "storage_ready": runtime.storage_ready,
            "worker_restoration_ready": runtime.worker_restoration_ready,
            "restore_failure_count": runtime.restore_failure_count,
            "failed_components": runtime.failed_components,
        }),
    )
    .map_err(Into::into)
}

fn request_may_run_while_draining(method: &Method, path: &str) -> bool {
    (*method == Method::GET
        && matches!(
            path,
            "/healthz" | "/readyz" | "/v1/admin/status" | "/metrics"
        ))
        || (*method == Method::POST
            && matches!(
                path,
                "/v1/admin/drain" | "/v1/admin/resume" | "/v1/admin/checkpoint"
            ))
}

async fn deploy_admitted_worker(
    state: AppState,
    payload: DeployRequest,
    upload_permit: tokio::sync::OwnedSemaphorePermit,
) -> ApiResult<DeployResponse> {
    // Accepted deployments finish on disconnect. Keep their upload reservation
    // with that work until validation and persistence complete.
    let active_work = state.operations.retain_control_operation();
    tokio::spawn(async move {
        let _active_work = active_work;
        let _upload_permit = upload_permit;
        deploy_worker(state, payload).await
    })
    .await
    .map_err(|error| PlatformError::internal(format!("deployment task failed: {error}")))?
}

pub async fn deploy_worker(state: AppState, payload: DeployRequest) -> ApiResult<DeployResponse> {
    let name = validate_deploy_request(&payload)?;
    let span = tracing::info_span!("http.deploy", worker.name = %name);
    async move {
        let deployment_id = state
            .runtime
            .deploy_with_bundle_config_lifecycle_and_server_modules(
                name.clone(),
                payload.source,
                payload.config,
                payload.assets,
                payload.server_modules,
                payload.asset_headers,
                payload.temporary,
            )
            .await?;
        tracing::info!(deployment_id = %deployment_id, "worker deployed");

        Ok(DeployResponse {
            ok: true,
            worker: name,
            deployment_id,
        })
    }
    .instrument(span)
    .await
}

fn validate_deploy_request(payload: &DeployRequest) -> ApiResult<String> {
    let name = validate_worker_name(&payload.name)?;

    validate_deploy_bindings(&payload.config.bindings)?;
    validate_internal_config(&payload.config.internal)?;
    Ok(name)
}

pub async fn mint_deploy_token(
    state: AppState,
    payload: DeployTokenMintRequest,
) -> ApiResult<DeployTokenMintResponse> {
    let response = state.deploy_tokens.mint(payload).await?;
    Ok(response)
}

pub async fn list_tokens(state: AppState) -> ApiResult<DeployTokenListResponse> {
    let response = state.deploy_tokens.list().await?;
    Ok(response)
}

pub async fn get_token(state: AppState, id: &str) -> ApiResult<DeployTokenGetResponse> {
    let response = state.deploy_tokens.get(id).await?;
    Ok(response)
}

pub async fn delete_token(state: AppState, id: &str) -> ApiResult<DeployTokenDeleteResponse> {
    let response = state.deploy_tokens.delete(id).await?;
    Ok(response)
}

fn token_id_from_path(path: &str) -> Option<&str> {
    let id = path.strip_prefix("/v1/admin/tokens/")?;
    if id.is_empty() || id.contains('/') {
        return None;
    }
    Some(id)
}

fn query_parameter(uri: &http::Uri, name: &str) -> Option<String> {
    url::form_urlencoded::parse(uri.query()?.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
}
