use super::*;
use runtime::{FrontCacheDeployment, InvocationTarget};
use std::{borrow::Cow, ops::Range};
pub(crate) async fn handle_dev_worker_request<B>(
    state: AppState,
    request: Request<B>,
    worker_name: String,
) -> Response<ResponseBody>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let Some(active_request) = state.operations.try_begin_request() else {
        return respond(Err(PlatformError::overloaded("service is draining").into()));
    };
    let response = async {
        let mut request = request;
        let url = match request.headers_mut().remove("x-dd-dev-request-url") {
            Some(value) => value
                .to_str()
                .map_err(|error| {
                    PlatformError::bad_request(format!("invalid dev request URL header: {error}"))
                })?
                .to_string(),
            None => format!(
                "http://{}{}",
                request
                    .headers()
                    .get(HOST)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("localhost"),
                request.uri()
            ),
        };
        let original_url = url::Url::parse(&url).map_err(|error| {
            PlatformError::bad_request(format!("invalid dev request URL {url:?}: {error}"))
        })?;
        if !matches!(original_url.scheme(), "http" | "https") || original_url.host_str().is_none() {
            return Err(
                PlatformError::bad_request(format!("unsupported dev request URL {url:?}")).into(),
            );
        }
        let host = match request.headers_mut().remove("x-dd-dev-request-host") {
            Some(host) => host,
            None => HeaderValue::from_str(
                &original_url[url::Position::BeforeHost..url::Position::AfterPort],
            )
            .map_err(|error| {
                PlatformError::bad_request(format!("invalid dev request host in {url:?}: {error}"))
            })?,
        };
        request.headers_mut().insert(HOST, host);
        let ws_upgrade = if is_websocket_upgrade(request.headers()) {
            Some(prepare_websocket_upgrade(&mut request)?)
        } else {
            None
        };
        let (parts, body) = request.into_parts();
        if ws_upgrade.is_some() {
            return websocket::invoke_worker_websocket_with_target(
                state,
                parts,
                body,
                worker_name,
                url,
                ws_upgrade,
            )
            .await;
        }
        invoke_worker_with_target(
            state,
            parts,
            body,
            worker_name,
            WorkerRequestUrl::from(url),
            false,
        )
        .await
    }
    .await;
    track_response(respond(response), active_request)
}

pub async fn invoke_worker_private<B>(
    state: AppState,
    request: Request<B>,
    ws_upgrade: Option<PreparedWebSocketUpgrade>,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    if ws_upgrade.is_some() {
        return invoke_worker_websocket_private(state, request, ws_upgrade).await;
    }
    let (parts, body) = request.into_parts();
    let (worker_name, url) =
        parse_invoke_request_uri(parts.uri.path(), parts.uri.path_and_query())?;
    invoke_worker_with_target(
        state,
        parts,
        body,
        worker_name,
        WorkerRequestUrl::from(url),
        false,
    )
    .await
}

pub async fn invoke_worker_public<B>(
    state: AppState,
    request: Request<B>,
    ws_upgrade: Option<PreparedWebSocketUpgrade>,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let (parts, body) = request.into_parts();
    let host = request_host_for_matching(&parts.headers, &parts.uri)
        .ok_or_else(|| PlatformError::not_found("not found"))?;
    let worker_name = parse_worker_from_host_cow(host, &state.public_base_domain)?;
    if ws_upgrade.is_some() {
        ensure_public_worker(&state, &worker_name)?;
        drop(worker_name);
        return Box::pin(invoke_worker_websocket_public(
            state,
            Request::from_parts(parts, body),
            ws_upgrade,
        ))
        .await;
    }
    let url = public_request_target_for_host(host.trim(), &parts.uri);
    let max_body_bytes = state.invoke_max_body_bytes;
    validate_request_body_headers(&parts.method, &parts.headers, max_body_bytes)?;
    let (buffered_body, request_body_stream) = if request_method_forbids_body(&parts.method) {
        if !body.is_end_stream() {
            drop(worker_name);
            Box::pin(drain_forbidden_request_body(
                &parts.method,
                body,
                max_body_bytes,
            ))
            .await?;
            let host = request_host_for_matching(&parts.headers, &parts.uri)
                .ok_or_else(|| PlatformError::not_found("not found"))?;
            let worker_name = parse_worker_from_host_cow(host, &state.public_base_domain)?;
            let prepared = prepare_invocation(
                &state,
                &parts,
                WorkerTargetSpec::Public(&worker_name),
                url,
                Vec::new(),
                None,
            )?;
            drop(worker_name);
            drop(parts);
            return execute_prepared_invocation(state, prepared).await;
        }
        drop(body);
        (Vec::new(), None)
    } else if body.is_end_stream() {
        drop(body);
        (Vec::new(), None)
    } else if body
        .size_hint()
        .exact()
        .and_then(|n| usize::try_from(n).ok())
        .is_some_and(|n| n <= MAX_BUFFERED_HYPER_DIRECT_BODY_BYTES && n <= max_body_bytes)
    {
        drop(worker_name);
        let buffered = collect_buffered_request_body(body, max_body_bytes).await?;
        let host = request_host_for_matching(&parts.headers, &parts.uri)
            .ok_or_else(|| PlatformError::not_found("not found"))?;
        let worker_name = parse_worker_from_host_cow(host, &state.public_base_domain)?;
        let prepared = prepare_invocation(
            &state,
            &parts,
            WorkerTargetSpec::Public(&worker_name),
            url,
            buffered,
            None,
        )?;
        drop(worker_name);
        drop(parts);
        return execute_prepared_invocation(state, prepared).await;
    } else {
        let (budget, chunk_bytes) = state.runtime.request_body_budget();
        (
            Vec::new(),
            Some(build_request_body_stream(
                body,
                max_body_bytes,
                budget,
                chunk_bytes,
            )),
        )
    };
    let prepared = prepare_invocation(
        &state,
        &parts,
        WorkerTargetSpec::Public(&worker_name),
        url,
        buffered_body,
        request_body_stream,
    )?;
    drop(worker_name);
    drop(parts);
    execute_prepared_invocation(state, prepared).await
}

async fn invoke_worker_with_target<B>(
    state: AppState,
    parts: http::request::Parts,
    body: B,
    worker_name: String,
    url: WorkerRequestUrl,
    require_public_worker: bool,
) -> ApiResult<Response<ResponseBody>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let max_body_bytes = state.invoke_max_body_bytes;
    validate_request_body_headers(&parts.method, &parts.headers, max_body_bytes)?;
    let request_body_stream = if request_method_forbids_body(&parts.method) {
        if !body.is_end_stream() {
            Box::pin(drain_forbidden_request_body(
                &parts.method,
                body,
                max_body_bytes,
            ))
            .await?;
        }
        None
    } else {
        let (budget, chunk_bytes) = state.runtime.request_body_budget();
        Some(build_request_body_stream(
            body,
            max_body_bytes,
            budget,
            chunk_bytes,
        ))
    };
    let target_spec = if require_public_worker {
        WorkerTargetSpec::Public(&worker_name)
    } else {
        WorkerTargetSpec::Private(worker_name)
    };
    let prepared = prepare_invocation(
        &state,
        &parts,
        target_spec,
        url,
        Vec::new(),
        request_body_stream,
    )?;
    drop(parts);
    execute_prepared_invocation(state, prepared).await
}

enum WorkerTargetSpec<'a> {
    Public(&'a str),
    Private(String),
}

impl WorkerTargetSpec<'_> {
    fn worker_name(&self) -> &str {
        match self {
            Self::Public(name) => name,
            Self::Private(name) => name.as_str(),
        }
    }
}

pub(super) fn prepare_public_get_sync(
    state: &AppState,
    parts: &http::request::Parts,
    single_host_header: bool,
) -> ApiResult<PreparedInvocation> {
    let host = request_host_for_matching(&parts.headers, &parts.uri)
        .ok_or_else(|| PlatformError::not_found("not found"))?;
    let worker_name = parse_worker_from_host_cow(host, &state.public_base_domain)?;
    let (method_buf, url_buf, request_id_buf) = runtime::worker_http::take_request_strings();
    let url = public_request_target_for_host_into(host.trim(), &parts.uri, url_buf);
    if !single_host_header {
        validate_request_body_headers(&parts.method, &parts.headers, state.invoke_max_body_bytes)?;
    }
    prepare_invocation_with_buffers(
        state,
        parts,
        WorkerTargetSpec::Public(&worker_name),
        url,
        Vec::new(),
        None,
        method_buf,
        request_id_buf,
    )
}

pub(crate) enum PreparedInvocation {
    Direct(Response<ResponseBody>),
    Run {
        invoke_span: Span,
        target: InvocationTarget,
        invocation: WorkerInvocation,
        request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
        cache_deployment: Option<FrontCacheDeployment>,
    },
}

const MAX_BUFFERED_HYPER_DIRECT_BODY_BYTES: usize = 64 * 1024;
const BUFFERED_HYPER_BODY_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

async fn collect_buffered_request_body<B>(body: B, max_bytes: usize) -> ApiResult<Vec<u8>>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let capacity = body
        .size_hint()
        .exact()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
        .min(MAX_BUFFERED_HYPER_DIRECT_BODY_BYTES)
        .min(max_bytes);
    let fut = async move {
        let mut collected = Vec::with_capacity(capacity);
        let mut stream = body.into_data_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                PlatformError::bad_request(format!("failed to read request body: {error}"))
            })?;
            if chunk.is_empty() {
                continue;
            }
            if collected.len().saturating_add(chunk.len()) > max_bytes {
                return Err(PlatformError::bad_request(format!(
                    "request body too large (max {max_bytes} bytes)"
                ))
                .into());
            }
            collected.extend_from_slice(&chunk);
        }
        Ok(collected)
    };
    tokio::time::timeout(BUFFERED_HYPER_BODY_READ_TIMEOUT, fut)
        .await
        .map_err(|_| PlatformError::bad_request("request body deadline exceeded"))?
}

fn prepare_invocation(
    state: &AppState,
    parts: &http::request::Parts,
    target_spec: WorkerTargetSpec<'_>,
    url: WorkerRequestUrl,
    body: Vec<u8>,
    request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
) -> ApiResult<PreparedInvocation> {
    prepare_invocation_with_buffers(
        state,
        parts,
        target_spec,
        url,
        body,
        request_body_stream,
        String::new(),
        String::new(),
    )
}

#[allow(clippy::too_many_arguments)]
fn prepare_invocation_with_buffers(
    state: &AppState,
    parts: &http::request::Parts,
    target_spec: WorkerTargetSpec<'_>,
    url: WorkerRequestUrl,
    body: Vec<u8>,
    request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
    mut method_buf: String,
    mut request_id_buf: String,
) -> ApiResult<PreparedInvocation> {
    let method = parts.method.as_str();
    let invoke_span = tracing::info_span!(
        "http.invoke",
        worker.name = %target_spec.worker_name(),
        http.method = %method,
        http.route = %parts.uri.path()
    );
    set_span_parent_from_http_headers(&invoke_span, &parts.headers);
    let _entered = (!invoke_span.is_disabled()).then(|| invoke_span.enter());

    let mut headers = runtime::worker_http::collect_request_headers(parts.headers.iter().map(
        |(name, value)| {
            let value = value.to_str().map_err(|error| {
                PlatformError::bad_request(format!("invalid header value for {name}: {error}"))
            })?;
            Ok::<_, PlatformError>((name.as_str(), value))
        },
    ))?;
    let path = url.asset_path()?;
    let host = url
        .public_authority()
        .or_else(|| request_host_for_matching(&parts.headers, &parts.uri));
    let target = match target_spec {
        WorkerTargetSpec::Public(worker_name) => {
            let route = state
                .runtime
                .public_worker_route(worker_name)
                .ok_or_else(|| PlatformError::not_found("not found"))?;
            InvocationTarget::Public(route)
        }
        WorkerTargetSpec::Private(worker_name) => InvocationTarget::Worker(worker_name),
    };
    let asset = match &target {
        InvocationTarget::Public(route) => route.resolve_asset(method, host, &path, &headers),
        InvocationTarget::Worker(worker) => state
            .runtime
            .resolve_asset(worker, method, host, &path, &headers)?,
    };
    if let Some(asset) = asset {
        return Ok(PreparedInvocation::Direct(build_direct_buffered_response(
            asset.status,
            asset.headers,
            asset.body,
        )?));
    }
    inject_current_trace_context(&mut headers);
    next_request_id_into(&mut request_id_buf);
    method_buf.clear();
    method_buf.push_str(method);

    let invocation = WorkerInvocation {
        method: method_buf,
        url: url.value,
        headers,
        body,
        request_id: request_id_buf,
    };
    tracing::debug!(request_id = %invocation.request_id, "invoke request accepted");

    let cache_deployment =
        if request_body_stream.is_none() && matches!(invocation.method.as_str(), "GET" | "HEAD") {
            let deployment = match &target {
                InvocationTarget::Public(route) => route.front_cache_deployment(),
                InvocationTarget::Worker(worker) => state.runtime.front_cache_deployment(worker),
            };
            deployment.filter(|_| is_front_cacheable_request(&invocation, false))
        } else {
            None
        };

    drop(_entered);
    Ok(PreparedInvocation::Run {
        invoke_span,
        target,
        invocation,
        request_body_stream,
        cache_deployment,
    })
}

pub(crate) async fn execute_prepared_invocation(
    state: AppState,
    prepared: PreparedInvocation,
) -> ApiResult<Response<ResponseBody>> {
    match prepared {
        PreparedInvocation::Direct(response) => Ok(response),
        PreparedInvocation::Run {
            invoke_span,
            target,
            invocation,
            request_body_stream,
            cache_deployment,
        } => {
            if invoke_span.is_disabled() {
                execute_invocation_body(
                    state,
                    target,
                    invocation,
                    request_body_stream,
                    cache_deployment,
                )
                .await
            } else {
                Box::pin(
                    execute_invocation_body(
                        state,
                        target,
                        invocation,
                        request_body_stream,
                        cache_deployment,
                    )
                    .instrument(invoke_span),
                )
                .await
            }
        }
    }
}

async fn execute_invocation_body(
    state: AppState,
    target: InvocationTarget,
    invocation: WorkerInvocation,
    request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
    cache_deployment: Option<FrontCacheDeployment>,
) -> ApiResult<Response<ResponseBody>> {
    if let Some(cache_deployment) = cache_deployment {
        return Box::pin(handle_front_cache_invocation(
            state,
            target,
            invocation,
            request_body_stream,
            cache_deployment,
        ))
        .await;
    }

    if request_body_stream.is_none()
        && let InvocationTarget::Public(route) = target
    {
        match state
            .runtime
            .try_start_direct_public_stream(route, invocation)
        {
            Ok(pending) => {
                let output = pending.await?;
                return build_worker_stream_response(output);
            }
            Err((route, invocation)) => {
                let output = state
                    .runtime
                    .invoke_stream_target(InvocationTarget::Public(route), invocation, None)
                    .await?;
                return build_worker_stream_response(output);
            }
        }
    }

    let output = state
        .runtime
        .invoke_stream_target(target, invocation, request_body_stream)
        .await?;
    build_worker_stream_response(output)
}

async fn handle_front_cache_invocation(
    state: AppState,
    target: InvocationTarget,
    invocation: WorkerInvocation,
    request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
    cache_deployment: FrontCacheDeployment,
) -> ApiResult<Response<ResponseBody>> {
    let cache_request = front_cache_request(cache_deployment.namespace(), &invocation);
    match state.runtime.cache_match(cache_request.clone()).await? {
        CacheLookup::Fresh(response) => {
            build_front_cached_response(response, &invocation.method, "HIT")
        }
        CacheLookup::StaleWhileRevalidate(response) => {
            let method = invocation.method.clone();
            spawn_front_cache_revalidation(
                state.clone(),
                target,
                invocation,
                cache_request,
                cache_deployment,
            )
            .await;
            build_front_cached_response(response, &method, "STALE")
        }
        CacheLookup::StaleIfError(stale) => {
            let method = invocation.method.clone();
            match state
                .runtime
                .invoke_target(target, invocation, request_body_stream)
                .await
            {
                Ok(output) if output.status < 500 => {
                    maybe_store_front_cache(&state, &cache_request, &cache_deployment, &output)
                        .await;
                    build_front_origin_response(output, &method, "MISS")
                }
                Ok(_) | Err(_) => build_front_cached_response(stale, &method, "STALE"),
            }
        }
        CacheLookup::Miss => {
            let method = invocation.method.clone();
            let output = state
                .runtime
                .invoke_target(target, invocation, request_body_stream)
                .await?;
            maybe_store_front_cache(&state, &cache_request, &cache_deployment, &output).await;
            build_front_origin_response(output, &method, "MISS")
        }
    }
}

const CHACHA_CONSTANTS: [u32; 4] = [0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574];

struct ThreadRequestIdRng {
    key: [u32; 8],
    nonce: [u32; 3],
    counter: u32,
    block: [u8; 64],
    offset: usize,
}

impl ThreadRequestIdRng {
    fn from_os_entropy() -> Self {
        let s0 = Uuid::new_v4().into_bytes();
        let s1 = Uuid::new_v4().into_bytes();
        let s2 = Uuid::new_v4().into_bytes();
        let mut init_key = [0u32; 8];
        for i in 0..4 {
            init_key[i] = u32::from_le_bytes(s0[i * 4..i * 4 + 4].try_into().unwrap());
            init_key[i + 4] = u32::from_le_bytes(s1[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let init_nonce = [
            u32::from_le_bytes(s2[0..4].try_into().unwrap()),
            u32::from_le_bytes(s2[4..8].try_into().unwrap()),
            u32::from_le_bytes(s2[8..12].try_into().unwrap()),
        ];
        // Mix all three OS-random UUIDs through one ChaCha20 block so every key
        // and nonce bit is uniformly derived from OS entropy.
        let seed = chacha20_block(&init_key, 0, &init_nonce);
        let mut key = [0u32; 8];
        for i in 0..8 {
            key[i] = u32::from_le_bytes(seed[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let nonce = [
            u32::from_le_bytes(seed[32..36].try_into().unwrap()),
            u32::from_le_bytes(seed[36..40].try_into().unwrap()),
            u32::from_le_bytes(seed[40..44].try_into().unwrap()),
        ];
        Self {
            key,
            nonce,
            counter: 1,
            block: [0u8; 64],
            offset: 64,
        }
    }

    fn write_uuid_into(&mut self, out: &mut String) {
        if self.offset == self.block.len() {
            if self.counter == u32::MAX {
                *self = Self::from_os_entropy();
            }
            self.block = chacha20_block(&self.key, self.counter, &self.nonce);
            self.counter += 1;
            self.offset = 0;
        }
        let bytes: [u8; 16] = self.block[self.offset..self.offset + 16]
            .try_into()
            .unwrap();
        self.offset += 16;
        let uuid = uuid::Builder::from_random_bytes(bytes).into_uuid();
        let mut encoded = [0u8; uuid::fmt::Hyphenated::LENGTH];
        out.clear();
        out.push_str(uuid.hyphenated().encode_lower(&mut encoded));
    }
}

#[inline]
fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    state[a] = state[a].wrapping_add(state[b]);
    state[d] = (state[d] ^ state[a]).rotate_left(16);
    state[c] = state[c].wrapping_add(state[d]);
    state[b] = (state[b] ^ state[c]).rotate_left(12);
    state[a] = state[a].wrapping_add(state[b]);
    state[d] = (state[d] ^ state[a]).rotate_left(8);
    state[c] = state[c].wrapping_add(state[d]);
    state[b] = (state[b] ^ state[c]).rotate_left(7);
}

fn chacha20_block(key: &[u32; 8], counter: u32, nonce: &[u32; 3]) -> [u8; 64] {
    let initial = [
        CHACHA_CONSTANTS[0],
        CHACHA_CONSTANTS[1],
        CHACHA_CONSTANTS[2],
        CHACHA_CONSTANTS[3],
        key[0],
        key[1],
        key[2],
        key[3],
        key[4],
        key[5],
        key[6],
        key[7],
        counter,
        nonce[0],
        nonce[1],
        nonce[2],
    ];
    let mut state = initial;
    for _ in 0..10 {
        quarter_round(&mut state, 0, 4, 8, 12);
        quarter_round(&mut state, 1, 5, 9, 13);
        quarter_round(&mut state, 2, 6, 10, 14);
        quarter_round(&mut state, 3, 7, 11, 15);
        quarter_round(&mut state, 0, 5, 10, 15);
        quarter_round(&mut state, 1, 6, 11, 12);
        quarter_round(&mut state, 2, 7, 8, 13);
        quarter_round(&mut state, 3, 4, 9, 14);
    }
    let mut out = [0u8; 64];
    for i in 0..16 {
        let word = state[i].wrapping_add(initial[i]).to_le_bytes();
        out[i * 4..i * 4 + 4].copy_from_slice(&word);
    }
    out
}

pub(crate) fn next_request_id_into(out: &mut String) {
    thread_local! {
        static RNG: std::cell::RefCell<ThreadRequestIdRng> =
            std::cell::RefCell::new(ThreadRequestIdRng::from_os_entropy());
    }
    RNG.with_borrow_mut(|rng| rng.write_uuid_into(out));
}

#[inline]
pub(crate) fn invoke_span_is_disabled() -> bool {
    tracing::info_span!("http.invoke").is_disabled()
}

#[cfg(test)]
fn next_request_id() -> String {
    let mut out = String::with_capacity(uuid::fmt::Hyphenated::LENGTH);
    next_request_id_into(&mut out);
    out
}

fn is_front_cacheable_request(invocation: &WorkerInvocation, has_body_stream: bool) -> bool {
    !has_body_stream
        && matches!(invocation.method.as_str(), "GET" | "HEAD")
        && !invocation.headers.iter().any(|(name, _)| {
            name.eq_ignore_ascii_case("authorization") || name.eq_ignore_ascii_case("cookie")
        })
}

fn front_cache_request(cache_name: String, invocation: &WorkerInvocation) -> CacheRequest {
    CacheRequest {
        cache_name,
        method: invocation.method.clone(),
        url: invocation.url.clone(),
        headers: invocation.headers.clone(),
        bypass_stale: false,
    }
}

fn front_response_is_cacheable(output: &WorkerOutput) -> bool {
    if output.status != 200 {
        return false;
    }
    let cache_control = output
        .headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("cache-control"))
        .map(|(_, value)| value.to_ascii_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    let explicitly_public = cache_control
        .split(',')
        .any(|directive| directive.trim() == "public");
    let positive_ttl = cache_control.split(',').any(|directive| {
        let directive = directive.trim();
        ["s-maxage=", "max-age="].into_iter().any(|prefix| {
            directive
                .strip_prefix(prefix)
                .and_then(|value| value.trim().parse::<u64>().ok())
                .is_some_and(|value| value > 0)
        })
    });
    explicitly_public
        && positive_ttl
        && !cache_control.contains("no-store")
        && !cache_control.contains("private")
        && !output.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("set-cookie")
                || (name.eq_ignore_ascii_case("vary") && value.trim() == "*")
        })
}

#[cfg(test)]
mod cache_activation_tests {
    use super::*;
    use common::{DeployCacheConfig, DeployConfig};
    use runtime::{RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
    use serial_test::serial;

    #[tokio::test]
    #[serial]
    async fn cache_fill_racing_with_rollback_cannot_poison_the_reactivated_deployment() {
        let root = std::env::temp_dir().join(format!("dd-cache-rollback-{}", Uuid::new_v4()));
        let runtime = RuntimeService::start(RuntimeServiceConfig {
            storage: RuntimeStorageConfig {
                store_dir: root.clone(),
                worker_store_enabled: true,
                ..RuntimeStorageConfig::default()
            },
            ..RuntimeServiceConfig::default()
        })
        .await
        .unwrap();
        let deploy_tokens =
            crate::deploy_tokens::DeployTokenStore::from_control_store(runtime.control_store());
        let state = AppState::new(
            runtime,
            deploy_tokens,
            1024 * 1024,
            "example.com".into(),
            None,
        );
        let config = DeployConfig {
            cache: DeployCacheConfig { enabled: true },
            ..DeployConfig::default()
        };
        let source = |body| {
            format!(
                "export default {{ fetch() {{ return new Response('{body}', {{ headers: {{ 'cache-control': 'public, max-age=60' }} }}); }} }};"
            )
        };
        let deployment_id = state
            .runtime
            .deploy_with_config("cache-race".into(), source("a"), config.clone())
            .await
            .unwrap();
        let selected = state.runtime.front_cache_deployment("cache-race").unwrap();
        let invocation = WorkerInvocation {
            method: "GET".into(),
            url: "https://cache-race.example.com/".into(),
            headers: Vec::new(),
            body: Vec::new(),
            request_id: "cache-race".into(),
        };
        let cache_request = front_cache_request(selected.namespace(), &invocation);
        state
            .runtime
            .deploy_with_config("cache-race".into(), source("b"), config)
            .await
            .unwrap();
        let other_output = state
            .runtime
            .invoke("cache-race".into(), invocation.clone())
            .await
            .unwrap();
        state
            .runtime
            .rollback("cache-race".into(), deployment_id.clone())
            .await
            .unwrap();
        assert_eq!(
            state.runtime.front_cache_namespace("cache-race").unwrap(),
            selected.namespace()
        );
        // The lookup selected A, origin dispatch reached B, and rollback has
        // restored A's namespace before the delayed cache fill is attempted.
        maybe_store_front_cache(&state, &cache_request, &selected, &other_output).await;
        assert!(matches!(
            state
                .runtime
                .cache_match(cache_request.clone())
                .await
                .unwrap(),
            CacheLookup::Miss
        ));
        let current = state.runtime.front_cache_deployment("cache-race").unwrap();
        let output = state
            .runtime
            .invoke("cache-race".into(), invocation)
            .await
            .unwrap();
        maybe_store_front_cache(&state, &cache_request, &current, &output).await;
        // A scheduler can also restart its numeric generation after undeploy.
        state.runtime.undeploy("cache-race".into()).await.unwrap();
        state
            .runtime
            .rollback("cache-race".into(), deployment_id)
            .await
            .unwrap();
        maybe_store_front_cache(&state, &cache_request, &current, &other_output).await;
        let CacheLookup::Fresh(cached) = state.runtime.cache_match(cache_request).await.unwrap()
        else {
            panic!("the valid A response must remain cached");
        };
        assert_eq!(cached.body, "a");
        state.runtime.shutdown().await.unwrap();
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }
}

async fn maybe_store_front_cache(
    state: &AppState,
    request: &CacheRequest,
    deployment: &FrontCacheDeployment,
    output: &WorkerOutput,
) {
    // Retain the exact catalog entry across the awaited origin lookup. A
    // redeploy or rollback can reuse a numeric generation.
    if request.method != "GET"
        || !front_response_is_cacheable(output)
        || !state.runtime.front_cache_deployment_is_current(deployment)
    {
        return;
    }
    let _ = state
        .runtime
        .cache_put(
            request.clone(),
            CacheResponse {
                status: output.status,
                headers: output.headers.clone(),
                body: Bytes::copy_from_slice(&output.body),
            },
        )
        .await;
}

async fn spawn_front_cache_revalidation(
    state: AppState,
    target: InvocationTarget,
    mut invocation: WorkerInvocation,
    mut cache_request: CacheRequest,
    cache_deployment: FrontCacheDeployment,
) {
    let key = format!("{}:{}", cache_request.cache_name, cache_request.url);
    if !state
        .front_cache_revalidations
        .lock()
        .await
        .insert(key.clone())
    {
        return;
    }
    cache_request.bypass_stale = true;
    // A HEAD response contains no representation body. Refresh the GET entry
    // so a HEAD cache hit can advance the same cache used by GET requests.
    if invocation.method == "HEAD" {
        invocation.method = "GET".into();
        cache_request.method = "GET".into();
    }
    tokio::spawn(async move {
        if let Ok(output) = state.runtime.invoke_target(target, invocation, None).await {
            maybe_store_front_cache(&state, &cache_request, &cache_deployment, &output).await;
        }
        state.front_cache_revalidations.lock().await.remove(&key);
    });
}

fn build_front_cached_response(
    response: CacheResponse,
    method: &str,
    status: &'static str,
) -> ApiResult<Response<ResponseBody>> {
    let content_length = Some(response.body.len() as u64);
    build_front_response(
        response.status,
        response.headers,
        response.body,
        method,
        status,
        content_length,
    )
}

fn build_front_origin_response(
    output: WorkerOutput,
    method: &str,
    status: &'static str,
) -> ApiResult<Response<ResponseBody>> {
    let content_length = if method == "HEAD" {
        output
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.parse::<u64>().ok())
    } else {
        Some(output.body.len() as u64)
    };
    build_front_response(
        output.status,
        output.headers,
        output.body.into(),
        method,
        status,
        content_length,
    )
}

fn build_front_response(
    status_code: u16,
    headers: Vec<(String, String)>,
    body: Bytes,
    method: &str,
    cache_status: &'static str,
    content_length: Option<u64>,
) -> ApiResult<Response<ResponseBody>> {
    let response_body = if method == "HEAD" { Bytes::new() } else { body };
    let mut response = Response::builder()
        .status(status_code)
        .body(full_body(response_body))
        .map_err(|error| PlatformError::internal(error.to_string()))?;
    append_safe_worker_headers(response.headers_mut(), headers);
    if let Some(content_length) = content_length {
        response.headers_mut().insert(
            CONTENT_LENGTH,
            HeaderValue::from_str(&content_length.to_string())
                .map_err(|error| PlatformError::internal(error.to_string()))?,
        );
    }
    response
        .headers_mut()
        .insert("x-dd-cache", HeaderValue::from_static(cache_status));
    annotate_response_with_trace_id(&mut response);
    Ok(response)
}

pub(crate) fn parse_public_worker_name_from_request(
    headers: &HeaderMap,
    uri: &http::Uri,
    public_base_domain: &str,
) -> Result<String, PlatformError> {
    let host = headers
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| uri.authority().map(http::uri::Authority::as_str))
        .ok_or_else(|| PlatformError::not_found("not found"))?;
    parse_worker_from_host(host, public_base_domain)
}

pub(crate) fn ensure_public_worker(
    state: &AppState,
    worker_name: &str,
) -> Result<(), PlatformError> {
    if !state.runtime.worker_is_public(worker_name) {
        return Err(PlatformError::not_found("not found"));
    }
    Ok(())
}

pub(super) fn parse_invoke_request_uri(
    path: &str,
    path_and_query: Option<&http::uri::PathAndQuery>,
) -> Result<(String, String), PlatformError> {
    let remainder = path
        .strip_prefix("/v1/invoke")
        .ok_or_else(|| PlatformError::bad_request("invalid invoke route"))?;
    let remainder = remainder.strip_prefix('/').unwrap_or(remainder);
    if remainder.is_empty() {
        return Err(PlatformError::bad_request("worker name must not be empty"));
    }

    let mut segments = remainder.splitn(2, '/');
    let worker_name = segments.next().unwrap_or_default().trim();
    if worker_name.is_empty() {
        return Err(PlatformError::bad_request("worker name must not be empty"));
    }

    let path_suffix = segments.next().unwrap_or_default();
    let url_path = if path_suffix.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", path_suffix)
    };
    let query_suffix = match path_and_query {
        Some(path_and_query) => path_and_query
            .as_str()
            .split_once('?')
            .map(|(_, query)| format!("?{query}"))
            .unwrap_or_default(),
        None => String::new(),
    };
    let url = format!("http://worker{}{}", url_path, query_suffix);

    Ok((validate_worker_name(worker_name)?, url))
}

pub(crate) fn build_public_request_url(
    headers: &HeaderMap,
    uri: &http::Uri,
) -> Result<String, PlatformError> {
    Ok(build_public_request_target(headers, uri)?.value)
}

/// Enforces RFC 9112 §3.2 on HTTP/1.1 public requests: exactly one syntactically
/// valid `Host` header field (without userinfo), plus matching authority validation.
pub(crate) fn validate_public_http11_host(
    version: http::Version,
    headers: &HeaderMap,
    uri: &http::Uri,
) -> Result<(), PlatformError> {
    if version != http::Version::HTTP_11 {
        return Ok(());
    }
    let mut hosts = headers.get_all(HOST).iter();
    let Some(host_value) = hosts.next() else {
        return Err(PlatformError::bad_request(
            "HTTP/1.1 request is missing a Host header",
        ));
    };
    if hosts.next().is_some() {
        return Err(PlatformError::bad_request(
            "HTTP/1.1 request contains duplicate Host headers",
        ));
    }
    let raw = host_value
        .to_str()
        .map_err(|_| PlatformError::bad_request("invalid Host header"))?
        .trim();
    if raw.is_empty() || raw.contains('@') || raw.parse::<http::uri::Authority>().is_err() {
        return Err(PlatformError::bad_request("invalid Host header"));
    }
    if let Some(authority) = uri.authority()
        && authority.as_str().contains('@')
    {
        return Err(PlatformError::bad_request(
            "invalid request-target authority",
        ));
    }
    Ok(())
}

fn build_public_request_target(
    headers: &HeaderMap,
    uri: &http::Uri,
) -> Result<WorkerRequestUrl, PlatformError> {
    // RFC 9112 §3.2.2: absolute-form request-target authority takes precedence over Host.
    let host = uri
        .authority()
        .map(http::uri::Authority::as_str)
        .or_else(|| {
            headers
                .get(HOST)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .ok_or_else(|| PlatformError::bad_request("public request is missing a host"))?;
    Ok(public_request_target_for_host(host, uri))
}

fn public_request_target_for_host(host: &str, uri: &http::Uri) -> WorkerRequestUrl {
    public_request_target_for_host_into(host, uri, String::new())
}

fn public_request_target_for_host_into(
    host: &str,
    uri: &http::Uri,
    mut value: String,
) -> WorkerRequestUrl {
    let normalized_path = if uri.path().is_empty() {
        "/"
    } else {
        uri.path()
    };
    let query_suffix = uri.path_and_query().map_or("", |path_and_query| {
        let value = path_and_query.as_str();
        value.find('?').map_or("", |start| &value[start..])
    });
    let scheme_prefix = match uri.scheme_str().map(normalize_public_request_scheme) {
        Some("http") => "http://",
        _ => "https://",
    };
    value.clear();
    let total_len = scheme_prefix.len() + host.len() + normalized_path.len() + query_suffix.len();
    if value.capacity() < total_len {
        value.reserve_exact(total_len);
    }
    value.push_str(scheme_prefix);
    value.push_str(host);
    value.push_str(normalized_path);
    value.push_str(query_suffix);
    let authority = scheme_prefix.len()..scheme_prefix.len() + host.len();
    // The incoming URI has already validated the path and query. For a plain
    // DNS authority, they can be reused at their offsets in the generated URL.
    let asset_path = (normalized_path.starts_with('/')
        && value.len() < usize::from(u16::MAX)
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')))
    .then(|| {
        let start = authority.end;
        start..start + normalized_path.len()
    });
    WorkerRequestUrl {
        value,
        asset_path,
        authority: Some(authority),
    }
}

fn normalize_public_request_scheme(value: &str) -> &'static str {
    let value = value.trim().trim_end_matches(':');
    if value.eq_ignore_ascii_case("http") || value.eq_ignore_ascii_case("ws") {
        "http"
    } else {
        "https"
    }
}

struct WorkerRequestUrl {
    value: String,
    asset_path: Option<Range<usize>>,
    authority: Option<Range<usize>>,
}

impl From<String> for WorkerRequestUrl {
    fn from(value: String) -> Self {
        Self {
            value,
            asset_path: None,
            authority: None,
        }
    }
}

impl WorkerRequestUrl {
    fn public_authority(&self) -> Option<&str> {
        self.authority
            .as_ref()
            .map(|span| &self.value[span.clone()])
    }

    fn asset_path(&self) -> Result<Cow<'_, str>, PlatformError> {
        if let Some(range) = &self.asset_path {
            return Ok(Cow::Borrowed(&self.value[range.clone()]));
        }
        let uri: http::Uri = self.value.parse().map_err(|error| {
            PlatformError::internal(format!("invalid worker url {:?}: {error}", self.value))
        })?;
        Ok(Cow::Owned(uri.path().to_owned()))
    }
}

fn request_host_for_matching<'a>(headers: &'a HeaderMap, uri: &'a http::Uri) -> Option<&'a str> {
    // RFC 9112 §3.2.2: absolute-form request-target authority takes precedence over Host.
    uri.authority()
        .map(http::uri::Authority::as_str)
        .or_else(|| headers.get(HOST).and_then(|value| value.to_str().ok()))
}

pub(super) fn parse_worker_from_host(
    host: impl AsRef<str>,
    public_base_domain: &str,
) -> Result<String, PlatformError> {
    parse_worker_from_host_cow(host.as_ref(), public_base_domain).map(Cow::into_owned)
}

pub(crate) fn parse_worker_from_host_cow<'a>(
    host: &'a str,
    public_base_domain: &str,
) -> Result<Cow<'a, str>, PlatformError> {
    let Some(host) = normalize_host(host) else {
        return Err(PlatformError::not_found("not found"));
    };
    let Some(base_domain) = normalize_host(public_base_domain) else {
        return Err(PlatformError::internal("invalid PUBLIC_BASE_DOMAIN"));
    };
    let worker_name = {
        let Some(prefix) = host
            .strip_suffix(base_domain.as_ref())
            .and_then(|prefix| prefix.strip_suffix('.'))
        else {
            return Err(PlatformError::not_found("not found"));
        };
        if prefix.contains('.') {
            return Err(PlatformError::not_found("not found"));
        }
        let worker_name = prefix.trim();
        if worker_name.is_empty() {
            return Err(PlatformError::not_found("not found"));
        }
        worker_name
    };
    match host {
        Cow::Borrowed(borrowed) => {
            let offset = worker_name.as_ptr() as usize - borrowed.as_ptr() as usize;
            Ok(Cow::Borrowed(&borrowed[offset..offset + worker_name.len()]))
        }
        Cow::Owned(_) => Ok(Cow::Owned(worker_name.to_owned())),
    }
}

fn normalize_host(host: &str) -> Option<Cow<'_, str>> {
    let trimmed = host.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return None;
    }

    let name = if !trimmed.starts_with('[')
        && let Some((name, port)) = trimmed.rsplit_once(':')
        && port.chars().all(|value| value.is_ascii_digit())
    {
        if name.is_empty() {
            return None;
        }
        name
    } else {
        trimmed
    };
    Some(if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    })
}

struct AdmittedRequestChunk {
    bytes: Bytes,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for AdmittedRequestChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn build_request_body_stream<B>(
    body: B,
    max_bytes: usize,
    budget: std::sync::Arc<tokio::sync::Semaphore>,
    chunk_bytes: usize,
) -> runtime::InvokeRequestBodyReceiver
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let (tx, rx) = mpsc::channel(REQUEST_BODY_STREAM_CAPACITY);
    if body.is_end_stream() {
        // Keep the existing empty ReadableStream without a producer task.
        return rx;
    }
    tokio::spawn(async move {
        let mut stream = body.into_data_stream();
        let mut total = 0usize;
        loop {
            let chunk = tokio::select! {
                biased;
                _ = tx.closed() => return,
                chunk = stream.next() => match chunk {
                    Some(chunk) => chunk,
                    None => return,
                },
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    let _ = tx
                        .send(Err(format!("failed to read request body: {error}")))
                        .await;
                    return;
                }
            };
            total = total.saturating_add(chunk.len());
            if total > max_bytes {
                let _ = tx
                    .send(Err(format!(
                        "request body too large (max {max_bytes} bytes)"
                    )))
                    .await;
                return;
            }
            for bytes in chunk.chunks(chunk_bytes) {
                let permit = tokio::select! {
                    biased;
                    _ = tx.closed() => return,
                    permit = std::sync::Arc::clone(&budget).acquire_many_owned(bytes.len() as u32) => {
                        match permit {
                            Ok(permit) => permit,
                            Err(_) => return,
                        }
                    },
                };
                let admitted = Bytes::from_owner(AdmittedRequestChunk {
                    bytes: if bytes.len() == chunk.len() {
                        chunk.clone()
                    } else {
                        Bytes::copy_from_slice(bytes)
                    },
                    _permit: permit,
                });
                if tx.send(Ok(admitted)).await.is_err() {
                    return;
                }
            }
        }
    });
    rx
}

async fn drain_forbidden_request_body<B>(
    method: &Method,
    body: B,
    max_bytes: usize,
) -> ApiResult<()>
where
    B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
    B::Error: std::fmt::Display + Send + Sync + 'static,
{
    let mut stream = body.into_data_stream();
    let mut total = 0usize;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            PlatformError::bad_request(format!("failed to read request body: {error}"))
        })?;
        if chunk.is_empty() {
            continue;
        }
        total = total.saturating_add(chunk.len());
        if total > max_bytes {
            return Err(PlatformError::bad_request(format!(
                "request body too large (max {max_bytes} bytes)"
            ))
            .into());
        }
        return Err(request_body_not_supported(method).into());
    }
    Ok(())
}

pub(crate) fn build_tracked_worker_stream_response(
    mut worker_response: runtime::WorkerStreamOutput,
    recycled_headers: HeaderMap,
    active_request: ActiveRequestGuard,
) -> ApiResult<Response<ResponseBody>> {
    let status = StatusCode::from_u16(worker_response.status)
        .map_err(|error| PlatformError::internal(error.to_string()))?;
    let body = if let Some((bytes, permit)) = worker_response
        .body
        .take_completed_admitted()
        .filter(|(body, _)| !body.is_empty())
    {
        ResponseBody::TrackedFull {
            body: Full::new(bytes),
            request: Some(active_request),
            permit,
        }
    } else {
        let stream = futures_util::stream::unfold(worker_response.body, |mut body| async move {
            body.recv().await.map(|chunk| (chunk, body))
        })
        .map(|chunk| {
            chunk
                .map(Frame::data)
                .map_err(|error| -> BoxError { std::io::Error::other(error.to_string()).into() })
        });
        ResponseBody::Boxed(BoxBody::new(TrackedResponseBody::new(
            BodyExt::boxed(StreamBody::new(stream)),
            active_request,
        )))
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = recycled_headers;
    if let Some(content_type) = worker_response.known_content_type {
        response.headers_mut().insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static(content_type),
        );
    }
    if let Some(shared) = worker_response.shared_headers
        && !shared.is_empty()
    {
        append_safe_worker_headers(response.headers_mut(), shared.to_vec());
    }
    if !worker_response.headers.is_empty() {
        append_safe_worker_headers(response.headers_mut(), worker_response.headers);
    }
    annotate_response_with_trace_id(&mut response);
    Ok(response)
}

fn build_worker_stream_response(
    mut worker_response: runtime::WorkerStreamOutput,
) -> ApiResult<Response<ResponseBody>> {
    let body = if let Some((bytes, permit)) = worker_response
        .body
        .take_completed_admitted()
        .filter(|(body, _)| !body.is_empty())
    {
        ResponseBody::Full {
            body: Full::new(bytes),
            permit,
        }
    } else {
        let stream = futures_util::stream::unfold(worker_response.body, |mut body| async move {
            body.recv().await.map(|chunk| (chunk, body))
        })
        .map(|chunk| {
            chunk
                .map(Frame::data)
                .map_err(|error| -> BoxError { std::io::Error::other(error.to_string()).into() })
        });
        ResponseBody::Boxed(BodyExt::boxed(StreamBody::new(stream)))
    };
    let mut response = Response::builder()
        .status(worker_response.status)
        .body(body)
        .map_err(|error| PlatformError::internal(error.to_string()))?;

    if let Some(content_type) = worker_response.known_content_type {
        response.headers_mut().insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static(content_type),
        );
    }
    if let Some(shared) = worker_response.shared_headers
        && !shared.is_empty()
    {
        append_safe_worker_headers(response.headers_mut(), shared.to_vec());
    }
    if !worker_response.headers.is_empty() {
        append_safe_worker_headers(response.headers_mut(), worker_response.headers);
    }
    annotate_response_with_trace_id(&mut response);

    Ok(response)
}

fn build_direct_buffered_response(
    status: u16,
    headers: Vec<(String, String)>,
    body: Bytes,
) -> ApiResult<Response<ResponseBody>> {
    let declared_content_length = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.parse::<usize>().ok());
    let content_length = if body.is_empty() {
        declared_content_length.unwrap_or(0)
    } else {
        body.len()
    };
    let mut response = Response::builder()
        .status(status)
        .body(full_body(body))
        .map_err(|error| PlatformError::internal(error.to_string()))?;

    append_safe_worker_headers(response.headers_mut(), headers);
    response.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&content_length.to_string())
            .map_err(|error| PlatformError::internal(error.to_string()))?,
    );
    annotate_response_with_trace_id(&mut response);
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    #[tokio::test]
    async fn request_chunks_hold_admission_until_the_consumer_releases_the_bytes() {
        let budget = Arc::new(Semaphore::new(4));
        let mut first = build_request_body_stream(
            http_body_util::Full::new(Bytes::from_static(b"abcdefgh")),
            16,
            Arc::clone(&budget),
            4,
        );
        let retained = first
            .recv()
            .await
            .expect("first chunk")
            .expect("valid body");
        assert_eq!(retained.as_ref(), b"abcd");
        let mut second = build_request_body_stream(
            http_body_util::Full::new(Bytes::from_static(b"second")),
            16,
            budget,
            4,
        );
        drop(first);
        assert!(
            timeout(Duration::from_millis(30), second.recv())
                .await
                .is_err()
        );
        drop(retained);
        let admitted = timeout(Duration::from_secs(1), second.recv())
            .await
            .expect("released bytes admit the next upload")
            .expect("next chunk")
            .expect("valid body");
        assert_eq!(admitted.as_ref(), b"seco");
        drop(admitted);
        let remaining = second
            .recv()
            .await
            .expect("remaining bytes")
            .expect("valid body");
        assert_eq!(remaining.as_ref(), b"nd");
        drop(remaining);
        assert!(second.recv().await.is_none());
    }

    #[tokio::test]
    async fn canceling_an_upload_drops_a_pending_network_body() {
        let (network, receiver) =
            mpsc::channel::<Result<Frame<Bytes>, std::convert::Infallible>>(1);
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|frame| (frame, receiver))
        })
        .boxed();
        let upload =
            build_request_body_stream(StreamBody::new(stream), 16, Arc::new(Semaphore::new(4)), 4);
        tokio::task::yield_now().await;
        drop(upload);
        timeout(Duration::from_secs(1), network.closed())
            .await
            .expect("canceling a queued upload drops its pending network stream");
    }

    #[test]
    fn chacha20_block_matches_rfc8439_vector() {
        let key = [
            0x0302_0100,
            0x0706_0504,
            0x0b0a_0908,
            0x0f0e_0d0c,
            0x1312_1110,
            0x1716_1514,
            0x1b1a_1918,
            0x1f1e_1d1c,
        ];
        let nonce = [0x0900_0000, 0x4a00_0000, 0x0000_0000];
        let block = chacha20_block(&key, 1, &nonce);
        let expected_first_words: [u32; 4] = [0xe4e7_f110, 0x1559_3bd1, 0x1fdd_0f50, 0xc471_20a3];
        for (i, expected) in expected_first_words.into_iter().enumerate() {
            let actual = u32::from_le_bytes(block[i * 4..i * 4 + 4].try_into().unwrap());
            assert_eq!(actual, expected, "word {i} mismatch");
        }
    }

    #[test]
    fn next_request_id_produces_unique_rfc4122_v4_uuids() {
        let mut seen = HashSet::new();
        for _ in 0..256 {
            let id = next_request_id();
            assert_eq!(id.len(), 36);
            assert_eq!(id, id.to_ascii_lowercase());
            let parsed = Uuid::parse_str(&id).expect("valid uuid");
            assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
            assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
            assert!(seen.insert(id), "request ids must be unique");
        }
    }

    #[tokio::test]
    async fn tracked_full_response_body_releases_guard_on_collect_and_drop() {
        let ops = crate::state::OperationalState::default();
        let guard = ops.try_begin_request().expect("begin");
        assert_eq!(ops.active_requests(), 1);
        let response = track_response(
            Response::new(full_body(Bytes::from_static(b"hello"))),
            guard,
        );
        let body = response
            .into_body()
            .collect()
            .await
            .expect("collect")
            .to_bytes();
        assert_eq!(body, Bytes::from_static(b"hello"));
        assert_eq!(ops.active_requests(), 0);

        let guard = ops.try_begin_request().expect("begin");
        assert_eq!(ops.active_requests(), 1);
        let response = track_response(Response::new(full_body(Bytes::from_static(b"drop"))), guard);
        drop(response);
        assert_eq!(ops.active_requests(), 0);
    }
}
