use super::*;
use runtime::FrontCacheDeployment;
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
    let worker_name = parse_public_worker_name_from_request(
        &parts.headers,
        &parts.uri,
        &state.public_base_domain,
    )?;
    let url = build_public_request_target(&parts.headers, &parts.uri)?;
    if ws_upgrade.is_some() {
        ensure_public_worker(&state, &worker_name)?;
        return invoke_worker_websocket_public(state, Request::from_parts(parts, body), ws_upgrade)
            .await;
    }
    invoke_worker_with_target(state, parts, body, worker_name, url, true).await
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
        drain_forbidden_request_body(&parts.method, body, max_body_bytes).await?;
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
    invoke_worker_from_body_stream(
        state,
        parts,
        request_body_stream,
        worker_name,
        url,
        require_public_worker,
    )
    .await
}

async fn invoke_worker_from_body_stream(
    state: AppState,
    parts: http::request::Parts,
    request_body_stream: Option<runtime::InvokeRequestBodyReceiver>,
    worker_name: String,
    url: WorkerRequestUrl,
    require_public_worker: bool,
) -> ApiResult<Response<ResponseBody>> {
    let method = parts.method.as_str().to_string();
    let invoke_span = tracing::info_span!(
        "http.invoke",
        worker.name = %worker_name,
        http.method = %method,
        http.route = %parts.uri.path()
    );
    set_span_parent_from_http_headers(&invoke_span, &parts.headers);
    async move {
        let mut headers = Vec::with_capacity(parts.headers.len());
        for (name, value) in &parts.headers {
            let value = value.to_str().map_err(|error| {
                PlatformError::bad_request(format!("invalid header value for {name}: {error}"))
            })?;
            headers.push((name.as_str().to_string(), value.to_string()));
        }
        let static_asset = try_serve_static_asset(
            &state,
            &worker_name,
            &method,
            request_host_for_matching(&parts.headers, &parts.uri),
            &url.asset_path()?,
            &headers,
            require_public_worker,
        )?;
        if let Some(asset_response) = static_asset.response {
            return Ok(asset_response);
        }
        if require_public_worker && !static_asset.public_worker {
            return Err(PlatformError::not_found("not found").into());
        }
        inject_current_trace_context(&mut headers);
        let request_id = Uuid::new_v4().to_string();

        let invocation = WorkerInvocation {
            method: method.clone(),
            url: url.value,
            headers,
            body: Vec::new(),
            request_id: request_id.clone(),
        };
        tracing::debug!(request_id = %request_id, "invoke request accepted");

        if is_front_cacheable_request(&invocation, request_body_stream.is_some())
            && let Some(cache_deployment) = state.runtime.front_cache_deployment(&worker_name)
        {
            let cache_request = front_cache_request(cache_deployment.namespace(), &invocation);
            match state.runtime.cache_match(cache_request.clone()).await? {
                CacheLookup::Fresh(response) => {
                    return build_front_cached_response(response, &method, "HIT");
                }
                CacheLookup::StaleWhileRevalidate(response) => {
                    spawn_front_cache_revalidation(
                        state.clone(),
                        worker_name.clone(),
                        invocation.clone(),
                        cache_request,
                        cache_deployment,
                    )
                    .await;
                    return build_front_cached_response(response, &method, "STALE");
                }
                CacheLookup::StaleIfError(stale) => {
                    return match state
                        .runtime
                        .invoke_with_request_body(worker_name, invocation, request_body_stream)
                        .await
                    {
                        Ok(output) if output.status < 500 => {
                            maybe_store_front_cache(
                                &state,
                                &cache_request,
                                &cache_deployment,
                                &output,
                            )
                            .await;
                            build_front_origin_response(output, &method, "MISS")
                        }
                        Ok(_) | Err(_) => build_front_cached_response(stale, &method, "STALE"),
                    };
                }
                CacheLookup::Miss => {
                    let output = state
                        .runtime
                        .invoke_with_request_body(worker_name, invocation, request_body_stream)
                        .await?;
                    maybe_store_front_cache(&state, &cache_request, &cache_deployment, &output)
                        .await;
                    return build_front_origin_response(output, &method, "MISS");
                }
            }
        }

        let output = state
            .runtime
            .invoke_stream_with_request_body(worker_name, invocation, request_body_stream)
            .await?;
        build_worker_stream_response(output)
    }
    .instrument(invoke_span)
    .await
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
    // Origin dispatch follows worker name after an awaited lookup. Retain the
    // exact catalog entry so a redeploy/rollback cannot fill the earlier cache
    // with a response from another activation, even if its numeric generation repeats.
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
    worker_name: String,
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
        if let Ok(output) = state.runtime.invoke(worker_name, invocation).await {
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

fn build_public_request_target(
    headers: &HeaderMap,
    uri: &http::Uri,
) -> Result<WorkerRequestUrl, PlatformError> {
    let normalized_path = if uri.path().is_empty() {
        "/"
    } else {
        uri.path()
    };
    let query_suffix = uri
        .path_and_query()
        .and_then(|path_and_query| path_and_query.as_str().split_once('?'))
        .map(|(_, query)| format!("?{query}"))
        .unwrap_or_default();
    let host = headers
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| uri.authority().map(|authority| authority.as_str()))
        .ok_or_else(|| PlatformError::bad_request("public request is missing a host"))?;
    let scheme = uri
        .scheme_str()
        .map(normalize_public_request_scheme)
        .unwrap_or("https");
    let value = format!("{scheme}://{host}{normalized_path}{query_suffix}");
    // The incoming URI has already validated the path and query. For a plain
    // DNS authority, they can be reused at their offsets in the generated URL.
    let asset_path = (normalized_path.starts_with('/')
        && value.len() < usize::from(u16::MAX)
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')))
    .then(|| {
        let start = scheme.len() + 3 + host.len();
        start..start + normalized_path.len()
    });
    Ok(WorkerRequestUrl { value, asset_path })
}

fn normalize_public_request_scheme(value: &str) -> &'static str {
    match value
        .trim()
        .trim_end_matches(':')
        .to_ascii_lowercase()
        .as_str()
    {
        "http" | "ws" => "http",
        "https" | "wss" => "https",
        _ => "https",
    }
}

struct WorkerRequestUrl {
    value: String,
    asset_path: Option<Range<usize>>,
}

impl From<String> for WorkerRequestUrl {
    fn from(value: String) -> Self {
        Self {
            value,
            asset_path: None,
        }
    }
}

impl WorkerRequestUrl {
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
    headers
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| uri.authority().map(http::uri::Authority::as_str))
}

struct StaticAssetLookup {
    response: Option<Response<ResponseBody>>,
    public_worker: bool,
}

fn try_serve_static_asset(
    state: &AppState,
    worker_name: &str,
    method: &str,
    host: Option<&str>,
    path: &str,
    headers: &[(String, String)],
    public_only: bool,
) -> Result<StaticAssetLookup, PlatformError> {
    let (asset, public_worker) = if public_only {
        let resolution =
            state
                .runtime
                .resolve_public_route_asset(worker_name, method, host, path, headers)?;
        (resolution.asset, resolution.public_worker)
    } else {
        (
            state
                .runtime
                .resolve_asset(worker_name, method, host, path, headers)?,
            false,
        )
    };
    let Some(asset) = asset else {
        return Ok(StaticAssetLookup {
            response: None,
            public_worker,
        });
    };

    Ok(StaticAssetLookup {
        response: Some(
            build_direct_buffered_response(asset.status, asset.headers, asset.body)
                .map_err(|error| error.0)?,
        ),
        public_worker,
    })
}

pub(super) fn parse_worker_from_host(
    host: impl AsRef<str>,
    public_base_domain: &str,
) -> Result<String, PlatformError> {
    let Some(host) = normalize_host(host.as_ref()) else {
        return Err(PlatformError::not_found("not found"));
    };
    let Some(base_domain) = normalize_host(public_base_domain) else {
        return Err(PlatformError::internal("invalid PUBLIC_BASE_DOMAIN"));
    };
    if host == base_domain {
        return Err(PlatformError::not_found("not found"));
    }

    let suffix = format!(".{base_domain}");
    if !host.ends_with(&suffix) {
        return Err(PlatformError::not_found("not found"));
    }

    let prefix = &host[..host.len() - suffix.len()];
    if prefix.contains('.') {
        return Err(PlatformError::not_found("not found"));
    }
    let worker_name = prefix.trim();
    if worker_name.is_empty() {
        return Err(PlatformError::not_found("not found"));
    }

    Ok(worker_name.to_string())
}

fn normalize_host(host: &str) -> Option<String> {
    let trimmed = host.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return None;
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with('[') {
        return Some(lower);
    }

    if let Some((name, port)) = lower.rsplit_once(':')
        && port.chars().all(|value| value.is_ascii_digit())
    {
        if name.is_empty() {
            return None;
        }
        return Some(name.to_string());
    }

    Some(lower)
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

fn build_worker_stream_response(
    mut worker_response: runtime::WorkerStreamOutput,
) -> ApiResult<Response<ResponseBody>> {
    let body = if let Some(bytes) = worker_response
        .body
        .take_completed()
        .filter(|body| !body.is_empty())
    {
        full_body(bytes)
    } else {
        let stream = futures_util::stream::unfold(worker_response.body, |mut body| async move {
            body.recv().await.map(|chunk| (chunk, body))
        })
        .map(|chunk| {
            chunk
                .map(Frame::data)
                .map_err(|error| -> BoxError { std::io::Error::other(error.to_string()).into() })
        });
        BodyExt::boxed(StreamBody::new(stream))
    };
    let mut response = Response::builder()
        .status(worker_response.status)
        .body(body)
        .map_err(|error| PlatformError::internal(error.to_string()))?;

    append_safe_worker_headers(response.headers_mut(), worker_response.headers);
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
}
