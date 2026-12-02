use super::*;
pub(super) fn private_route_requires_auth(path: &str) -> bool {
    path == "/v1/deploy"
        || path == "/v1/admin/drain"
        || path == "/v1/admin/resume"
        || path == "/v1/admin/checkpoint"
        || path == "/v1/admin/status"
        || path == "/v1/admin/deployments"
        || path == "/v1/admin/deployment"
        || path == "/v1/admin/undeploy"
        || path == "/v1/admin/rollback"
        || path == "/metrics"
        || path == "/v1/admin/tokens"
        || path.starts_with("/v1/admin/tokens/")
        || path == "/v1/invoke"
        || path.starts_with("/v1/invoke/")
}

pub(crate) fn public_route_is_reserved(path: &str) -> bool {
    path_has_segment_prefix(path, "/v1/deploy")
        || path_has_segment_prefix(path, "/v1/admin")
        || path_has_segment_prefix(path, "/v1/invoke")
}

fn path_has_segment_prefix(path: &str, prefix: &str) -> bool {
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub(super) fn private_request_is_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    let Some(expected_token) = state.private_bearer_token.as_deref() else {
        return true;
    };
    bearer_token_from_headers(headers)
        .is_some_and(|token| private_token_matches(expected_token, token))
}

pub(super) fn bearer_token_from_headers(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    value.strip_prefix("Bearer ").map(str::trim)
}

pub(super) fn private_token_matches(expected_token: &str, provided_token: &str) -> bool {
    constant_time_bytes_eq(expected_token.as_bytes(), provided_token.trim().as_bytes())
}

fn constant_time_bytes_eq(left: &[u8], right: &[u8]) -> bool {
    let mut diff = left.len() ^ right.len();
    let max_len = left.len().max(right.len());
    for index in 0..max_len {
        let left_byte = left.get(index).copied().unwrap_or(0);
        let right_byte = right.get(index).copied().unwrap_or(0);
        diff |= usize::from(left_byte ^ right_byte);
    }
    diff == 0
}

pub(super) fn private_auth_response() -> Response<ResponseBody> {
    let public_error = PlatformError::unauthorized("private control plane requires bearer auth");
    let error_body = ErrorBody::from_error(&public_error).with_trace_id(current_trace_id());
    let mut response = Response::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header("content-type", "application/json")
        .header(WWW_AUTHENTICATE, "Bearer")
        .body(full_body(serde_json::to_vec(&error_body).unwrap_or_else(
            |_| b"{\"ok\":false,\"error\":\"private control plane requires bearer auth\"}".to_vec(),
        )))
        .unwrap_or_else(|_| {
            Response::new(full_body(
                b"{\"ok\":false,\"error\":\"private control plane requires bearer auth\"}".to_vec(),
            ))
        });
    annotate_response_with_trace_id(&mut response);
    response
}
pub(super) fn validate_deploy_bindings(bindings: &[DeployBinding]) -> Result<(), PlatformError> {
    let mut seen = HashSet::new();
    for binding in bindings {
        match binding {
            DeployBinding::Kv { binding }
            | DeployBinding::Memory { binding }
            | DeployBinding::Service { binding, .. }
                if binding.trim().is_empty() =>
            {
                return Err(PlatformError::bad_request("binding name must not be empty"));
            }
            DeployBinding::Service { service, .. } if service.trim().is_empty() => {
                return Err(PlatformError::bad_request(
                    "service binding target must not be empty",
                ));
            }
            DeployBinding::Kv { binding }
            | DeployBinding::Memory { binding }
            | DeployBinding::Service { binding, .. } => {
                let normalized = binding.trim().to_string();
                validate_binding_name(&normalized)?;
                if !seen.insert(normalized.clone()) {
                    return Err(PlatformError::bad_request(format!(
                        "duplicate binding name: {normalized}"
                    )));
                }
            }
        }
    }

    Ok(())
}

pub(super) fn validate_worker_name(value: &str) -> Result<String, PlatformError> {
    let value = value.trim();
    let valid = !value.is_empty()
        && value.len() <= 63
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    if !valid {
        return Err(PlatformError::bad_request(
            "worker name must be a lowercase DNS label of at most 63 characters",
        ));
    }
    Ok(value.to_string())
}

fn validate_binding_name(value: &str) -> Result<(), PlatformError> {
    let mut bytes = value.bytes();
    let valid_start = bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_');
    let valid_rest = bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    let reserved = matches!(value, "__proto__" | "prototype" | "constructor");
    if !valid_start || !valid_rest || value.len() > 128 || reserved {
        return Err(PlatformError::bad_request(
            "binding name must be a safe JavaScript identifier of at most 128 characters",
        ));
    }
    Ok(())
}

pub(super) fn validate_internal_config(
    internal: &DeployInternalConfig,
) -> Result<(), PlatformError> {
    let Some(trace) = internal.trace.as_ref() else {
        return Ok(());
    };

    let worker = trace.worker.trim();
    if worker.is_empty() {
        return Err(PlatformError::bad_request("trace worker must not be empty"));
    }

    let path = trace.path.trim();
    if path.is_empty() {
        return Err(PlatformError::bad_request("trace path must not be empty"));
    }
    if !path.starts_with('/') {
        return Err(PlatformError::bad_request("trace path must start with '/'"));
    }

    Ok(())
}
pub(super) fn set_span_parent_from_http_headers(span: &Span, headers: &HeaderMap) {
    #[cfg(feature = "otel")]
    {
        if span.is_disabled() || !headers.contains_key("traceparent") {
            return;
        }
        global::get_text_map_propagator(|propagator| {
            let parent = propagator.extract(&HttpHeaderExtractor(headers));
            if parent.span().span_context().is_valid() {
                let _ = span.set_parent(parent);
            }
        });
    }
    #[cfg(not(feature = "otel"))]
    let _ = (span, headers);
}

pub(crate) fn inject_current_trace_context(headers: &mut Vec<(String, String)>) {
    #[cfg(feature = "otel")]
    {
        let current = Span::current();
        if current.is_disabled() {
            return;
        }
        let context = current.context();
        global::get_text_map_propagator(|propagator| {
            let mut injector = InvocationHeaderInjector(headers);
            propagator.inject_context(&context, &mut injector);
        });
    }
    #[cfg(not(feature = "otel"))]
    let _ = headers;
}

pub(super) fn append_safe_worker_headers(target: &mut HeaderMap, source: Vec<(String, String)>) {
    let has_connection = source
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("connection"));
    let connection_tokens = has_connection.then(|| {
        source
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("connection"))
            .flat_map(|(_, value)| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_ascii_lowercase)
            .collect::<HashSet<_>>()
    });

    for (name, value) in source {
        let trimmed = name.trim();
        let normalized: std::borrow::Cow<'_, str> =
            if trimmed.bytes().any(|byte| byte.is_ascii_uppercase()) {
                std::borrow::Cow::Owned(trimmed.to_ascii_lowercase())
            } else {
                std::borrow::Cow::Borrowed(trimmed)
            };
        if normalized.starts_with("x-dd-")
            || connection_tokens
                .as_ref()
                .is_some_and(|tokens| tokens.contains(normalized.as_ref()))
            || matches!(
                normalized.as_ref(),
                "connection"
                    | "content-length"
                    | "keep-alive"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "te"
                    | "trailer"
                    | "transfer-encoding"
                    | "upgrade"
            )
        {
            continue;
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::try_from(value),
        ) {
            target.append(name, value);
        }
    }
}

pub(crate) fn annotate_response_with_trace_id(response: &mut Response<ResponseBody>) {
    let Some(trace_id) = current_trace_id() else {
        return;
    };
    if let Ok(value) = HeaderValue::from_str(&trace_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(HEADER_TRACE_ID), value);
    }
}

fn current_trace_id() -> Option<String> {
    #[cfg(feature = "otel")]
    {
        let current = Span::current();
        if current.is_disabled() {
            return None;
        }
        let context = current.context();
        let span = context.span();
        let span_context = span.span_context();
        span_context
            .is_valid()
            .then(|| span_context.trace_id().to_string())
    }
    #[cfg(not(feature = "otel"))]
    {
        None
    }
}

#[cfg(feature = "otel")]
struct HttpHeaderExtractor<'a>(&'a HeaderMap);

#[cfg(feature = "otel")]
impl Extractor for HttpHeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|name| name.as_str()).collect()
    }
}

#[cfg(feature = "otel")]
struct InvocationHeaderInjector<'a>(&'a mut Vec<(String, String)>);

#[cfg(feature = "otel")]
impl Injector for InvocationHeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let Some(existing) = self
            .0
            .iter_mut()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
        {
            existing.1 = value;
            return;
        }
        self.0.push((key.to_string(), value));
    }
}

impl From<PlatformError> for ApiError {
    fn from(value: PlatformError) -> Self {
        Self(value)
    }
}

impl ApiError {
    fn into_http_response(self) -> Response<ResponseBody> {
        let status = match self.0.kind() {
            ErrorKind::Unauthorized => StatusCode::UNAUTHORIZED,
            ErrorKind::Forbidden => StatusCode::FORBIDDEN,
            ErrorKind::Conflict => StatusCode::CONFLICT,
            ErrorKind::BadRequest | ErrorKind::Runtime => StatusCode::BAD_REQUEST,
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::StorageUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let public_error = if self.0.kind() == ErrorKind::Internal {
            tracing::error!(error = %self.0, "internal request failure");
            PlatformError::internal("internal server error")
        } else {
            self.0
        };
        let body = serde_json::to_vec(
            &ErrorBody::from_error(&public_error).with_trace_id(current_trace_id()),
        )
        .unwrap_or_else(|_| b"{\"error\":\"internal error\"}".to_vec());
        let mut response = Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(full_body(body))
            .unwrap_or_else(|_| {
                Response::new(full_body(b"{\"error\":\"internal error\"}".to_vec()))
            });
        if status == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert("retry-after", HeaderValue::from_static("1"));
        }
        annotate_response_with_trace_id(&mut response);
        response
    }
}

pub(crate) fn respond(result: ApiResult<Response<ResponseBody>>) -> Response<ResponseBody> {
    match result {
        Ok(response) => response,
        Err(error) => error.into_http_response(),
    }
}

#[cfg(feature = "websocket")]
pub(crate) fn empty_body() -> ResponseBody {
    ResponseBody::Full {
        body: Full::new(Bytes::new()),
        permit: None,
    }
}

pub(crate) fn full_body(body: impl Into<Bytes>) -> ResponseBody {
    ResponseBody::Full {
        body: Full::new(body.into()),
        permit: None,
    }
}

pub(super) fn json_response<T: serde::Serialize>(
    status: StatusCode,
    value: &T,
) -> Result<Response<ResponseBody>, PlatformError> {
    let body =
        serde_json::to_vec(value).map_err(|error| PlatformError::internal(error.to_string()))?;
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(full_body(body))
        .map_err(|error| PlatformError::internal(error.to_string()))
}

pub(super) async fn read_control_json_body<T, B>(
    state: &AppState,
    body: B,
) -> Result<(T, tokio::sync::OwnedSemaphorePermit), PlatformError>
where
    T: serde::de::DeserializeOwned,
    B: HttpBody<Data = Bytes> + Send,
    B::Error: std::fmt::Display,
{
    read_admitted_json_body(
        body,
        state.invoke_max_body_bytes,
        &state.control_body_admission,
    )
    .await
}

async fn read_admitted_json_body<T, B>(
    body: B,
    max_bytes: usize,
    admission: &crate::state::ControlBodyAdmission,
) -> Result<(T, tokio::sync::OwnedSemaphorePermit), PlatformError>
where
    T: serde::de::DeserializeOwned,
    B: HttpBody<Data = Bytes> + Send,
    B::Error: std::fmt::Display,
{
    let max_bytes = max_bytes.min(admission.max_buffered_bytes);
    // Reserve the whole body before reading so partial uploads cannot exhaust
    // the budget while each waits for more capacity to finish.
    let permit = std::sync::Arc::clone(&admission.byte_budget)
        .try_acquire_many_owned(max_bytes as u32)
        .map_err(|_| PlatformError::overloaded("control upload byte budget exhausted"))?;
    let payload = tokio::time::timeout(admission.timeout, read_json_body(body, max_bytes))
        .await
        .map_err(|_| PlatformError::bad_request("control request body deadline exceeded"))??;
    Ok((payload, permit))
}

pub(super) async fn read_json_body<T, B>(body: B, max_bytes: usize) -> Result<T, PlatformError>
where
    T: serde::de::DeserializeOwned,
    B: HttpBody<Data = Bytes> + Send,
    B::Error: std::fmt::Display,
{
    let mut stream = std::pin::pin!(body.into_data_stream());
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| {
            PlatformError::bad_request(format!("failed to read request body: {error}"))
        })?;
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(PlatformError::bad_request(format!(
                "request body too large (max {max_bytes} bytes)"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| PlatformError::bad_request(format!("invalid json: {error}")))
}

#[cfg(test)]
mod control_body_tests {
    use super::read_admitted_json_body;
    use crate::state::ControlBodyAdmission;
    use bytes::Bytes;
    use common::ErrorKind;
    use futures_util::stream;
    use http_body_util::{Full, StreamBody};
    use hyper::body::Frame;
    use std::time::Duration;

    #[tokio::test]
    async fn control_body_reservation_lasts_until_payload_processing_finishes() {
        let admission = ControlBodyAdmission::new(4, Duration::from_secs(1)).unwrap();
        let body = || Full::new(Bytes::from_static(b"{}"));
        let (_, permit) = read_admitted_json_body::<serde_json::Value, _>(body(), 4, &admission)
            .await
            .unwrap();
        assert_eq!(admission.byte_budget.available_permits(), 0);
        let error = read_admitted_json_body::<serde_json::Value, _>(body(), 4, &admission)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Overloaded);
        drop(permit);
        assert_eq!(admission.byte_budget.available_permits(), 4);
        assert!(
            read_admitted_json_body::<serde_json::Value, _>(body(), 4, &admission)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn stalled_control_body_has_deadline_and_releases_reservation() {
        let admission = ControlBodyAdmission::new(4, Duration::from_millis(10)).unwrap();
        let body = StreamBody::new(stream::pending::<
            Result<Frame<Bytes>, std::convert::Infallible>,
        >());
        let error = read_admitted_json_body::<serde_json::Value, _>(body, 4, &admission)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("deadline exceeded"));
        assert_eq!(admission.byte_budget.available_permits(), 4);
    }

    #[tokio::test]
    async fn rejected_control_body_releases_reservation() {
        let admission = ControlBodyAdmission::new(4, Duration::from_secs(1)).unwrap();
        for bytes in [b"12345".as_slice(), b"{".as_slice()] {
            assert!(
                read_admitted_json_body::<serde_json::Value, _>(
                    Full::new(Bytes::copy_from_slice(bytes)),
                    4,
                    &admission,
                )
                .await
                .is_err()
            );
            assert_eq!(admission.byte_budget.available_permits(), 4);
        }
    }
}
