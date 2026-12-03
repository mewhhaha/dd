use super::*;

pub(super) fn cache_revalidation_key(
    worker_name: &str,
    generation: u64,
    payload: &CacheRevalidatePayload,
) -> String {
    let mut headers: Vec<(String, String)> = payload
        .headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
        .collect();
    headers.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    let header_key = crate::json::to_string(&headers).unwrap_or_default();
    format!(
        "{worker_name}:{generation}:{}:{}:{}:{header_key}",
        payload.cache_name.trim(),
        payload.method.trim().to_ascii_uppercase(),
        payload.url.trim()
    )
}

pub(super) fn append_internal_trace_headers(
    headers: &mut Vec<(String, String)>,
    worker: &str,
    generation: u64,
) {
    append_or_update_header(headers, INTERNAL_HEADER, "1");
    append_or_update_header(headers, INTERNAL_REASON_HEADER, "trace");
    append_or_update_header(headers, TRACE_SOURCE_WORKER_HEADER, worker);
    append_or_update_header(
        headers,
        TRACE_SOURCE_GENERATION_HEADER,
        generation.to_string().as_str(),
    );
}

pub(super) fn append_or_update_header(headers: &mut Vec<(String, String)>, key: &str, value: &str) {
    headers.retain(|(name, _)| !name.eq_ignore_ascii_case(key));
    headers.push((key.to_string(), value.to_string()));
}

pub(super) fn memory_owner_key(binding: &str, key: &str) -> String {
    format!("{}:{binding}{key}", binding.len())
}

pub(super) fn memory_handle_key(binding: &str, key: &str, handle: &str) -> String {
    format!("{}:{binding}{}:{key}{handle}", binding.len(), key.len())
}

fn internal_header_value<'a>(headers: &'a [(String, String)], key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
}

pub(super) fn parse_websocket_open_metadata(
    output: &WorkerOutput,
    expected_session_id: &str,
) -> Result<(String, String, String)> {
    if output.status != 101 {
        return Err(PlatformError::bad_request(
            "websocket upgrade rejected by worker",
        ));
    }
    let accepted = internal_header_value(&output.headers, INTERNAL_WS_ACCEPT_HEADER)
        .map(|value| value == "1")
        .unwrap_or(false);
    if !accepted {
        return Err(PlatformError::bad_request(
            "worker did not accept websocket request",
        ));
    }
    let handle = internal_header_value(&output.headers, INTERNAL_WS_HANDLE_HEADER)
        .map(str::to_string)
        .unwrap_or_else(|| expected_session_id.to_string());
    let binding = internal_header_value(&output.headers, INTERNAL_WS_BINDING_HEADER)
        .map(str::to_string)
        .ok_or_else(|| PlatformError::bad_request("missing websocket memory binding metadata"))?;
    let key = internal_header_value(&output.headers, INTERNAL_WS_KEY_HEADER)
        .map(str::to_string)
        .ok_or_else(|| PlatformError::bad_request("missing websocket memory key metadata"))?;
    if let Some(session_id) = internal_header_value(&output.headers, INTERNAL_WS_SESSION_HEADER)
        && session_id != expected_session_id
    {
        return Err(PlatformError::bad_request(
            "websocket session metadata mismatch",
        ));
    }
    Ok((handle, binding, key))
}

pub(super) fn strip_websocket_open_internal_headers(
    headers: &[(String, String)],
) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_ACCEPT_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_SESSION_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_HANDLE_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_BINDING_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_KEY_HEADER))
        .cloned()
        .collect()
}

pub(super) fn strip_websocket_frame_internal_headers(
    headers: &[(String, String)],
) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_ACCEPT_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_SESSION_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_HANDLE_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_BINDING_HEADER))
        .filter(|(name, _)| !name.eq_ignore_ascii_case(INTERNAL_WS_KEY_HEADER))
        .cloned()
        .collect()
}

pub(super) fn normalize_trace_path(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

pub(super) fn traceparent_from_headers(headers: &[(String, String)]) -> Option<&str> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("traceparent"))
        .map(|(_, value)| value.as_str())
}

#[cfg(feature = "otel")]
pub(super) fn set_span_parent_from_traceparent(span: &tracing::Span, traceparent: Option<&str>) {
    let Some(traceparent) = traceparent.filter(|value| !value.trim().is_empty()) else {
        return;
    };
    global::get_text_map_propagator(|propagator| {
        let extractor = TraceparentExtractor(traceparent);
        let parent = propagator.extract(&extractor);
        if parent.span().span_context().is_valid() {
            let _ = span.set_parent(parent);
        }
    });
}

#[cfg(not(feature = "otel"))]
pub(super) fn set_span_parent_from_traceparent(_span: &tracing::Span, _traceparent: Option<&str>) {}

#[cfg(feature = "otel")]
pub(super) struct TraceparentExtractor<'a>(&'a str);

#[cfg(feature = "otel")]
impl Extractor for TraceparentExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        if key.eq_ignore_ascii_case("traceparent") {
            Some(self.0)
        } else {
            None
        }
    }

    fn keys(&self) -> Vec<&str> {
        vec!["traceparent"]
    }
}

const RUNTIME_TOKEN_BATCH_SIZE: u64 = 4096;

#[inline]
fn next_runtime_token_id() -> u64 {
    use std::cell::Cell;
    thread_local! {
        static LOCAL_RANGE: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    }
    LOCAL_RANGE.with(|range| {
        let (cur, end) = range.get();
        if cur < end {
            range.set((cur + 1, end));
            cur
        } else {
            let base = NEXT_RUNTIME_TOKEN.fetch_add(RUNTIME_TOKEN_BATCH_SIZE, Ordering::Relaxed);
            range.set((base + 1, base + RUNTIME_TOKEN_BATCH_SIZE));
            base
        }
    })
}

pub(super) fn next_runtime_token_compact(prefix: &str) -> crate::ops::CompactToken {
    crate::ops::CompactToken::from_hex_token(prefix, next_runtime_token_id())
}

pub(super) fn next_runtime_token(prefix: &str) -> String {
    let mut value = next_runtime_token_id();
    let mut digits = [0u8; 16];
    let mut start = digits.len();
    loop {
        start -= 1;
        digits[start] = b"0123456789abcdef"[(value & 15) as usize];
        value >>= 4;
        if value == 0 {
            break;
        }
    }
    let hex = std::str::from_utf8(&digits[start..]).expect("hex digits are ASCII");
    let length = prefix
        .len()
        .checked_add(1 + hex.len())
        .expect("token length overflow");
    let mut token = String::with_capacity(length);
    token.push_str(prefix);
    token.push('-');
    token.push_str(hex);
    token
}
