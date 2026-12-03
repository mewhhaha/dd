use super::*;

/// A cached response, its headers and body waiting behind handles.
#[derive(Debug, Serialize)]
pub(crate) struct CacheMatch {
    should_revalidate: bool,
    status: u16,
    headers_handle: u32,
    body_handle: u32,
}

/// Synchronous hot-cache probe for `caches.*.match()`:
/// - `""` when SQLite disk fallback is required (leaves `headers_handle` intact)
/// - `"N<now>,<perf>"` on confirmed miss with no on-disk cache DB
/// - `"H<status>,<body_handle>,<reval>,<now>,<perf>:<k>\0<v>..."` on hot RAM hit
pub(crate) fn op_cache_match_hot(
    state: &mut OpState,
    cache_name: String,
    method: String,
    url: String,
    headers_handle: u32,
    bypass_stale: u32,
) -> std::result::Result<String, OpError> {
    let headers = if headers_handle == 0 {
        Vec::new()
    } else {
        state
            .borrow::<HttpPreparedHeaders>()
            .peek_cloned(headers_handle)
            .unwrap_or_default()
    };
    let scoped_name = {
        let worker = &state.borrow::<WorkerCacheNamespace>().0;
        format!("worker:{worker}:{}", cache_name.trim())
    };
    let request = CacheRequest {
        cache_name: scoped_name,
        method,
        url,
        headers,
        bypass_stale: bypass_stale != 0,
    };
    let hot = state
        .borrow::<CacheStore>()
        .try_get_hot(&request)
        .map_err(js_error)?;
    let Some(lookup) = hot else {
        return Ok(String::new());
    };
    let (mut response, should_revalidate) = match lookup {
        CacheLookup::Fresh(response) => (response, false),
        CacheLookup::StaleWhileRevalidate(response) => (response, true),
        CacheLookup::StaleIfError(_) | CacheLookup::Miss => {
            if headers_handle != 0 {
                let _ = state
                    .borrow_mut::<HttpPreparedHeaders>()
                    .take(headers_handle);
            }
            let time = current_time_boundary();
            use std::fmt::Write as _;
            let mut out = String::with_capacity(32);
            let _ = write!(out, "N{},{}", time.now_ms, time.perf_ms);
            return Ok(out);
        }
    };
    crate::web::normalize_headers(&mut response.headers)?;
    if response
        .headers
        .iter()
        .any(|(k, v)| k.contains('\0') || v.contains('\0'))
    {
        return Ok(String::new());
    }
    if headers_handle != 0 {
        let _ = state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(headers_handle);
    }
    let body_handle = state
        .borrow_mut::<HttpPreparedBodies>()
        .try_insert(response.body)?;
    let time = current_time_boundary();
    let header_bytes: usize = response
        .headers
        .iter()
        .map(|(k, v)| k.len() + v.len() + 2)
        .sum();
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64 + header_bytes);
    let _ = write!(
        out,
        "H{},{},{},{},{}:",
        response.status,
        body_handle,
        u8::from(should_revalidate),
        time.now_ms,
        time.perf_ms,
    );
    for (i, (k, v)) in response.headers.iter().enumerate() {
        if i > 0 {
            out.push('\0');
        }
        out.push_str(k);
        out.push('\0');
        out.push_str(v);
    }
    Ok(out)
}

/// The cached response for a request, or `null` on a miss.
pub(crate) async fn op_cache_match(
    state: Rc<RefCell<OpState>>,
    cache_name: String,
    method: String,
    url: String,
    headers_handle: u32,
    bypass_stale: u32,
) -> std::result::Result<Option<CacheMatch>, OpError> {
    let (headers, store, mut prepared_headers, mut prepared_bodies, scoped_name) = {
        let mut op_state = state.borrow_mut();
        let headers = op_state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(headers_handle)
            .unwrap_or_default();
        let store = op_state.borrow::<CacheStore>().clone();
        let prepared_headers = op_state.borrow::<HttpPreparedHeaders>().clone();
        let prepared_bodies = op_state.borrow::<HttpPreparedBodies>().clone();
        let worker = &op_state.borrow::<WorkerCacheNamespace>().0;
        let scoped_name = format!("worker:{worker}:{}", cache_name.trim());
        (
            headers,
            store,
            prepared_headers,
            prepared_bodies,
            scoped_name,
        )
    };
    let request = CacheRequest {
        cache_name: scoped_name,
        method,
        url,
        headers,
        bypass_stale: bypass_stale != 0,
    };
    Ok(match store.get(&request).await.map_err(js_error)? {
        CacheLookup::Fresh(response) => Some(cache_match_hit(
            &mut prepared_headers,
            &mut prepared_bodies,
            response,
            false,
        )?),
        CacheLookup::StaleWhileRevalidate(response) => Some(cache_match_hit(
            &mut prepared_headers,
            &mut prepared_bodies,
            response,
            true,
        )?),
        CacheLookup::StaleIfError(_) | CacheLookup::Miss => None,
    })
}

fn cache_match_hit(
    prepared_headers: &mut HttpPreparedHeaders,
    prepared_bodies: &mut HttpPreparedBodies,
    mut response: CacheResponse,
    should_revalidate: bool,
) -> std::result::Result<CacheMatch, OpError> {
    crate::web::normalize_headers(&mut response.headers)?;
    let body_handle = prepared_bodies.try_insert(response.body)?;
    let headers_handle = prepared_headers.insert(response.headers);
    Ok(CacheMatch {
        should_revalidate,
        status: response.status,
        headers_handle,
        body_handle,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn op_cache_put(
    state: Rc<RefCell<OpState>>,
    cache_name: String,
    method: String,
    url: String,
    request_headers_handle: u32,
    response_status: u16,
    response_headers_handle: u32,
    response_body_handle: u32,
) -> std::result::Result<(), OpError> {
    let (request_headers, response_headers, body) = {
        let mut op_state = state.borrow_mut();
        let request_headers = op_state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(request_headers_handle)
            .unwrap_or_default();
        let response_headers = op_state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(response_headers_handle)
            .unwrap_or_default();
        let body = op_state
            .borrow_mut::<HttpPreparedBodies>()
            .take(response_body_handle)
            .unwrap_or_default();
        (request_headers, response_headers, body)
    };
    let request = CacheRequest {
        cache_name: scoped_cache_name(&state, &cache_name),
        method,
        url,
        headers: request_headers,
        bypass_stale: false,
    };
    let response = CacheResponse {
        status: response_status,
        headers: response_headers,
        body,
    };
    let store = state.borrow().borrow::<CacheStore>().clone();
    store.put(&request, response).await.map_err(js_error)?;
    Ok(())
}

pub(crate) async fn op_cache_delete(
    state: Rc<RefCell<OpState>>,
    cache_name: String,
    method: String,
    url: String,
    headers_handle: u32,
) -> std::result::Result<bool, OpError> {
    let headers = state
        .borrow_mut()
        .borrow_mut::<HttpPreparedHeaders>()
        .take(headers_handle)
        .unwrap_or_default();
    let request = CacheRequest {
        cache_name: scoped_cache_name(&state, &cache_name),
        method,
        url,
        headers,
        bypass_stale: false,
    };

    let store = state.borrow().borrow::<CacheStore>().clone();
    store.delete(&request).await.map_err(js_error)
}

fn scoped_cache_name(state: &Rc<RefCell<OpState>>, cache_name: &str) -> String {
    let state = state.borrow();
    let worker = &state.borrow::<WorkerCacheNamespace>().0;
    format!("worker:{worker}:{}", cache_name.trim())
}

pub(crate) fn op_cache_revalidate(
    state: &mut OpState,
    cache_name: String,
    method: String,
    url: String,
    headers_handle: u32,
) {
    let headers = state
        .borrow_mut::<HttpPreparedHeaders>()
        .take(headers_handle)
        .unwrap_or_default();
    let _ = emit_isolate_event(
        state,
        IsolateEventPayload::CacheRevalidate(CacheRevalidatePayload {
            cache_name,
            method,
            url,
            headers,
        }),
    );
}
