use super::*;

/// A cached response, its headers and body waiting behind handles.
#[derive(Debug, Serialize)]
pub(crate) struct CacheMatch {
    should_revalidate: bool,
    status: u16,
    headers_handle: u32,
    body_handle: u32,
}

const CACHE_L1_SLOTS: usize = 64;
const CACHE_L1_MAX_BODY_BYTES: usize = 64 * 1024;

struct CacheLocalEntry {
    shard: usize,
    epoch: u64,
    expires_at_ms: i64,
    swr_until_ms: i64,
    cache_name: Box<str>,
    method: Box<str>,
    url: Box<str>,
    status: u16,
    flat_headers: Rc<str>,
    headers: Arc<[(String, String)]>,
    body: Bytes,
}

/// Per-isolate epoch-validated direct-mapped L1 cache for Vary-free Cache API
/// hits. Lazily allocated on first hit so workers that do not use Cache API pay
/// zero bytes.
#[derive(Default)]
pub(crate) struct CacheLocalL1 {
    slots: Option<Box<[Option<CacheLocalEntry>; CACHE_L1_SLOTS]>>,
}

impl CacheLocalL1 {
    #[inline]
    fn slot_index(cache_name: &str, method: &str, url: &str) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for part in [cache_name.as_bytes(), method.as_bytes(), url.as_bytes()] {
            for &byte in part {
                h ^= u64::from(byte);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            h ^= 0xff;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        ((h ^ (h >> 32)) as usize) & (CACHE_L1_SLOTS - 1)
    }

    #[inline]
    fn normalize_method(method: &str) -> Option<&'static str> {
        let trimmed = method.trim();
        if trimmed.eq_ignore_ascii_case("GET") {
            Some("GET")
        } else if trimmed.eq_ignore_ascii_case("HEAD") {
            Some("HEAD")
        } else {
            None
        }
    }

    #[inline]
    fn lookup(
        &self,
        store: &CacheStore,
        cache_name: &str,
        method: &str,
        url: &str,
    ) -> Option<&CacheLocalEntry> {
        let slots = self.slots.as_ref()?;
        let entry = slots[Self::slot_index(cache_name, method, url)].as_ref()?;
        if entry.cache_name.as_ref() == cache_name
            && entry.method.as_ref() == method
            && entry.url.as_ref() == url
            && store.hot_shard_epoch(entry.shard) == entry.epoch
        {
            Some(entry)
        } else {
            None
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn insert(
        &mut self,
        meta: storage::cache::HotCacheL1Meta,
        cache_name: &str,
        method: &str,
        url: &str,
        status: u16,
        flat_headers: &str,
        body: &Bytes,
    ) {
        if body.len() > CACHE_L1_MAX_BODY_BYTES {
            return;
        }
        let slot = Self::slot_index(cache_name, method, url);
        let slots = self
            .slots
            .get_or_insert_with(|| Box::new(std::array::from_fn(|_| None)));
        slots[slot] = Some(CacheLocalEntry {
            shard: meta.shard,
            epoch: meta.shard_epoch,
            expires_at_ms: meta.expires_at_ms,
            swr_until_ms: meta.swr_until_ms,
            cache_name: cache_name.into(),
            method: method.into(),
            url: url.into(),
            status,
            flat_headers: flat_headers.into(),
            headers: Arc::from(crate::web::sorted_headers(split_cache_headers(
                flat_headers,
            ))),
            // Detach `Bytes` buffer so reads never bounce cross-core refcounts.
            body: Bytes::copy_from_slice(body),
        });
    }
}

fn split_cache_headers(flat: &str) -> Vec<(String, String)> {
    let mut headers = Vec::new();
    if !flat.is_empty() {
        let mut fields = flat.split('\0');
        while let (Some(name), Some(value)) = (fields.next(), fields.next()) {
            headers.push((name.to_owned(), value.to_owned()));
        }
    }
    headers
}

pub(super) struct PreparedCacheHit {
    status: u16,
    flat_headers: Rc<str>,
    headers: Option<Arc<[(String, String)]>>,
    body: Bytes,
    reservation: PreparedBodyReservation,
    head: bool,
    pub(super) consumed: bool,
}

#[derive(Default)]
pub(crate) struct PreparedCacheHits {
    slots: Vec<Option<PreparedCacheHit>>,
    free: Vec<u32>,
}

impl PreparedCacheHit {
    pub(super) fn status(&self) -> u16 {
        self.status
    }

    pub(super) fn headers_arc(&self) -> Option<Arc<[(String, String)]>> {
        self.headers.clone()
    }

    pub(super) fn body(&self) -> &Bytes {
        &self.body
    }

    pub(super) fn consume(&mut self) {
        self.reservation.release(self.body.len());
        self.headers = None;
        self.body = Bytes::new();
        self.consumed = true;
    }
}

impl PreparedCacheHits {
    fn insert(&mut self, hit: PreparedCacheHit) -> Option<u32> {
        if let Some(handle) = self.free.pop() {
            let slot = self.slots.get_mut((handle - 1) as usize)?;
            *slot = Some(hit);
            return Some(handle);
        }
        let next = u32::try_from(self.slots.len() + 1).ok()?;
        self.slots.push(Some(hit));
        Some(next)
    }

    pub(super) fn get_mut(&mut self, handle: u32) -> Option<&mut PreparedCacheHit> {
        let index = usize::try_from(handle.checked_sub(1)?).ok()?;
        self.slots.get_mut(index)?.as_mut()
    }

    fn remove(&mut self, handle: u32) -> Option<PreparedCacheHit> {
        let index = usize::try_from(handle.checked_sub(1)?).ok()?;
        let hit = self.slots.get_mut(index)?.take()?;
        self.free.push(handle);
        Some(hit)
    }
}

/// Consult only the epoch-validated Vary-free L1. All other cases go
/// through the same full request and revalidation path as before.
pub(super) fn cache_match_fast(
    state: &mut OpState,
    cache_name: &str,
    method: &str,
    url: &str,
    headers_handle: u32,
    _bypass_stale: u32,
) -> Option<FastSyncValue> {
    if headers_handle != 0 {
        return None;
    }
    let method = CacheLocalL1::normalize_method(method)?;
    let entry = state.borrow::<CacheLocalL1>().lookup(
        state.borrow::<CacheStore>(),
        cache_name.trim(),
        method,
        url,
    )?;
    let time = current_time_boundary();
    if time.now_ms as i64 > entry.expires_at_ms {
        return None;
    }
    let head = method == "HEAD";
    let null_body = head || matches!(entry.status, 101 | 204 | 205 | 304);
    let body = if null_body {
        Bytes::new()
    } else {
        entry.body.clone()
    };
    // Account for response metadata until the guest's finalizer runs, even
    // after direct delivery has handed the body to the HTTP writer.
    let retained = body.len() + std::mem::size_of::<(u32, PreparedCacheHit)>();
    let reservation = state
        .borrow::<HttpPreparedBodies>()
        .reserve(retained)
        .ok()?;
    let hit = PreparedCacheHit {
        status: entry.status,
        flat_headers: Rc::clone(&entry.flat_headers),
        headers: Some(Arc::clone(&entry.headers)),
        body,
        reservation,
        head,
        consumed: false,
    };
    let handle = state.try_borrow_mut::<PreparedCacheHits>()?.insert(hit)?;
    record_frozen_clock(state, time);
    Some(FastSyncValue::Number(handle))
}

#[derive(Serialize)]
pub(crate) struct MaterializedCacheHit {
    status: u16,
    flat_headers: String,
    body_handle: u32,
    head: bool,
    consumed: bool,
}

pub(crate) fn op_cache_hit_materialize(
    state: &mut OpState,
    handle: u32,
) -> std::result::Result<MaterializedCacheHit, OpError> {
    let hit = state
        .try_borrow_mut::<PreparedCacheHits>()
        .and_then(|hits| hits.remove(handle))
        .ok_or_else(|| OpError::new("prepared cache hit is unavailable"))?;
    drop(hit.reservation);
    let body_handle = state
        .borrow_mut::<HttpPreparedBodies>()
        .try_insert(hit.body)?;
    Ok(MaterializedCacheHit {
        status: hit.status,
        flat_headers: hit.flat_headers.to_string(),
        body_handle,
        head: hit.head,
        consumed: hit.consumed,
    })
}

pub(crate) fn op_cache_hit_drop(state: &mut OpState, handle: u32) {
    if let Some(hits) = state.try_borrow_mut::<PreparedCacheHits>() {
        hits.remove(handle);
    }
}

pub(super) fn cache_hit_drop_fast(state: &mut OpState, handle: u32) -> Option<FastSyncValue> {
    op_cache_hit_drop(state, handle);
    Some(FastSyncValue::Number(1))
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
    let trimmed_cache = cache_name.trim();
    let normalized_method = CacheLocalL1::normalize_method(&method);
    let can_use_l1 = normalized_method.is_some()
        && (headers_handle == 0
            || !state
                .borrow::<HttpPreparedHeaders>()
                .has_cache_control(headers_handle));

    if can_use_l1 && let Some(norm_method) = normalized_method {
        let time = current_time_boundary();
        let now_ms = time.now_ms as i64;
        let l1_hit = {
            let store = state.borrow::<CacheStore>();
            state
                .try_borrow::<CacheLocalL1>()
                .and_then(|l1| l1.lookup(store, trimmed_cache, norm_method, &url))
                .and_then(|entry| {
                    let revalidate = if now_ms <= entry.expires_at_ms {
                        false
                    } else if bypass_stale == 0
                        && now_ms <= entry.swr_until_ms
                        && entry.swr_until_ms > entry.expires_at_ms
                    {
                        true
                    } else {
                        return None;
                    };
                    let mut bodies = state.borrow::<HttpPreparedBodies>().clone();
                    let body_handle = bodies.try_insert(entry.body.clone());
                    Some(
                        (
                            entry.status,
                            revalidate,
                            entry.flat_headers.as_ref(),
                            body_handle,
                        )
                            .into_l1_string(time),
                    )
                })
        };
        if let Some(out) = l1_hit {
            if headers_handle != 0 {
                let _ = state
                    .borrow_mut::<HttpPreparedHeaders>()
                    .take(headers_handle);
            }
            return out;
        }
    }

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
        format!("worker:{worker}:{trimmed_cache}")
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
        .try_get_hot_fast(&request)
        .map_err(js_error)?;
    let Some(lookup) = hot else {
        return Ok(String::new());
    };
    let hit = match lookup {
        storage::cache::HotCacheLookup::Hit(hit) => hit,
        storage::cache::HotCacheLookup::Miss => {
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
    let Some(flat_headers) = hit.flat_headers else {
        return Ok(String::new());
    };
    if let (Some(meta), Some(norm_method)) = (hit.l1_meta, normalized_method)
        && let Some(l1) = state.try_borrow_mut::<CacheLocalL1>()
    {
        l1.insert(
            meta,
            trimmed_cache,
            norm_method,
            &request.url,
            hit.status,
            &flat_headers,
            &hit.body,
        );
    }
    if headers_handle != 0 {
        let _ = state
            .borrow_mut::<HttpPreparedHeaders>()
            .take(headers_handle);
    }
    let body_handle = state
        .borrow_mut::<HttpPreparedBodies>()
        .try_insert(hit.body)?;
    let time = current_time_boundary();
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64 + flat_headers.len());
    let _ = write!(
        out,
        "H{},{},{},{},{}:{}",
        hit.status,
        body_handle,
        u8::from(hit.revalidate),
        time.now_ms,
        time.perf_ms,
        flat_headers,
    );
    Ok(out)
}

trait CacheL1Format {
    fn into_l1_string(self, time: TimeBoundary) -> std::result::Result<String, OpError>;
}

impl CacheL1Format for (u16, bool, &str, std::result::Result<u32, OpError>) {
    fn into_l1_string(self, time: TimeBoundary) -> std::result::Result<String, OpError> {
        let (status, revalidate, flat_headers, body_handle) = self;
        let body_handle = body_handle?;
        use std::fmt::Write as _;
        let mut out = String::with_capacity(64 + flat_headers.len());
        let _ = write!(
            out,
            "H{},{},{},{},{}:{}",
            status,
            body_handle,
            u8::from(revalidate),
            time.now_ms,
            time.perf_ms,
            flat_headers,
        );
        Ok(out)
    }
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

#[cfg(test)]
mod l1_tests {
    use super::*;

    fn extract_body_handle(encoded: &str) -> u32 {
        assert!(
            encoded.starts_with('H'),
            "expected hot hit, got {encoded:?}"
        );
        let meta = encoded[1..].split(':').next().expect("meta");
        meta.split(',')
            .nth(1)
            .expect("body_handle")
            .parse()
            .expect("u32")
    }

    #[tokio::test]
    async fn cache_l1_cache_serves_hits_and_invalidates_immediately_on_put_and_delete() {
        let dir = std::env::temp_dir().join(format!("dd-cache-l1-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store = CacheStore::open(dir.join("cache.db"), crate::cache::CacheConfig::default())
            .await
            .expect("cache store");
        let req = CacheRequest {
            cache_name: "worker:worker-a:default".to_string(),
            method: "GET".to_string(),
            url: "https://example.com/item".to_string(),
            headers: Vec::new(),
            bypass_stale: false,
        };
        let put_v1 = store
            .put(
                &req,
                CacheResponse {
                    status: 200,
                    headers: vec![
                        ("content-type".to_string(), "text/plain".to_string()),
                        ("cache-control".to_string(), "max-age=60".to_string()),
                    ],
                    body: Bytes::from_static(b"body-v1"),
                },
            )
            .await
            .expect("put v1");
        assert!(put_v1);

        let mut op_state = OpState::default();
        op_state.put(store.clone());
        op_state.put(WorkerCacheNamespace("worker-a".to_string()));
        op_state.put(HttpPreparedBodies::default());
        op_state.put(HttpPreparedHeaders::default());
        op_state.put(CacheLocalL1::default());

        // First call populates L1, second call serves directly from L1.
        for _ in 0..2 {
            let encoded = op_cache_match_hot(
                &mut op_state,
                "default".to_string(),
                "GET".to_string(),
                "https://example.com/item".to_string(),
                0,
                0,
            )
            .expect("match v1");
            let handle = extract_body_handle(&encoded);
            let body = op_state
                .borrow_mut::<HttpPreparedBodies>()
                .take(handle)
                .expect("body");
            assert_eq!(body.as_ref(), b"body-v1");
        }

        // Overwrite immediately invalidates isolate L1.
        store
            .put(
                &req,
                CacheResponse {
                    status: 200,
                    headers: vec![
                        ("content-type".to_string(), "text/plain".to_string()),
                        ("cache-control".to_string(), "max-age=60".to_string()),
                    ],
                    body: Bytes::from_static(b"body-v2"),
                },
            )
            .await
            .expect("put v2");
        let encoded = op_cache_match_hot(
            &mut op_state,
            "default".to_string(),
            "GET".to_string(),
            "https://example.com/item".to_string(),
            0,
            0,
        )
        .expect("match v2");
        let handle = extract_body_handle(&encoded);
        let body = op_state
            .borrow_mut::<HttpPreparedBodies>()
            .take(handle)
            .expect("body");
        assert_eq!(body.as_ref(), b"body-v2");

        // Delete immediately invalidates L1 (no stale hit).
        assert!(store.delete(&req).await.expect("delete"));
        let after_delete = op_cache_match_hot(
            &mut op_state,
            "default".to_string(),
            "GET".to_string(),
            "https://example.com/item".to_string(),
            0,
            0,
        )
        .expect("match after delete");
        assert!(
            !after_delete.starts_with('H'),
            "expected miss after delete, got {after_delete:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
