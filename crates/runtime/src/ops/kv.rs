use super::*;

/// A stored value, its bytes waiting behind a handle or inlined for UTF-8 strings.
#[derive(Debug, Serialize)]
pub(crate) struct KvValue {
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    value_handle: u32,
    encoding: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct KvListItem {
    key: String,
    value_handle: u32,
    encoding: String,
}

/// Synchronous RAM-cache probe for `KV.get` returning a single zero-JSON
/// tagged string with the frozen clock boundary attached:
/// - `""` on cache miss (caller falls back to async `op_kv_get`)
/// - `"N<now>,<perf>"` on cached missing key
/// - `"T<now>,<perf>:<utf8>"` on cached UTF-8 string hit
/// - `"H<now>,<perf>:<handle>:<encoding>"` on cached binary hit
pub(crate) fn op_kv_get_cached(
    state: &mut OpState,
    binding: String,
    key: String,
) -> std::result::Result<String, OpError> {
    let profile = state.borrow::<KvStore>().profile_enabled();
    let started = profile.then(Instant::now);
    let hit = {
        let worker_name = &state.borrow::<WorkerCacheNamespace>().0;
        let store = state.borrow::<KvStore>();
        store.try_get_cached(worker_name, &binding, &key)
    };
    let Some(cached) = hit else {
        return Ok(String::new());
    };
    let time = current_time_boundary();
    let out = match cached {
        None => {
            use std::fmt::Write as _;
            let mut s = String::with_capacity(32);
            let _ = write!(s, "N{},{}", time.now_ms, time.perf_ms);
            Ok(s)
        }
        Some(value) => {
            use std::fmt::Write as _;
            if value.encoding == "utf8"
                && let Ok(text) = std::str::from_utf8(&value.value)
            {
                let mut s = String::with_capacity(32 + text.len());
                let _ = write!(s, "T{},{}:{}", time.now_ms, time.perf_ms, text);
                Ok(s)
            } else {
                let mut bodies = state.borrow::<HttpPreparedBodies>().clone();
                bodies.try_insert(value.value).map(|value_handle| {
                    let mut s = String::with_capacity(48 + value.encoding.len());
                    let _ = write!(
                        s,
                        "H{},{}:{}:{}",
                        time.now_ms, time.perf_ms, value_handle, value.encoding
                    );
                    s
                })
            }
        }
    };
    if let Some(started) = started {
        state.borrow::<KvStore>().record_profile(
            KvProfileMetricKind::OpGetValue,
            started.elapsed().as_micros() as u64,
            1,
        );
    }
    out
}

/// The value stored under `key`, or `null` when there is none.
pub(crate) async fn op_kv_get(
    state: Rc<RefCell<OpState>>,
    binding: String,
    key: String,
) -> std::result::Result<Option<KvValue>, OpError> {
    let (worker_name, store, mut bodies) = {
        let op_state = state.borrow();
        (
            op_state.borrow::<WorkerCacheNamespace>().0.clone(),
            op_state.borrow::<KvStore>().clone(),
            op_state.borrow::<HttpPreparedBodies>().clone(),
        )
    };
    let started = store.profile_enabled().then(Instant::now);
    let result = match store.get(&worker_name, &binding, &key).await {
        Ok(Some(value)) => {
            if value.encoding == "utf8"
                && let Ok(text) = std::str::from_utf8(&value.value)
            {
                Ok(Some(KvValue {
                    text: Some(text.to_owned()),
                    value_handle: 0,
                    encoding: value.encoding,
                }))
            } else {
                bodies.try_insert(value.value).map(|value_handle| {
                    Some(KvValue {
                        text: None,
                        value_handle,
                        encoding: value.encoding,
                    })
                })
            }
        }
        Ok(None) => Ok(None),
        Err(error) => Err(OpError::new(format!("kv get {key}: {error}"))),
    };
    if let Some(started) = started {
        store.record_profile(
            KvProfileMetricKind::OpGetValue,
            started.elapsed().as_micros() as u64,
            1,
        );
    }
    result
}

pub(crate) fn op_kv_profile_record(
    state: &mut OpState,
    metric: String,
    duration_us: u32,
    items: u32,
) {
    let kind = match metric.as_str() {
        "js_request_total" => KvProfileMetricKind::JsRequestTotal,
        _ => return,
    };
    let store = state.borrow::<KvStore>().clone();
    store.record_profile(kind, u64::from(duration_us), u64::from(items.max(1)));
}

pub(crate) fn op_kv_profile_take(state: &mut OpState) -> KvProfileSnapshot {
    let store = state.borrow::<KvStore>().clone();
    store.take_profile_snapshot_and_reset()
}

pub(crate) fn op_kv_profile_reset(state: &mut OpState) {
    let store = state.borrow::<KvStore>().clone();
    store.reset_profile();
}

pub(crate) async fn op_kv_put(
    state: Rc<RefCell<OpState>>,
    binding: String,
    key: String,
    value: String,
) -> std::result::Result<(), OpError> {
    let worker_name = state.borrow().borrow::<WorkerCacheNamespace>().0.clone();
    let store = state.borrow().borrow::<KvStore>().clone();
    store
        .put(&worker_name, &binding, &key, &value)
        .await
        .map_err(|error| OpError::new(format!("kv put {key}: {error}")))?;
    Ok(())
}

pub(crate) async fn op_kv_put_bytes(
    state: Rc<RefCell<OpState>>,
    binding: String,
    key: String,
    encoding: String,
    value: JsBuffer,
) -> std::result::Result<(), OpError> {
    let worker_name = state.borrow().borrow::<WorkerCacheNamespace>().0.clone();
    let value = Bytes::copy_from_slice(value.as_ref());
    let store = state.borrow().borrow::<KvStore>().clone();
    store
        .put_value(&worker_name, &binding, &key, value.as_ref(), &encoding)
        .await
        .map_err(|error| OpError::new(format!("kv put {key}: {error}")))?;
    Ok(())
}

pub(crate) async fn op_kv_delete(
    state: Rc<RefCell<OpState>>,
    binding: String,
    key: String,
) -> std::result::Result<(), OpError> {
    let worker_name = state.borrow().borrow::<WorkerCacheNamespace>().0.clone();
    let store = state.borrow().borrow::<KvStore>().clone();
    store
        .delete(&worker_name, &binding, &key)
        .await
        .map_err(|error| OpError::new(format!("kv delete {key}: {error}")))?;
    Ok(())
}

pub(crate) async fn op_kv_list(
    state: Rc<RefCell<OpState>>,
    binding: String,
    prefix: String,
    limit: u32,
) -> std::result::Result<Vec<KvListItem>, OpError> {
    let (worker_name, store, mut bodies) = {
        let op_state = state.borrow();
        (
            op_state.borrow::<WorkerCacheNamespace>().0.clone(),
            op_state.borrow::<KvStore>().clone(),
            op_state.borrow::<HttpPreparedBodies>().clone(),
        )
    };
    let clamped_limit = limit.clamp(1, 1000) as usize;
    let values = store
        .list(&worker_name, &binding, &prefix, clamped_limit)
        .await
        .map_err(|error| OpError::new(format!("kv list {prefix}: {error}")))?;
    let mut items = Vec::with_capacity(values.len());
    for entry in values {
        match bodies.try_insert(entry.value) {
            Ok(value_handle) => items.push(KvListItem {
                key: entry.key,
                value_handle,
                encoding: entry.encoding,
            }),
            Err(error) => {
                for item in items {
                    bodies.take(item.value_handle);
                }
                return Err(error);
            }
        }
    }
    Ok(items)
}
