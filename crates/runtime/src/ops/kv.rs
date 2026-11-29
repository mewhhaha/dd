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
    let started = Instant::now();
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
    store.record_profile(
        KvProfileMetricKind::OpGetValue,
        started.elapsed().as_micros() as u64,
        1,
    );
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
