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

const KV_L1_SETS: usize = 256;
const KV_L1_MAX_VALUE_BYTES: usize = 16 * 1024;

enum KvLocalValue {
    Missing,
    Utf8(Box<str>),
    Binary {
        bytes: Box<[u8]>,
        encoding: Box<str>,
    },
}

struct KvLocalEntry {
    shard: usize,
    epoch: u64,
    binding: Box<str>,
    key: Box<str>,
    value: KvLocalValue,
}

/// Per-isolate epoch-validated 2-way set-associative L1 cache for hot KV reads.
/// Lazily allocated on first hit so workers that do not touch KV pay zero bytes.
#[derive(Default)]
pub(crate) struct KvLocalL1 {
    sets: Option<Box<[[Option<KvLocalEntry>; 2]; KV_L1_SETS]>>,
    next_way: u8,
}

impl KvLocalL1 {
    #[inline]
    fn set_index(binding: &str, key: &str) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for part in [binding.as_bytes(), key.as_bytes()] {
            for &byte in part {
                h ^= u64::from(byte);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            h ^= 0xff;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        ((h ^ (h >> 32)) as usize) & (KV_L1_SETS - 1)
    }

    #[inline]
    fn lookup(&self, store: &KvStore, binding: &str, key: &str) -> Option<&KvLocalValue> {
        let sets = self.sets.as_ref()?;
        let set = &sets[Self::set_index(binding, key)];
        for entry in set.iter().flatten() {
            if entry.binding.as_ref() == binding && entry.key.as_ref() == key {
                if store.cache_shard_epoch(entry.shard) == entry.epoch {
                    return Some(&entry.value);
                }
                return None;
            }
        }
        None
    }

    fn insert(
        &mut self,
        shard: usize,
        epoch: u64,
        binding: &str,
        key: &str,
        value: Option<&crate::kv::KvValue>,
    ) {
        let local = match value {
            None => KvLocalValue::Missing,
            Some(v) => {
                if v.value.len() > KV_L1_MAX_VALUE_BYTES {
                    return;
                }
                if v.encoding == "utf8"
                    && let Ok(text) = std::str::from_utf8(&v.value)
                {
                    KvLocalValue::Utf8(text.into())
                } else {
                    KvLocalValue::Binary {
                        bytes: v.value.as_ref().into(),
                        encoding: v.encoding.as_str().into(),
                    }
                }
            }
        };
        let sets = self
            .sets
            .get_or_insert_with(|| Box::new(std::array::from_fn(|_| [None, None])));
        let set = &mut sets[Self::set_index(binding, key)];
        let new_entry = KvLocalEntry {
            shard,
            epoch,
            binding: binding.into(),
            key: key.into(),
            value: local,
        };
        for slot in set.iter_mut() {
            if slot.as_ref().is_none_or(|existing| {
                existing.binding.as_ref() == binding && existing.key.as_ref() == key
            }) {
                *slot = Some(new_entry);
                return;
            }
        }
        let way = usize::from(self.next_way & 1);
        self.next_way ^= 1;
        set[way] = Some(new_entry);
    }
}

pub(super) fn kv_get_cached_fast(
    state: &mut OpState,
    binding: &str,
    key: &str,
) -> Option<FastSyncValue> {
    let store = state.borrow::<KvStore>();
    let started = store.profile_enabled().then(Instant::now);
    let local = state.borrow::<KvLocalL1>().lookup(store, binding, key);
    let (value, time) = if let Some(local) = local {
        let time = current_time_boundary();
        let value = match local {
            KvLocalValue::Missing => FastSyncValue::Null,
            KvLocalValue::Utf8(text) => FastSyncValue::text(text),
            KvLocalValue::Binary { .. } => return None,
        };
        (value, time)
    } else {
        let worker = &state.borrow::<WorkerCacheNamespace>().0;
        let Some((cached, shard, epoch)) = store.try_get_cached_with_epoch(worker, binding, key)
        else {
            return Some(FastSyncValue::Undefined);
        };
        if let Some(epoch) = epoch {
            state
                .borrow_mut::<KvLocalL1>()
                .insert(shard, epoch, binding, key, cached.as_ref());
        }
        let time = current_time_boundary();
        let value = match cached {
            None => FastSyncValue::Null,
            Some(value) if value.encoding == "utf8" => {
                FastSyncValue::text(std::str::from_utf8(&value.value).ok()?)
            }
            Some(_) => return None,
        };
        (value, time)
    };
    record_frozen_clock(state, time);
    if let Some(started) = started {
        state.borrow::<KvStore>().record_profile(
            KvProfileMetricKind::OpGetValue,
            started.elapsed().as_micros() as u64,
            1,
        );
    }
    Some(value)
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

    // Fast path: isolate-local L1 validated by a single MESI-Shared shard epoch load.
    let l1_out = {
        let store = state.borrow::<KvStore>();
        state
            .try_borrow::<KvLocalL1>()
            .and_then(|l1| l1.lookup(store, &binding, &key))
            .map(|value| {
                let time = current_time_boundary();
                use std::fmt::Write as _;
                match value {
                    KvLocalValue::Missing => {
                        let mut s = String::with_capacity(32);
                        let _ = write!(s, "N{},{}", time.now_ms, time.perf_ms);
                        Ok(s)
                    }
                    KvLocalValue::Utf8(text) => {
                        let mut s = String::with_capacity(32 + text.len());
                        let _ = write!(s, "T{},{}:{}", time.now_ms, time.perf_ms, text);
                        Ok(s)
                    }
                    KvLocalValue::Binary { bytes, encoding } => {
                        let mut bodies = state.borrow::<HttpPreparedBodies>().clone();
                        bodies
                            .try_insert(Bytes::copy_from_slice(bytes))
                            .map(|value_handle| {
                                let mut s = String::with_capacity(48 + encoding.len());
                                let _ = write!(
                                    s,
                                    "H{},{}:{}:{}",
                                    time.now_ms, time.perf_ms, value_handle, encoding
                                );
                                s
                            })
                    }
                }
            })
    };
    if let Some(out) = l1_out {
        if let Some(started) = started {
            state.borrow::<KvStore>().record_profile(
                KvProfileMetricKind::OpGetValue,
                started.elapsed().as_micros() as u64,
                1,
            );
        }
        return out;
    }

    let hit = {
        let worker_name = &state.borrow::<WorkerCacheNamespace>().0;
        let store = state.borrow::<KvStore>();
        store.try_get_cached_with_epoch(worker_name, &binding, &key)
    };
    let Some((cached, shard, l1_epoch)) = hit else {
        return Ok(String::new());
    };
    if let Some(epoch) = l1_epoch
        && let Some(l1) = state.try_borrow_mut::<KvLocalL1>()
    {
        l1.insert(shard, epoch, &binding, &key, cached.as_ref());
    }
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

#[cfg(test)]
mod l1_tests {
    use super::*;

    #[tokio::test]
    async fn kv_l1_cache_serves_hits_and_invalidates_immediately_on_put_and_delete() {
        let dir = std::env::temp_dir().join(format!("dd-kv-l1-{}", uuid::Uuid::new_v4()));
        let state_store = storage::state::StateStore::open(dir.join("state"))
            .await
            .expect("state store");
        let kv = KvStore::from_state(state_store);
        kv.put("worker-a", "KV", "hot", "v1").await.expect("put v1");

        let mut op_state = OpState::default();
        op_state.put(kv.clone());
        op_state.put(WorkerCacheNamespace("worker-a".to_string()));
        op_state.put(HttpPreparedBodies::default());
        op_state.put(KvLocalL1::default());

        let r1 = op_kv_get_cached(&mut op_state, "KV".to_string(), "hot".to_string()).expect("r1");
        assert!(r1.starts_with('T') && r1.ends_with(":v1"), "r1={r1}");
        let r2 = op_kv_get_cached(&mut op_state, "KV".to_string(), "hot".to_string()).expect("r2");
        assert!(r2.starts_with('T') && r2.ends_with(":v1"), "r2={r2}");

        // Overwrite from another isolate immediately bumps shard epoch.
        kv.put("worker-a", "KV", "hot", "v2").await.expect("put v2");
        let r3 = op_kv_get_cached(&mut op_state, "KV".to_string(), "hot".to_string()).expect("r3");
        assert!(r3.starts_with('T') && r3.ends_with(":v2"), "r3={r3}");

        // Delete immediately invalidates L1 and exposes missing key.
        kv.delete("worker-a", "KV", "hot").await.expect("delete");
        let r4 = op_kv_get_cached(&mut op_state, "KV".to_string(), "hot".to_string()).expect("r4");
        assert!(r4.starts_with('N'), "r4={r4}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
