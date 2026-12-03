//! Memory read handles and operations.

use super::*;

/// Synchronous RAM-cache fast path for `MemoryStub.read()`.
/// Returns `(handle, now_ms, perf_ms)` on cache hit, or `(0, 0, 0.0)` on miss
/// so JavaScript falls back to async `op_memory_read_begin`.
pub(in crate::ops) fn op_memory_read_begin_cached(
    state: &mut OpState,
    request_context_handle: u32,
    binding: String,
    key: String,
) -> std::result::Result<(u32, u64, f64), OpError> {
    if binding.is_empty() || key.is_empty() || binding.len() + key.len() > 1024 {
        return Err(js_error(PlatformError::bad_request(
            "memory read requires binding and key within 1024 bytes",
        )));
    }
    let request = state
        .borrow::<RequestSecretContexts>()
        .get(request_context_handle)
        .ok_or_else(|| js_error(PlatformError::runtime("memory read request is unavailable")))?;
    if request.is_canceled() {
        return Err(js_error(PlatformError::runtime(
            "memory read request was canceled",
        )));
    }
    let profile = state.borrow::<MemoryStore>().profile_enabled();
    let started = profile.then(Instant::now);

    // Fast path: isolate-local 2-way L1 validated by one MESI-Shared shard epoch load.
    let l1_hit = {
        let store = state.borrow::<MemoryStore>();
        state.try_borrow::<MemoryLocalL1>().and_then(|l1| {
            let (snapshot, limits_valid) = l1.lookup(store, &binding, &key)?;
            store.record_local_snapshot_hit(l1.isolate_slot());
            Some((MemoryReadSnapshot::Local(snapshot), limits_valid))
        })
    };

    let (snapshot, limits_valid) = if let Some(hit) = l1_hit {
        hit
    } else {
        let namespace = {
            let worker = &state.borrow::<WorkerCacheNamespace>().0;
            crate::memory::worker_namespace(worker, &binding)
        };
        let hit_slot = state
            .try_borrow::<MemoryLocalL1>()
            .map_or(0, MemoryLocalL1::isolate_slot);
        let cached = state
            .borrow::<MemoryStore>()
            .try_cached_snapshot_with_epoch(&namespace, &key, hit_slot)
            .map_err(|error| OpError::custom(MEMORY_STORAGE_FAILURE, error.to_string()))?;
        let Some(cached) = cached else {
            return Ok((0, 0, 0.0));
        };
        let limits_valid = cached.limits_valid;
        let read_snapshot = if let Some(epoch) = cached.l1_epoch
            && let Some(l1) = state.try_borrow_mut::<MemoryLocalL1>()
            && let Some(local) = l1.insert(
                cached.shard,
                epoch,
                &binding,
                &key,
                &cached.snapshot,
                limits_valid,
            ) {
            MemoryReadSnapshot::Local(local)
        } else {
            MemoryReadSnapshot::Shared(cached.snapshot)
        };
        (read_snapshot, limits_valid)
    };
    if let Some(started) = started {
        state.borrow::<MemoryStore>().record_profile(
            MemoryProfileMetricKind::OpSnapshot,
            started.elapsed().as_micros() as u64,
            1,
        );
    }
    if !limits_valid {
        snapshot.validate_limits().map_err(js_error)?;
    }
    let handle = state
        .borrow_mut::<MemoryReadHandles>()
        .insert(
            MemoryReadHandle {
                request_context_handle,
                snapshot,
            },
            MEMORY_MAX_READ_HANDLES_PER_REQUEST,
        )
        .map_err(js_error)?;
    super::mark_memory_handles_touched(state);
    let time = current_time_boundary();
    Ok((handle, time.now_ms, time.perf_ms))
}

/// Opens a read handle on the entry's committed snapshot.
pub(in crate::ops) async fn op_memory_read_begin(
    state: Rc<RefCell<OpState>>,
    request_context_handle: u32,
    binding: String,
    key: String,
) -> std::result::Result<u32, OpError> {
    let mut storage_failure = false;
    let result: Result<u32> = async {
        if binding.is_empty() || key.is_empty() || binding.len() + key.len() > 1024 {
            return Err(PlatformError::bad_request(
                "memory read requires binding and key within 1024 bytes",
            ));
        }
        let (store, namespace, (canceled, canceled_notify)) = {
            let op_state = state.borrow();
            let request = op_state
                .borrow::<RequestSecretContexts>()
                .get(request_context_handle)
                .ok_or_else(|| PlatformError::runtime("memory read request is unavailable"))?;
            let worker = &op_state.borrow::<WorkerCacheNamespace>().0;
            (
                op_state.borrow::<MemoryStore>().clone(),
                crate::memory::worker_namespace(worker, &binding),
                request.cancellation(),
            )
        };
        if canceled.load(Ordering::SeqCst) {
            return Err(PlatformError::runtime("memory read request was canceled"));
        }
        let started = store.profile_enabled().then(Instant::now);
        let (snapshot, limits_valid) = match store.try_cached_snapshot(&namespace, &key) {
            Ok(Some(hit)) => hit,
            Ok(None) => {
                let cancellation = canceled_notify.notified();
                tokio::pin!(cancellation);
                cancellation.as_mut().enable();
                if canceled.load(Ordering::SeqCst) {
                    return Err(PlatformError::runtime("memory read request was canceled"));
                }
                let snap = tokio::select! {
                    biased;
                    _ = &mut cancellation => return Err(PlatformError::runtime("memory read request was canceled")),
                    result = store.snapshot(&namespace, &key) => result.inspect_err(|_| {
                        storage_failure = true;
                    })?,
                };
                (snap, false)
            }
            Err(error) => {
                storage_failure = true;
                return Err(error);
            }
        };
        if let Some(started) = started {
            store.record_profile(
                MemoryProfileMetricKind::OpSnapshot,
                started.elapsed().as_micros() as u64,
                1,
            );
        }
        if !limits_valid {
            snapshot.validate_limits()?;
        }
        let mut op_state = state.borrow_mut();
        if op_state
            .borrow::<RequestSecretContexts>()
            .get(request_context_handle)
            .is_none_or(RequestSecretContext::is_canceled)
        {
            return Err(PlatformError::runtime("memory read request was canceled"));
        }
        let handle = op_state.borrow_mut::<MemoryReadHandles>().insert(
            MemoryReadHandle {
                request_context_handle,
                snapshot: MemoryReadSnapshot::Shared(snapshot),
            },
            MEMORY_MAX_READ_HANDLES_PER_REQUEST,
        )?;
        super::mark_memory_handles_touched(&mut op_state);
        Ok(handle)
    }
    .await;
    result.map_err(|error| {
        if storage_failure {
            OpError::custom(MEMORY_STORAGE_FAILURE, error.to_string())
        } else {
            js_error(error)
        }
    })
}

pub(in crate::ops) fn op_memory_read_close(state: &mut OpState, read_handle: u32) {
    state.borrow_mut::<MemoryReadHandles>().remove(read_handle);
}

pub(super) fn memory_snapshot_record(
    snapshot: &crate::memory::MemorySnapshot,
    key: &str,
) -> Option<MemoryReadValue> {
    // Persisted snapshots and committed deltas both keep binary key order.
    let index = snapshot
        .entries
        .binary_search_by(|entry| entry.key.as_str().cmp(key))
        .ok()?;
    let entry = &snapshot.entries[index];
    (!entry.deleted).then(|| {
        // JavaScript receives its own value, never the shared snapshot's storage.
        MemoryReadValue::from_bytes(&entry.value, entry.encoding.clone())
    })
}

pub(super) fn memory_read_handle(
    state: &OpState,
    read_handle: u32,
) -> std::result::Result<&MemoryReadHandle, OpError> {
    state
        .borrow::<MemoryReadHandles>()
        .get(read_handle)
        .ok_or_else(|| OpError::new("memory read handle is invalid"))
}

/// Zero-JSON tagged string fast path for reading a key from an open snapshot:
/// `"N"` = missing/deleted, `"T<utf8>"` = UTF-8 string value, `"B"` = binary
/// value (caller falls back to `op_memory_read_get`).
pub(super) fn encode_memory_snapshot_fast(
    snapshot: &crate::memory::MemorySnapshot,
    key: &str,
) -> String {
    let Ok(index) = snapshot
        .entries
        .binary_search_by(|entry| entry.key.as_str().cmp(key))
    else {
        return "N".to_owned();
    };
    let entry = &snapshot.entries[index];
    if entry.deleted {
        return "N".to_owned();
    }
    if entry.encoding == "utf8"
        && let Ok(text) = std::str::from_utf8(&entry.value)
    {
        let mut out = String::with_capacity(1 + text.len());
        out.push('T');
        out.push_str(text);
        return out;
    }
    "B".to_owned()
}

pub(in crate::ops) fn op_memory_read_get_fast(
    state: &mut OpState,
    read_handle: u32,
    key: String,
) -> std::result::Result<String, OpError> {
    let read = memory_read_handle(state, read_handle)?;
    Ok(encode_memory_snapshot_fast(&read.snapshot, &key))
}

/// The value the snapshot holds for `key`, or `null` when it holds none.
pub(in crate::ops) fn op_memory_read_get(
    state: &mut OpState,
    read_handle: u32,
    key: String,
) -> std::result::Result<Option<MemoryReadValue>, OpError> {
    let read = memory_read_handle(state, read_handle)?;
    Ok(memory_snapshot_record(&read.snapshot, &key))
}

pub(in crate::ops) fn op_memory_read_list(
    state: &mut OpState,
    read_handle: u32,
    prefix: String,
) -> std::result::Result<Vec<String>, OpError> {
    let read = memory_read_handle(state, read_handle)?;
    Ok(read
        .snapshot
        .entries
        .iter()
        .filter(|entry| !entry.deleted && entry.key.starts_with(&prefix))
        .map(|entry| entry.key.clone())
        .collect())
}
