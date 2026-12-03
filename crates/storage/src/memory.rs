use crate::state::{MemoryWritePayload, STATE_SHARDS, StateStore, WriteOptions, storage_error};
use crate::turso_util::{
    AlignedAtomicU64, CACHE_SHARDS, EpochWriteGuard, cache_shard_2, execute_cached, query_cached,
};
use bytes::Bytes;
use common::{PlatformError, Result};
use serde::Serialize;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use turso::Value;

pub const DEFAULT_MEMORY_SNAPSHOT_CACHE_MAX_ENTRIES: usize = 4096;
pub const DEFAULT_MEMORY_SNAPSHOT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const MEMORY_ENTITY_MAX_VALUE_BYTES: usize = 16 * 1024 * 1024;
pub const MEMORY_ENTITY_MAX_METADATA_BYTES: usize = 4 * 1024 * 1024;
pub const MEMORY_ENTITY_MAX_ENTRIES: usize = 16_384;
pub const DEFAULT_OUTBOX_CLAIM_BYTE_LIMIT: usize = 64 * 1024 * 1024;

pub fn worker_namespace(worker: &str, binding: &str) -> String {
    format!("{}:{worker}{binding}", worker.len())
}

#[derive(Clone)]
pub struct MemoryStore {
    state: Arc<StateStore>,
    profile: Arc<MemoryProfile>,
    snapshots: Arc<SnapshotCache>,
}
#[derive(Clone)]
pub struct CachedMemorySnapshot {
    pub snapshot: Arc<MemorySnapshot>,
    pub limits_valid: bool,
    pub shard: usize,
    pub l1_epoch: Option<u64>,
}

pub(crate) type MemorySnapshotKey = (String, String);

trait SnapshotKeyLookup {
    fn parts(&self) -> (&str, &str);
}

impl PartialEq for dyn SnapshotKeyLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn SnapshotKeyLookup + '_ {}

impl Hash for dyn SnapshotKeyLookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl SnapshotKeyLookup for MemorySnapshotKey {
    fn parts(&self) -> (&str, &str) {
        (&self.0, &self.1)
    }
}

impl<'a> Borrow<dyn SnapshotKeyLookup + 'a> for MemorySnapshotKey {
    fn borrow(&self) -> &(dyn SnapshotKeyLookup + 'a) {
        self
    }
}

struct SnapshotKeyRef<'a>(&'a str, &'a str);

impl SnapshotKeyLookup for SnapshotKeyRef<'_> {
    fn parts(&self) -> (&str, &str) {
        (self.0, self.1)
    }
}

struct CachedSnapshot {
    snapshot: Arc<MemorySnapshot>,
    limits_valid: bool,
    bytes: usize,
    last_seen: AtomicU64,
    referenced: AtomicBool,
}

#[derive(Default)]
struct ShardSnapshotEntries {
    entries: HashMap<MemorySnapshotKey, CachedSnapshot>,
    keys: Vec<MemorySnapshotKey>,
    clock_hand: usize,
    bytes: usize,
}

impl ShardSnapshotEntries {
    fn remove_key(&mut self, key: &MemorySnapshotKey) -> Option<(Arc<MemorySnapshot>, usize)> {
        let removed = self.entries.remove(key)?;
        self.bytes -= removed.bytes;
        if let Some(pos) = self.keys.iter().position(|k| k == key) {
            self.keys.swap_remove(pos);
            if self.clock_hand >= self.keys.len() {
                self.clock_hand = 0;
            }
        }
        Some((removed.snapshot, removed.bytes))
    }

    fn insert_key(
        &mut self,
        key: MemorySnapshotKey,
        entry: CachedSnapshot,
    ) -> (Option<Arc<MemorySnapshot>>, usize) {
        let prev = self.remove_key(&key);
        let removed_bytes = prev.as_ref().map_or(0, |(_, b)| *b);
        let prev_snap = prev.map(|(s, _)| s);
        let added_bytes = entry.bytes;
        self.keys.push(key.clone());
        self.entries.insert(key, entry);
        self.bytes += added_bytes;
        (prev_snap, removed_bytes)
    }

    fn evict_clock_one(&mut self) -> Option<(Arc<MemorySnapshot>, usize)> {
        if self.keys.is_empty() {
            return None;
        }
        let len = self.keys.len();
        for _ in 0..=len {
            let idx = self.clock_hand % self.keys.len();
            let key = &self.keys[idx];
            if let Some(entry) = self.entries.get(key)
                && entry.referenced.swap(false, Ordering::Relaxed)
            {
                self.clock_hand = (idx + 1) % self.keys.len();
                continue;
            }
            let victim = self.keys.swap_remove(idx);
            if !self.keys.is_empty() {
                self.clock_hand = idx % self.keys.len();
            } else {
                self.clock_hand = 0;
            }
            if let Some(entry) = self.entries.remove(&victim) {
                self.bytes -= entry.bytes;
                return Some((entry.snapshot, entry.bytes));
            }
        }
        None
    }
}

#[derive(Default)]
struct SnapshotShard {
    entries: RwLock<ShardSnapshotEntries>,
    epoch: AlignedAtomicU64,
    loads: Mutex<HashMap<MemorySnapshotKey, Weak<tokio::sync::Mutex<()>>>>,
}

pub(crate) struct SnapshotCache {
    shards: [SnapshotShard; CACHE_SHARDS],
    insert_epoch: AtomicU64,
    total_entries: AtomicUsize,
    total_bytes: AtomicUsize,
    max_entries: AtomicUsize,
    max_bytes: AtomicUsize,
    evict_hand: AtomicUsize,
    evict_lock: Mutex<()>,
    #[cfg(test)]
    before_fill: Mutex<Option<Arc<SnapshotLoadPause>>>,
}

#[cfg(test)]
#[derive(Default)]
struct SnapshotLoadPause {
    loaded: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl Default for SnapshotCache {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| SnapshotShard::default()),
            insert_epoch: AtomicU64::new(0),
            total_entries: AtomicUsize::new(0),
            total_bytes: AtomicUsize::new(0),
            max_entries: AtomicUsize::new(DEFAULT_MEMORY_SNAPSHOT_CACHE_MAX_ENTRIES),
            max_bytes: AtomicUsize::new(DEFAULT_MEMORY_SNAPSHOT_CACHE_MAX_BYTES),
            evict_hand: AtomicUsize::new(0),
            evict_lock: Mutex::new(()),
            #[cfg(test)]
            before_fill: Mutex::new(None),
        }
    }
}

impl SnapshotCache {
    #[inline]
    fn write_shard(&self, idx: usize) -> EpochWriteGuard<'_, ShardSnapshotEntries> {
        EpochWriteGuard::new(
            self.shards[idx]
                .entries
                .write()
                .expect("memory snapshots shard lock poisoned"),
            &self.shards[idx].epoch,
        )
    }

    #[inline]
    pub(crate) fn shard_epoch(&self, shard: usize) -> u64 {
        self.shards[shard].epoch.load(Ordering::Acquire)
    }

    pub(crate) fn set_limits(&self, max_entries: usize, max_bytes: usize) {
        let _guard = self
            .evict_lock
            .lock()
            .expect("snapshot evict lock poisoned");
        let mut dropped = Vec::new();
        for idx in 0..CACHE_SHARDS {
            let mut entries = self.write_shard(idx);
            dropped.extend(entries.entries.drain().map(|(_, cached)| cached.snapshot));
            entries.keys.clear();
            entries.clock_hand = 0;
            entries.bytes = 0;
        }
        self.total_entries.store(0, Ordering::Release);
        self.total_bytes.store(0, Ordering::Release);
        self.max_entries.store(max_entries, Ordering::Release);
        self.max_bytes.store(max_bytes, Ordering::Release);
        self.insert_epoch.fetch_add(1, Ordering::Relaxed);
        drop(dropped);
    }

    pub(crate) fn lookup_with_epoch(
        &self,
        shard: usize,
        namespace: &str,
        memory_key: &str,
    ) -> Option<(Arc<MemorySnapshot>, bool, Option<u64>)> {
        let entries = self.shards[shard]
            .entries
            .read()
            .expect("memory snapshots shard lock poisoned");
        let lookup: &(dyn SnapshotKeyLookup + '_) = &SnapshotKeyRef(namespace, memory_key);
        let cached = entries.entries.get(lookup)?;
        let cur = self.insert_epoch.load(Ordering::Relaxed);
        if cached.last_seen.load(Ordering::Relaxed) != cur {
            cached.last_seen.store(cur, Ordering::Relaxed);
        }
        if !cached.referenced.load(Ordering::Relaxed) {
            cached.referenced.store(true, Ordering::Relaxed);
        }
        let l1_epoch = (self.max_entries.load(Ordering::Relaxed) > 128)
            .then(|| self.shards[shard].epoch.load(Ordering::Acquire));
        Some((Arc::clone(&cached.snapshot), cached.limits_valid, l1_epoch))
    }

    pub(crate) fn lookup(
        &self,
        shard: usize,
        namespace: &str,
        memory_key: &str,
    ) -> Option<(Arc<MemorySnapshot>, bool)> {
        self.lookup_with_epoch(shard, namespace, memory_key)
            .map(|(snapshot, limits_valid, _)| (snapshot, limits_valid))
    }

    pub(crate) fn lookup_key(
        &self,
        namespace: &str,
        memory_key: &str,
    ) -> Option<(Arc<MemorySnapshot>, bool)> {
        self.lookup(cache_shard_2(namespace, memory_key), namespace, memory_key)
    }

    pub(crate) fn load_lock(
        &self,
        cache_shard: usize,
        cache_key: &MemorySnapshotKey,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut loads = self.shards[cache_shard]
            .loads
            .lock()
            .expect("memory snapshot loads lock poisoned");
        if loads.len() >= DEFAULT_MEMORY_SNAPSHOT_CACHE_MAX_ENTRIES / CACHE_SHARDS {
            loads.retain(|_, loading| loading.strong_count() > 0);
        }
        if let Some(loading) = loads.get(cache_key).and_then(Weak::upgrade) {
            loading
        } else {
            let loading = Arc::new(tokio::sync::Mutex::new(()));
            loads.insert(cache_key.clone(), Arc::downgrade(&loading));
            loading
        }
    }

    pub(crate) fn remove(&self, key: &MemorySnapshotKey) -> Option<Arc<MemorySnapshot>> {
        self.remove_in_shard(cache_shard_2(&key.0, &key.1), key)
    }

    pub(crate) fn remove_in_shard(
        &self,
        cache_shard: usize,
        key: &MemorySnapshotKey,
    ) -> Option<Arc<MemorySnapshot>> {
        let mut entries = self.write_shard(cache_shard);
        let (snapshot, bytes) = entries.remove_key(key)?;
        self.total_entries.fetch_sub(1, Ordering::Relaxed);
        self.total_bytes.fetch_sub(bytes, Ordering::Relaxed);
        Some(snapshot)
    }

    fn evict_one_global(&self, max_entries: usize) -> Option<Arc<MemorySnapshot>> {
        if max_entries <= 128 {
            let mut victim: Option<(usize, (u64, bool), MemorySnapshotKey)> = None;
            for (idx, shard) in self.shards.iter().enumerate() {
                let entries = shard
                    .entries
                    .read()
                    .expect("memory snapshots shard lock poisoned");
                for (k, cached) in &entries.entries {
                    let score = (
                        cached.last_seen.load(Ordering::Relaxed),
                        cached.referenced.load(Ordering::Relaxed),
                    );
                    if victim.as_ref().is_none_or(|(_, best, _)| score < *best) {
                        victim = Some((idx, score, k.clone()));
                    }
                }
            }
            if let Some((idx, _, key)) = victim {
                return self.remove_in_shard(idx, &key);
            }
            return None;
        }
        let start = self.evict_hand.fetch_add(1, Ordering::Relaxed) % CACHE_SHARDS;
        for offset in 0..CACHE_SHARDS {
            let idx = (start + offset) % CACHE_SHARDS;
            let mut entries = self.write_shard(idx);
            if let Some((snap, bytes)) = entries.evict_clock_one() {
                self.total_entries.fetch_sub(1, Ordering::Relaxed);
                self.total_bytes.fetch_sub(bytes, Ordering::Relaxed);
                return Some(snap);
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_if_current(
        &self,
        disk_shard: usize,
        cache_shard: usize,
        state: &StateStore,
        expected_epoch: u64,
        cache_key: MemorySnapshotKey,
        snapshot: Arc<MemorySnapshot>,
        limits_valid: bool,
        bytes: usize,
        profile: &MemoryProfile,
    ) {
        let max_entries = self.max_entries.load(Ordering::Acquire);
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        let mut evicted_snapshots = Vec::new();
        if let Some(previous) = self.remove_in_shard(cache_shard, &cache_key) {
            evicted_snapshots.push(previous);
        }
        if state.epoch(disk_shard) == expected_epoch && bytes <= max_bytes && max_entries > 0 {
            if self.total_entries.load(Ordering::Relaxed) >= max_entries
                || self.total_bytes.load(Ordering::Relaxed) + bytes > max_bytes
            {
                let _guard = self
                    .evict_lock
                    .lock()
                    .expect("snapshot evict lock poisoned");
                while self.total_entries.load(Ordering::Relaxed) >= max_entries
                    || self.total_bytes.load(Ordering::Relaxed) + bytes > max_bytes
                {
                    let Some(evicted) = self.evict_one_global(max_entries) else {
                        break;
                    };
                    evicted_snapshots.push(evicted);
                    profile.record(MemoryProfileMetricKind::StoreSnapshotCacheEviction, 0, 1);
                }
            }
            let epoch = self.insert_epoch.fetch_add(1, Ordering::Relaxed) + 1;
            let mut entries = self.write_shard(cache_shard);
            if state.epoch(disk_shard) == expected_epoch {
                let (prev, removed_bytes) = entries.insert_key(
                    cache_key,
                    CachedSnapshot {
                        snapshot,
                        limits_valid,
                        bytes,
                        last_seen: AtomicU64::new(epoch),
                        referenced: AtomicBool::new(false),
                    },
                );
                if let Some(prev) = prev {
                    evicted_snapshots.push(prev);
                } else {
                    self.total_entries.fetch_add(1, Ordering::Relaxed);
                }
                if bytes >= removed_bytes {
                    self.total_bytes
                        .fetch_add(bytes - removed_bytes, Ordering::Relaxed);
                } else {
                    self.total_bytes
                        .fetch_sub(removed_bytes - bytes, Ordering::Relaxed);
                }
            }
        }
        drop(evicted_snapshots);
    }

    pub(crate) fn publish_committed(
        &self,
        changes: &[(&MemorySnapshotKey, Option<&MemorySnapshotChange>)],
    ) {
        if changes.is_empty() {
            return;
        }
        let mut by_shard =
            HashMap::<usize, HashMap<&MemorySnapshotKey, Vec<Option<&MemorySnapshotChange>>>>::new(
            );
        for (key, change) in changes {
            let shard = cache_shard_2(&key.0, &key.1);
            by_shard
                .entry(shard)
                .or_default()
                .entry(*key)
                .or_default()
                .push(*change);
        }
        for (shard, grouped) in by_shard {
            self.publish_committed_in_shard(shard, grouped);
        }
    }

    fn publish_committed_in_shard(
        &self,
        shard: usize,
        grouped: HashMap<&MemorySnapshotKey, Vec<Option<&MemorySnapshotChange>>>,
    ) {
        let pending = {
            let entries = self.shards[shard]
                .entries
                .read()
                .expect("memory snapshots shard lock poisoned");
            grouped
                .into_iter()
                .filter_map(|(key, changes)| {
                    entries
                        .entries
                        .get(key)
                        .map(|cached| (key, Arc::clone(&cached.snapshot), changes))
                })
                .collect::<Vec<_>>()
        };
        if pending.is_empty() {
            return;
        }
        // Copy and merge outside the shard lock. The lease stays with the queued
        // commit until publication and acknowledgement, including caller cancellation.
        let updated = pending
            .into_iter()
            .map(|(key, original, changes)| {
                let next = if changes.iter().any(Option::is_none) {
                    None
                } else {
                    let mut next = (*original).clone();
                    let mut complete = true;
                    for change in changes.into_iter().flatten() {
                        // A concurrent SQL fill can already contain the entire committed group.
                        if next.max_version >= change.version {
                            continue;
                        }
                        if next.max_version != change.previous_version {
                            complete = false;
                            break;
                        }
                        for mutation in &change.commit.mutations {
                            if mutation.deleted {
                                if let Ok(index) = next
                                    .entries
                                    .binary_search_by(|entry| entry.key.cmp(&mutation.key))
                                {
                                    next.entries.remove(index);
                                }
                                continue;
                            }
                            let entry = MemorySnapshotEntry {
                                key: mutation.key.clone(),
                                value: mutation.value.clone(),
                                encoding: mutation.encoding.clone(),
                                deleted: mutation.deleted,
                                version: change.version,
                            };
                            match next
                                .entries
                                .binary_search_by(|entry| entry.key.cmp(&mutation.key))
                            {
                                Ok(index) => next.entries[index] = entry,
                                Err(index) => next.entries.insert(index, entry),
                            }
                        }
                        next.max_version = change.version;
                    }
                    complete.then(|| {
                        let limits_valid = next.validate_limits().is_ok();
                        let bytes = next.cache_bytes(key);
                        (Arc::new(next), limits_valid, bytes)
                    })
                };
                (key, original, next)
            })
            .collect::<Vec<_>>();
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        let mut removed = Vec::new();
        {
            let mut entries = self.write_shard(shard);
            for (key, original, next) in &updated {
                let Some(cached) = entries.entries.get(*key) else {
                    continue;
                };
                // Eviction, resized budgets, or a newer fill win over this derived update.
                if !Arc::ptr_eq(&cached.snapshot, original) {
                    continue;
                }
                let previous_bytes = cached.bytes;
                let total_without_prev = self
                    .total_bytes
                    .load(Ordering::Relaxed)
                    .saturating_sub(previous_bytes);
                if let Some((snapshot, limits_valid, bytes)) = next
                    && *bytes <= max_bytes.saturating_sub(total_without_prev)
                {
                    entries.bytes = entries.bytes - previous_bytes + *bytes;
                    if *bytes >= previous_bytes {
                        self.total_bytes
                            .fetch_add(*bytes - previous_bytes, Ordering::Relaxed);
                    } else {
                        self.total_bytes
                            .fetch_sub(previous_bytes - *bytes, Ordering::Relaxed);
                    }
                    let cached = entries
                        .entries
                        .get_mut(*key)
                        .expect("matched cached snapshot");
                    cached.bytes = *bytes;
                    cached.limits_valid = *limits_valid;
                    removed.push(std::mem::replace(
                        &mut cached.snapshot,
                        Arc::clone(snapshot),
                    ));
                } else if let Some((old, old_bytes)) = entries.remove_key(key) {
                    self.total_entries.fetch_sub(1, Ordering::Relaxed);
                    self.total_bytes.fetch_sub(old_bytes, Ordering::Relaxed);
                    removed.push(old);
                }
            }
        }
        drop(removed);
    }
}
pub(crate) struct MemorySnapshotChange {
    pub previous_version: i64,
    pub version: i64,
    pub commit: Arc<MemoryCommit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryProfileMetricKind {
    JsReadOnlyCommit,
    JsTxnBegin,
    JsTxnCommit,
    OpSnapshot,
    OpApplyBatch,
    StoreLease,
    StoreSnapshotCacheHit,
    StoreSnapshotCacheMiss,
    StoreSnapshotCacheEviction,
    RuntimeSocketQueueWait,
    RuntimeSocketDispatchWait,
    RuntimeSocketExecution,
    RuntimeSocketCompletionWait,
    RuntimeOutboxDrain,
}

#[derive(Default)]
struct MemoryProfileMetric {
    calls: AtomicU64,
    total_us: AtomicU64,
    total_items: AtomicU64,
    max_us: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryProfileMetricSnapshot {
    pub calls: u64,
    pub total_us: u64,
    pub total_items: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryProfileSnapshot {
    pub enabled: bool,
    pub js_read_only_commit: MemoryProfileMetricSnapshot,
    pub js_txn_begin: MemoryProfileMetricSnapshot,
    pub js_txn_commit: MemoryProfileMetricSnapshot,
    pub op_snapshot: MemoryProfileMetricSnapshot,
    pub op_apply_batch: MemoryProfileMetricSnapshot,
    pub store_lease: MemoryProfileMetricSnapshot,
    pub store_snapshot_cache_hit: MemoryProfileMetricSnapshot,
    pub store_snapshot_cache_miss: MemoryProfileMetricSnapshot,
    pub store_snapshot_cache_eviction: MemoryProfileMetricSnapshot,
    pub runtime_socket_queue_wait: MemoryProfileMetricSnapshot,
    pub runtime_socket_dispatch_wait: MemoryProfileMetricSnapshot,
    pub runtime_socket_execution: MemoryProfileMetricSnapshot,
    pub runtime_socket_completion_wait: MemoryProfileMetricSnapshot,
    pub runtime_outbox_drain: MemoryProfileMetricSnapshot,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MemoryCachePerformanceSnapshot {
    pub snapshot_hits: u64,
    pub snapshot_misses: u64,
    pub snapshot_evictions: u64,
}

#[repr(align(64))]
#[derive(Default)]
struct PaddedAtomicU64(AtomicU64);

pub struct MemoryProfile {
    enabled: AtomicBool,
    snapshot_cache_hits_shards: [PaddedAtomicU64; CACHE_SHARDS],
    snapshot_cache_misses_total: AtomicU64,
    snapshot_cache_evictions_total: AtomicU64,
    js_read_only_commit: MemoryProfileMetric,
    js_txn_begin: MemoryProfileMetric,
    js_txn_commit: MemoryProfileMetric,
    op_snapshot: MemoryProfileMetric,
    op_apply_batch: MemoryProfileMetric,
    store_lease: MemoryProfileMetric,
    store_snapshot_cache_hit: MemoryProfileMetric,
    store_snapshot_cache_miss: MemoryProfileMetric,
    store_snapshot_cache_eviction: MemoryProfileMetric,
    runtime_socket_queue_wait: MemoryProfileMetric,
    runtime_socket_dispatch_wait: MemoryProfileMetric,
    runtime_socket_execution: MemoryProfileMetric,
    runtime_socket_completion_wait: MemoryProfileMetric,
    runtime_outbox_drain: MemoryProfileMetric,
}

impl Default for MemoryProfile {
    fn default() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            snapshot_cache_hits_shards: std::array::from_fn(|_| PaddedAtomicU64::default()),
            snapshot_cache_misses_total: AtomicU64::new(0),
            snapshot_cache_evictions_total: AtomicU64::new(0),
            js_read_only_commit: MemoryProfileMetric::default(),
            js_txn_begin: MemoryProfileMetric::default(),
            js_txn_commit: MemoryProfileMetric::default(),
            op_snapshot: MemoryProfileMetric::default(),
            op_apply_batch: MemoryProfileMetric::default(),
            store_lease: MemoryProfileMetric::default(),
            store_snapshot_cache_hit: MemoryProfileMetric::default(),
            store_snapshot_cache_miss: MemoryProfileMetric::default(),
            store_snapshot_cache_eviction: MemoryProfileMetric::default(),
            runtime_socket_queue_wait: MemoryProfileMetric::default(),
            runtime_socket_dispatch_wait: MemoryProfileMetric::default(),
            runtime_socket_execution: MemoryProfileMetric::default(),
            runtime_socket_completion_wait: MemoryProfileMetric::default(),
            runtime_outbox_drain: MemoryProfileMetric::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MemorySnapshotEntry {
    pub key: String,
    pub value: Bytes,
    pub encoding: String,
    pub version: i64,
    pub deleted: bool,
}

#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    pub entries: Vec<MemorySnapshotEntry>,
    pub max_version: i64,
}

impl MemorySnapshot {
    pub fn value_bytes(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| !entry.deleted)
            .map(|entry| entry.value.len())
            .sum()
    }

    pub fn metadata_bytes(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| !entry.deleted)
            .map(|entry| entry.key.len() + entry.encoding.len() + 96)
            .sum()
    }

    pub fn validate_limits(&self) -> Result<()> {
        self.entity_size().validate(None)
    }

    pub(crate) fn entity_size(&self) -> EntitySize {
        let mut values = 0i64;
        let mut metadata = 0i64;
        let mut entries = 0i64;
        for entry in &self.entries {
            if !entry.deleted {
                values += entry.value.len() as i64;
                metadata += (entry.key.len() + entry.encoding.len() + 96) as i64;
                entries += 1;
            }
        }
        EntitySize {
            values,
            metadata,
            entries,
        }
    }

    /// Validates `mutations` against this snapshot's `EntitySize` in O(mutations)
    /// and returns the resulting post-mutation snapshot without any SQL scans.
    pub(crate) fn apply_mutations_checked(
        &self,
        mutations: &[MemoryBatchMutation],
        next_version: i64,
    ) -> Result<Self> {
        let before = self.entity_size();
        let mut after = before;
        let mut next = self.clone();
        for mutation in mutations {
            if mutation.deleted {
                if let Ok(index) = next
                    .entries
                    .binary_search_by(|entry| entry.key.cmp(&mutation.key))
                {
                    let old = next.entries.remove(index);
                    if !old.deleted {
                        after.values -= old.value.len() as i64;
                        after.metadata -= (old.key.len() + old.encoding.len() + 96) as i64;
                        after.entries -= 1;
                    }
                }
                continue;
            }
            let entry = MemorySnapshotEntry {
                key: mutation.key.clone(),
                value: mutation.value.clone(),
                encoding: mutation.encoding.clone(),
                deleted: false,
                version: next_version,
            };
            let new_val = entry.value.len() as i64;
            let new_meta = (entry.key.len() + entry.encoding.len() + 96) as i64;
            match next
                .entries
                .binary_search_by(|existing| existing.key.cmp(&mutation.key))
            {
                Ok(index) => {
                    let old = &next.entries[index];
                    if !old.deleted {
                        after.values -= old.value.len() as i64;
                        after.metadata -= (old.key.len() + old.encoding.len() + 96) as i64;
                        after.entries -= 1;
                    }
                    next.entries[index] = entry;
                }
                Err(index) => {
                    next.entries.insert(index, entry);
                }
            }
            after.values += new_val;
            after.metadata += new_meta;
            after.entries += 1;
        }
        after.validate(Some(before))?;
        next.max_version = next_version;
        Ok(next)
    }

    /// Validates `mutations` against this snapshot's `EntitySize` in O(mutations)
    /// without cloning the full entry vector (used inside the SQLite writer loop).
    pub(crate) fn validate_mutations_size(&self, mutations: &[MemoryBatchMutation]) -> Result<()> {
        let before = self.entity_size();
        let mut after = before;
        // Deduplicate mutations on the same key (last write wins, matching SQL).
        let mut staged = HashMap::<&str, &MemoryBatchMutation>::with_capacity(mutations.len());
        for mutation in mutations {
            staged.insert(mutation.key.as_str(), mutation);
        }
        for (key, mutation) in staged {
            let existing = self
                .entries
                .binary_search_by(|entry| entry.key.as_str().cmp(key))
                .ok()
                .map(|index| &self.entries[index])
                .filter(|entry| !entry.deleted);
            if let Some(old) = existing {
                after.values -= old.value.len() as i64;
                after.metadata -= (old.key.len() + old.encoding.len() + 96) as i64;
                after.entries -= 1;
            }
            if !mutation.deleted {
                after.values += mutation.value.len() as i64;
                after.metadata += (mutation.key.len() + mutation.encoding.len() + 96) as i64;
                after.entries += 1;
            }
        }
        after.validate(Some(before))
    }

    fn cache_bytes(&self, key: &MemorySnapshotKey) -> usize {
        key.0.len()
            + key.1.len()
            + 128
            + self
                .entries
                .iter()
                .map(|entry| entry.key.len() + entry.value.len() + entry.encoding.len() + 96)
                .sum::<usize>()
    }
}

#[derive(Debug, Clone)]
pub struct MemoryPointRead {
    pub record: Option<MemorySnapshotEntry>,
    pub max_version: i64,
}

#[derive(Debug, Clone)]
pub struct MemoryBatchMutation {
    pub key: String,
    pub value: Bytes,
    pub encoding: String,
    pub deleted: bool,
}

#[derive(Default)]
pub struct MemoryCommit {
    pub mutations: Vec<MemoryBatchMutation>,
    pub command_result: Option<MemoryCommandResultWrite>,
    pub outbox_effects: Vec<MemoryOutboxEffectWrite>,
    pub owner_epoch: Option<i64>,
    pub lease: Option<Arc<MemoryLease>>,
}

#[derive(Debug, Clone)]
pub struct MemoryCommandResultWrite {
    pub idempotency_key: String,
    pub result: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct MemoryOutboxEffectWrite {
    pub kind: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct MemoryBatchApplyResult {
    pub max_version: i64,
}

pub struct MemoryCommandResult {
    pub result: Vec<u8>,
    pub revision: i64,
}

pub struct MemoryOutboxRecord {
    pub effect_id: String,
    pub kind: String,
    pub payload: Vec<u8>,
    pub revision: i64,
    pub ordinal: i64,
    pub status: String,
    pub attempt_count: i64,
    pub next_attempt_at_ms: i64,
    payload_lease: Option<Arc<MemoryOutboxPayloadLease>>,
}

#[derive(Debug)]
pub(crate) struct OutboxClaimBudget {
    max_bytes: usize,
    permits: Arc<tokio::sync::Semaphore>,
}

impl OutboxClaimBudget {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            permits: Arc::new(tokio::sync::Semaphore::new(max_bytes)),
        }
    }
}

#[derive(Debug)]
pub struct MemoryOutboxPayloadLease {
    _permit: tokio::sync::OwnedSemaphorePermit,
    _budget: Arc<OutboxClaimBudget>,
}

pub struct MemoryOutboxClaim {
    pub namespace: String,
    pub memory_key: String,
    pub record: MemoryOutboxRecord,
}

impl MemoryOutboxClaim {
    pub fn payload_lease(&self) -> Option<Arc<MemoryOutboxPayloadLease>> {
        self.record.payload_lease.clone()
    }
}

#[derive(Debug, Clone)]
pub enum MemoryOutboxDeliveryAction {
    Delivered,
    DroppedTerminal,
    Retry { retry_after: Duration },
}

#[derive(Debug, Clone)]
pub struct MemoryOutboxDeliveryOutcome {
    pub namespace: String,
    pub memory_key: String,
    pub effect_id: String,
    pub action: MemoryOutboxDeliveryAction,
}

pub use crate::state::{EntityCallbackGuard, MemoryLease, PendingPipelinedCommit};

include!("memory/profiling.rs");
include!("memory/store.rs");
