use crate::state::{KvWritePayload, STATE_SHARDS, StateStore, storage_error};
use crate::turso_util::{
    AlignedAtomicU64, CACHE_SHARDS, EpochWriteGuard, cache_shard_3, query_cached,
};
use bytes::Bytes;
use common::Result;
use serde::Serialize;
use std::borrow::Borrow;
use std::collections::{BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

#[derive(Clone)]
pub struct KvStore {
    state: Arc<StateStore>,
    profile: Arc<KvProfile>,
    read_cache: Arc<ShardedKvCache>,
}
#[derive(Debug, Clone)]
pub struct KvValue {
    pub value: Bytes,
    pub encoding: String,
}

#[derive(Debug, Clone)]
pub struct KvEntry {
    pub key: String,
    pub value: Bytes,
    pub encoding: String,
}

#[derive(Debug, Clone)]
pub struct KvBatchMutation {
    pub key: String,
    pub value: Vec<u8>,
    pub encoding: String,
    pub deleted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvProfileMetricKind {
    JsRequestTotal,
    OpGetValue,
}

#[derive(Default)]
struct KvProfileMetric {
    calls: AtomicU64,
    total_us: AtomicU64,
    total_items: AtomicU64,
    max_us: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct KvProfileMetricSnapshot {
    pub calls: u64,
    pub total_us: u64,
    pub total_items: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct KvProfileSnapshot {
    pub enabled: bool,
    pub js_request_total: KvProfileMetricSnapshot,
    pub op_get_value: KvProfileMetricSnapshot,
}

#[derive(Default)]
pub struct KvProfile {
    enabled: AtomicBool,
    js_request_total: KvProfileMetric,
    op_get_value: KvProfileMetric,
}

trait KvKeyLookup {
    fn parts(&self) -> (&str, &str, &str);
}

impl PartialEq for dyn KvKeyLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn KvKeyLookup + '_ {}

impl Hash for dyn KvKeyLookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KvWriteKey {
    worker_name: String,
    binding: String,
    key: String,
}

impl Hash for KvWriteKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl KvKeyLookup for KvWriteKey {
    fn parts(&self) -> (&str, &str, &str) {
        (&self.worker_name, &self.binding, &self.key)
    }
}

impl<'a> Borrow<dyn KvKeyLookup + 'a> for KvWriteKey {
    fn borrow(&self) -> &(dyn KvKeyLookup + 'a) {
        self
    }
}

struct KvKeyRef<'a>(&'a str, &'a str, &'a str);

impl KvKeyLookup for KvKeyRef<'_> {
    fn parts(&self) -> (&str, &str, &str) {
        (self.0, self.1, self.2)
    }
}

struct CachedKvValue {
    value: Option<KvValue>,
    bytes: usize,
    last_seen: AtomicU64,
    referenced: AtomicBool,
}

pub(crate) struct KvWriteCommit {
    pub worker_name: String,
    pub binding: String,
    pub key: String,
    pub value: Option<KvValue>,
}

#[derive(Default)]
struct ShardKvCache {
    entries: HashMap<KvWriteKey, CachedKvValue>,
    keys: Vec<KvWriteKey>,
    clock_hand: usize,
    bytes: usize,
}

impl ShardKvCache {
    fn remove_key(&mut self, key: &KvWriteKey) -> usize {
        let Some(entry) = self.entries.remove(key) else {
            return 0;
        };
        self.bytes -= entry.bytes;
        if let Some(pos) = self.keys.iter().position(|k| k == key) {
            self.keys.swap_remove(pos);
            if self.clock_hand >= self.keys.len() {
                self.clock_hand = 0;
            }
        }
        entry.bytes
    }

    fn insert_key(&mut self, key: KvWriteKey, entry: CachedKvValue) -> (usize, usize) {
        let removed_bytes = self.remove_key(&key);
        let removed_count = usize::from(removed_bytes > 0);
        let added_bytes = entry.bytes;
        self.keys.push(key.clone());
        self.entries.insert(key, entry);
        self.bytes += added_bytes;
        (removed_count, removed_bytes)
    }

    fn evict_clock_one(&mut self) -> Option<usize> {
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
                return Some(entry.bytes);
            }
        }
        None
    }
}

pub(crate) struct ShardedKvCache {
    shards: [RwLock<ShardKvCache>; CACHE_SHARDS],
    shard_epochs: [AlignedAtomicU64; CACHE_SHARDS],
    insert_epoch: AtomicU64,
    total_entries: AtomicUsize,
    total_bytes: AtomicUsize,
    max_entries: AtomicUsize,
    max_bytes: AtomicUsize,
    evict_hand: AtomicUsize,
    evict_lock: Mutex<()>,
}

impl Default for ShardedKvCache {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(ShardKvCache::default())),
            shard_epochs: std::array::from_fn(|_| AlignedAtomicU64::default()),
            insert_epoch: AtomicU64::new(0),
            total_entries: AtomicUsize::new(0),
            total_bytes: AtomicUsize::new(0),
            max_entries: AtomicUsize::new(16_384),
            max_bytes: AtomicUsize::new(16 * 1024 * 1024),
            evict_hand: AtomicUsize::new(0),
            evict_lock: Mutex::new(()),
        }
    }
}

impl ShardedKvCache {
    #[inline]
    fn write_shard(&self, idx: usize) -> EpochWriteGuard<'_, ShardKvCache> {
        EpochWriteGuard::new(
            self.shards[idx]
                .write()
                .expect("kv shard cache lock poisoned"),
            &self.shard_epochs[idx],
        )
    }

    #[inline]
    pub(crate) fn shard_epoch(&self, shard: usize) -> u64 {
        self.shard_epochs[shard].load(Ordering::Acquire)
    }

    fn set_limits(&self, max_entries: usize, max_bytes: usize) {
        let _guard = self.evict_lock.lock().expect("kv evict lock poisoned");
        for idx in 0..CACHE_SHARDS {
            let mut cache = self.write_shard(idx);
            cache.entries.clear();
            cache.keys.clear();
            cache.clock_hand = 0;
            cache.bytes = 0;
        }
        self.total_entries.store(0, Ordering::Release);
        self.total_bytes.store(0, Ordering::Release);
        self.max_entries.store(max_entries, Ordering::Release);
        self.max_bytes.store(max_bytes, Ordering::Release);
        self.insert_epoch.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn lookup_with_epoch(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
    ) -> Option<(Option<KvValue>, usize, Option<u64>)> {
        let shard = cache_shard_3(worker_name, binding, key);
        let cache = self.shards[shard]
            .read()
            .expect("kv shard cache lock poisoned");
        let lookup: &(dyn KvKeyLookup + '_) = &KvKeyRef(worker_name, binding, key);
        let entry = cache.entries.get(lookup)?;
        let cur = self.insert_epoch.load(Ordering::Relaxed);
        if entry.last_seen.load(Ordering::Relaxed) != cur {
            entry.last_seen.store(cur, Ordering::Relaxed);
        }
        if !entry.referenced.load(Ordering::Relaxed) {
            entry.referenced.store(true, Ordering::Relaxed);
        }
        let l1_epoch = (self.max_entries.load(Ordering::Relaxed) > 128)
            .then(|| self.shard_epochs[shard].load(Ordering::Acquire));
        Some((entry.value.clone(), shard, l1_epoch))
    }

    pub(crate) fn lookup(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
    ) -> Option<Option<KvValue>> {
        self.lookup_with_epoch(worker_name, binding, key)
            .map(|(value, _, _)| value)
    }

    pub(crate) fn remove_key(&self, worker_name: &str, binding: &str, key: &str) {
        let shard = cache_shard_3(worker_name, binding, key);
        let lookup = KvWriteKey {
            worker_name: worker_name.to_owned(),
            binding: binding.to_owned(),
            key: key.to_owned(),
        };
        let mut cache = self.write_shard(shard);
        let removed = cache.remove_key(&lookup);
        if removed > 0 {
            self.total_entries.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    fn evict_one_global(&self, max_entries: usize) -> bool {
        if max_entries <= 128 {
            // Exact global (last_seen, referenced) victim selection for small budgets.
            let mut victim: Option<(usize, (u64, bool), KvWriteKey)> = None;
            for (idx, shard) in self.shards.iter().enumerate() {
                let cache = shard.read().expect("kv shard cache lock poisoned");
                for (k, entry) in &cache.entries {
                    let score = (
                        entry.last_seen.load(Ordering::Relaxed),
                        entry.referenced.load(Ordering::Relaxed),
                    );
                    if victim.as_ref().is_none_or(|(_, best, _)| score < *best) {
                        victim = Some((idx, score, k.clone()));
                    }
                }
            }
            if let Some((idx, _, key)) = victim {
                let mut cache = self.write_shard(idx);
                let removed_bytes = cache.remove_key(&key);
                if removed_bytes > 0 {
                    self.total_entries.fetch_sub(1, Ordering::Relaxed);
                    self.total_bytes.fetch_sub(removed_bytes, Ordering::Relaxed);
                    return true;
                }
            }
            return false;
        }

        // O(1) amortized CLOCK eviction across shards for production budgets.
        let start = self.evict_hand.fetch_add(1, Ordering::Relaxed) % CACHE_SHARDS;
        for offset in 0..CACHE_SHARDS {
            let idx = (start + offset) % CACHE_SHARDS;
            let mut cache = self.write_shard(idx);
            if let Some(removed_bytes) = cache.evict_clock_one() {
                self.total_entries.fetch_sub(1, Ordering::Relaxed);
                self.total_bytes.fetch_sub(removed_bytes, Ordering::Relaxed);
                return true;
            }
        }
        false
    }

    fn insert_inner(
        &self,
        key: KvWriteKey,
        value: Option<KvValue>,
        guard_epoch: Option<(&StateStore, usize, u64)>,
    ) {
        let shard = cache_shard_3(&key.worker_name, &key.binding, &key.key);
        let max_entries = self.max_entries.load(Ordering::Acquire);
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        let bytes = key.worker_name.len()
            + key.binding.len()
            + key.key.len()
            + 128
            + value
                .as_ref()
                .map_or(0, |value| value.value.len() + value.encoding.len());
        {
            let mut cache = self.write_shard(shard);
            let removed = cache.remove_key(&key);
            if removed > 0 {
                self.total_entries.fetch_sub(1, Ordering::Relaxed);
                self.total_bytes.fetch_sub(removed, Ordering::Relaxed);
            }
        }
        if bytes > max_bytes || max_entries == 0 {
            return;
        }
        if let Some((state, disk_shard, expected_epoch)) = guard_epoch
            && state.kv_epoch(disk_shard) != expected_epoch
        {
            return;
        }
        if self.total_entries.load(Ordering::Relaxed) >= max_entries
            || self.total_bytes.load(Ordering::Relaxed) + bytes > max_bytes
        {
            let _guard = self.evict_lock.lock().expect("kv evict lock poisoned");
            while self.total_entries.load(Ordering::Relaxed) >= max_entries
                || self.total_bytes.load(Ordering::Relaxed) + bytes > max_bytes
            {
                if !self.evict_one_global(max_entries) {
                    break;
                }
            }
        }
        let epoch = self.insert_epoch.fetch_add(1, Ordering::Relaxed) + 1;
        let entry = CachedKvValue {
            value,
            bytes,
            last_seen: AtomicU64::new(epoch),
            referenced: AtomicBool::new(false),
        };
        let mut cache = self.write_shard(shard);
        if let Some((state, disk_shard, expected_epoch)) = guard_epoch
            && state.kv_epoch(disk_shard) != expected_epoch
        {
            return;
        }
        let (removed_count, removed_bytes) = cache.insert_key(key, entry);
        if removed_count == 0 {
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

    pub(crate) fn insert_if_current(
        &self,
        disk_shard: usize,
        state: &StateStore,
        expected_kv_epoch: u64,
        key: KvWriteKey,
        value: Option<KvValue>,
    ) {
        self.insert_inner(key, value, Some((state, disk_shard, expected_kv_epoch)));
    }

    pub(crate) fn publish_committed(&self, commits: Vec<KvWriteCommit>) {
        for commit in commits {
            let key = KvWriteKey {
                worker_name: commit.worker_name,
                binding: commit.binding,
                key: commit.key,
            };
            self.insert_inner(key, commit.value, None);
        }
    }
}

impl KvProfileMetric {
    fn record(&self, duration_us: u64, items: u64) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(duration_us, Ordering::Relaxed);
        self.total_items.fetch_add(items, Ordering::Relaxed);
        let mut current = self.max_us.load(Ordering::Relaxed);
        while duration_us > current {
            match self.max_us.compare_exchange(
                current,
                duration_us,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    fn snapshot(&self) -> KvProfileMetricSnapshot {
        KvProfileMetricSnapshot {
            calls: self.calls.load(Ordering::Relaxed),
            total_us: self.total_us.load(Ordering::Relaxed),
            total_items: self.total_items.load(Ordering::Relaxed),
            max_us: self.max_us.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        self.calls.store(0, Ordering::Relaxed);
        self.total_us.store(0, Ordering::Relaxed);
        self.total_items.store(0, Ordering::Relaxed);
        self.max_us.store(0, Ordering::Relaxed);
    }
}

impl KvProfile {
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
        if !enabled {
            self.reset();
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn record(&self, metric: KvProfileMetricKind, duration_us: u64, items: u64) {
        if !self.enabled() {
            return;
        }
        self.metric(metric).record(duration_us, items.max(1));
    }

    pub fn snapshot(&self) -> KvProfileSnapshot {
        KvProfileSnapshot {
            enabled: self.enabled(),
            js_request_total: self.js_request_total.snapshot(),
            op_get_value: self.op_get_value.snapshot(),
        }
    }

    pub fn take_snapshot_and_reset(&self) -> KvProfileSnapshot {
        let snapshot = self.snapshot();
        self.reset();
        snapshot
    }

    pub fn reset(&self) {
        self.js_request_total.reset();
        self.op_get_value.reset();
    }

    fn metric(&self, metric: KvProfileMetricKind) -> &KvProfileMetric {
        match metric {
            KvProfileMetricKind::JsRequestTotal => &self.js_request_total,
            KvProfileMetricKind::OpGetValue => &self.op_get_value,
        }
    }
}

impl KvStore {
    pub fn from_state(state: Arc<StateStore>) -> Self {
        Self {
            read_cache: Arc::clone(&state.kv_cache),
            state,
            profile: Arc::new(KvProfile::default()),
        }
    }

    pub fn set_read_cache_limits(&self, max_entries: usize, max_bytes: usize) {
        self.read_cache.set_limits(max_entries, max_bytes);
    }
    pub fn set_profile_enabled(&self, enabled: bool) {
        self.profile.set_enabled(enabled);
    }
    pub fn profile_enabled(&self) -> bool {
        self.profile.enabled()
    }
    pub fn record_profile(&self, metric: KvProfileMetricKind, duration_us: u64, items: u64) {
        self.profile.record(metric, duration_us, items);
    }
    pub fn take_profile_snapshot_and_reset(&self) -> KvProfileSnapshot {
        self.profile.take_snapshot_and_reset()
    }
    pub fn reset_profile(&self) {
        self.profile.reset();
    }

    /// Synchronous read-cache probe (zero allocations, zero SHA-256 on hit).
    pub fn try_get_cached(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
    ) -> Option<Option<KvValue>> {
        self.read_cache.lookup(worker_name, binding, key)
    }

    /// Synchronous read-cache probe returning `(value, shard, l1_epoch)` so
    /// isolates can maintain an epoch-validated L1 read cache without shared
    /// `RwLock` or `Bytes` refcount contention.
    pub fn try_get_cached_with_epoch(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
    ) -> Option<(Option<KvValue>, usize, Option<u64>)> {
        self.read_cache.lookup_with_epoch(worker_name, binding, key)
    }

    #[inline]
    pub fn cache_shard_epoch(&self, shard: usize) -> u64 {
        self.read_cache.shard_epoch(shard)
    }

    pub async fn get(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
    ) -> Result<Option<KvValue>> {
        if let Some(value) = self.read_cache.lookup(worker_name, binding, key) {
            return Ok(value);
        }
        let disk_shard = StateStore::shard_index(worker_name, binding, key);
        let epoch = self.state.kv_epoch(disk_shard);
        let value = if let Some(conn) = self.state.read_if_present(disk_shard).await? {
            let mut rows = query_cached(
                &conn,
                "SELECT value, encoding FROM worker_kv WHERE worker = ?1 AND binding = ?2 AND key = ?3 AND deleted = 0",
                (worker_name, binding, key),
            )
            .await
            .map_err(storage_error)?;
            rows.next()
                .await
                .map_err(storage_error)?
                .map(|row| {
                    Ok::<_, turso::Error>(KvValue {
                        value: row.get::<Vec<u8>>(0)?.into(),
                        encoding: row.get(1)?,
                    })
                })
                .transpose()
                .map_err(storage_error)?
        } else {
            None
        };
        let cache_key = KvWriteKey {
            worker_name: worker_name.into(),
            binding: binding.into(),
            key: key.into(),
        };
        self.read_cache
            .insert_if_current(disk_shard, &self.state, epoch, cache_key, value.clone());
        Ok(value)
    }
    pub async fn put(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
        value: &str,
    ) -> Result<i64> {
        self.put_value(worker_name, binding, key, value.as_bytes(), "utf8")
            .await
    }
    pub async fn put_value(
        &self,
        worker_name: &str,
        binding: &str,
        key: &str,
        value: &[u8],
        encoding: &str,
    ) -> Result<i64> {
        crate::memory::validate_value(value, encoding)?;
        self.commit(
            worker_name,
            binding,
            KvBatchMutation {
                key: key.into(),
                value: value.into(),
                encoding: encoding.into(),
                deleted: false,
            },
        )
        .await
    }
    pub async fn delete(&self, worker_name: &str, binding: &str, key: &str) -> Result<i64> {
        self.commit(
            worker_name,
            binding,
            KvBatchMutation {
                key: key.into(),
                value: Vec::new(),
                encoding: "utf8".into(),
                deleted: true,
            },
        )
        .await
    }
    async fn commit(
        &self,
        worker_name: &str,
        binding: &str,
        mutation: KvBatchMutation,
    ) -> Result<i64> {
        let shard = StateStore::shard_index(worker_name, binding, &mutation.key);
        let bytes = worker_name.len()
            + binding.len()
            + mutation.key.len()
            + mutation.value.len()
            + mutation.encoding.len()
            + 128;
        self.state
            .write_kv(
                shard,
                bytes,
                KvWritePayload {
                    worker: worker_name.to_owned(),
                    binding: binding.to_owned(),
                    key: mutation.key,
                    value: Bytes::from(mutation.value),
                    encoding: mutation.encoding,
                    deleted: mutation.deleted,
                },
            )
            .await
    }
    pub async fn list(
        &self,
        worker_name: &str,
        binding: &str,
        prefix: &str,
        limit: usize,
    ) -> Result<Vec<KvEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let upper = prefix_upper_bound(prefix);
        let sql_limit = i64::try_from(limit).unwrap_or(i64::MAX);
        // Scan all on-disk shards concurrently.
        let mut shard_futures = Vec::with_capacity(STATE_SHARDS);
        for shard in 0..STATE_SHARDS {
            let state = Arc::clone(&self.state);
            let upper = upper.as_deref();
            shard_futures.push(async move {
                let mut shard_keys = Vec::new();
                let Some(conn) = state.read_if_present(shard).await? else {
                    return Ok::<_, common::PlatformError>(shard_keys);
                };
                let mut rows = if let Some(upper) = upper {
                    query_cached(
                        &conn,
                        "SELECT key FROM worker_kv WHERE worker = ?1 AND binding = ?2 AND deleted = 0 AND key >= ?3 AND key < ?4 ORDER BY key LIMIT ?5",
                        (worker_name, binding, prefix, upper, sql_limit),
                    )
                    .await
                } else {
                    query_cached(
                        &conn,
                        "SELECT key FROM worker_kv WHERE worker = ?1 AND binding = ?2 AND deleted = 0 AND key >= ?3 ORDER BY key LIMIT ?4",
                        (worker_name, binding, prefix, sql_limit),
                    )
                    .await
                }
                .map_err(storage_error)?;
                while let Some(row) = rows.next().await.map_err(storage_error)? {
                    shard_keys.push(row.get::<String>(0).map_err(storage_error)?);
                }
                Ok(shard_keys)
            });
        }
        let per_shard = join_all_results(shard_futures).await?;
        let mut keys = BTreeSet::new();
        for shard_keys in per_shard {
            for key in shard_keys {
                keys.insert(key);
                if keys.len() > limit {
                    keys.pop_last();
                }
            }
        }
        let ordered_keys: Vec<String> = keys.into_iter().collect();
        let value_futures = ordered_keys.iter().map(|key| async move {
            let value = self.get(worker_name, binding, key).await?;
            Ok::<_, common::PlatformError>(value)
        });
        let values = join_all_results(value_futures.collect()).await?;
        let mut entries = Vec::with_capacity(ordered_keys.len());
        for (key, value) in ordered_keys.into_iter().zip(values) {
            if let Some(value) = value {
                entries.push(KvEntry {
                    key,
                    value: value.value,
                    encoding: value.encoding,
                });
            }
        }
        Ok(entries)
    }
}

async fn join_all_results<F, T, E>(mut futures: Vec<F>) -> std::result::Result<Vec<T>, E>
where
    F: std::future::Future<Output = std::result::Result<T, E>>,
{
    use std::pin::Pin;
    use std::task::Poll;
    let mut pinned: Vec<Pin<Box<F>>> = futures.drain(..).map(Box::pin).collect();
    let mut results: Vec<Option<T>> = (0..pinned.len()).map(|_| None).collect();
    let mut remaining = pinned.len();
    std::future::poll_fn(|cx| {
        for (idx, fut) in pinned.iter_mut().enumerate() {
            if results[idx].is_some() {
                continue;
            }
            match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(val)) => {
                    results[idx] = Some(val);
                    remaining -= 1;
                }
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => {}
            }
        }
        if remaining == 0 {
            let out = std::mem::take(&mut results)
                .into_iter()
                .map(|slot| slot.expect("completed future result"))
                .collect();
            Poll::Ready(Ok(out))
        } else {
            Poll::Pending
        }
    })
    .await
}

fn prefix_upper_bound(prefix: &str) -> Option<String> {
    for (index, character) in prefix.char_indices().rev() {
        let next = match character {
            '\u{10ffff}' => continue,
            '\u{d7ff}' => '\u{e000}',
            _ => char::from_u32(character as u32 + 1).expect("next Unicode scalar"),
        };
        let mut upper = prefix[..index].to_owned();
        upper.push(next);
        return Some(upper);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cache_hits_share_bytes_refresh_recency_and_observe_writes() {
        let root = std::env::temp_dir().join(format!("dd-kv-cache-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let store = KvStore::from_state(Arc::clone(&state));
        store.set_read_cache_limits(2, 1024 * 1024);
        for key in ["a", "b", "c"] {
            store
                .put_value("worker", "KV", key, &vec![b'x'; 128 * 1024], "utf8")
                .await
                .unwrap();
        }
        let first = store.get("worker", "KV", "a").await.unwrap().unwrap();
        let second = store.get("worker", "KV", "b").await.unwrap().unwrap();
        let hit = store.get("worker", "KV", "a").await.unwrap().unwrap();
        assert_eq!(
            first.value.as_ptr(),
            hit.value.as_ptr(),
            "a hit must share the cached payload"
        );
        store.get("worker", "KV", "c").await.unwrap();
        let retained = store.get("worker", "KV", "a").await.unwrap().unwrap();
        assert_eq!(
            first.value.as_ptr(),
            retained.value.as_ptr(),
            "recently accessed values must survive eviction"
        );
        let reloaded = store.get("worker", "KV", "b").await.unwrap().unwrap();
        assert_ne!(
            second.value.as_ptr(),
            reloaded.value.as_ptr(),
            "the least recently used entry must be reloaded"
        );
        store.put("worker", "KV", "a", "updated").await.unwrap();
        assert_eq!(
            store.get("worker", "KV", "a").await.unwrap().unwrap().value,
            b"updated".as_slice()
        );
        assert_eq!(first.value.len(), 128 * 1024);
        assert!(first.value.iter().all(|byte| *byte == b'x'));
        store.delete("worker", "KV", "a").await.unwrap();
        assert!(store.get("worker", "KV", "a").await.unwrap().is_none());
        assert!(store.get("worker", "KV", "a").await.unwrap().is_none());
        drop(store);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn listing_projects_values_only_after_the_global_key_limit() {
        let root = std::env::temp_dir().join(format!("dd-kv-projection-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let store = KvStore::from_state(Arc::clone(&state));
        store
            .put("worker", "KV", "a-winner", "selected value")
            .await
            .unwrap();
        let winner_shard = StateStore::shard_index("worker", "KV", "a-winner");
        let mut seeded = std::collections::HashSet::new();
        for index in 0..10_000 {
            let key = format!("z-discard-{index:05}");
            let shard = StateStore::shard_index("worker", "KV", &key);
            if shard == winner_shard || !seeded.insert(shard) {
                continue;
            }
            let conn = state.read(shard).await.unwrap();
            // A discarded row deliberately has a value that cannot be decoded
            // as BLOB, proving key selection never projects that value.
            conn.execute("INSERT INTO worker_kv(worker,binding,key,value,encoding,deleted,version) VALUES ('worker','KV',?1,123,'utf8',0,0)",(key,)).await.unwrap();
            if seeded.len() == STATE_SHARDS - 1 {
                break;
            }
        }
        assert_eq!(seeded.len(), STATE_SHARDS - 1);
        let entries = store.list("worker", "KV", "", 1).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, "a-winner");
        assert_eq!(entries[0].value, b"selected value".as_slice());
        assert!(
            store.list("worker", "KV", "z-discard", 1).await.is_err(),
            "fault injection remains observable when its row wins"
        );
        drop(store);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }
}
