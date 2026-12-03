use crate::turso_util::{
    AlignedAtomicU64, CACHE_SHARDS, EpochWriteGuard, cache_shard_3, checkpoint_database,
    configure_turso_connection, drive_local, ensure_storage_migration_table, execute_cached,
    health_check_database, is_retryable_turso_error, query_cached, record_storage_schema_version,
    retry_busy, storage_schema_version,
};
use bytes::Bytes;
use common::{PlatformError, Result};
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex as AsyncMutex;
#[cfg(test)]
use tokio::sync::{Notify, oneshot};
use turso::Builder;
use turso::transaction::{Transaction, TransactionBehavior};
use turso::{Connection, Database};
use uuid::Uuid;

const CACHE_POOL_MAX_IDLE: usize = 8;

const DEFAULT_TTL: Duration = Duration::from_secs(60);
const MAX_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const HOT_CACHE_MAX_ENTRIES: usize = 1_024;
const HOT_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const CACHE_SCHEMA_VERSION: i64 = 1;
const CREATE_CACHE_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS worker_cache_entries (
  id TEXT PRIMARY KEY,
  cache_name TEXT NOT NULL,
  method TEXT NOT NULL,
  url TEXT NOT NULL,
  vary_headers_json TEXT NOT NULL,
  vary_values_json TEXT NOT NULL,
  status INTEGER NOT NULL,
  headers_json TEXT NOT NULL,
  body_blob BLOB NOT NULL,
  body_size INTEGER NOT NULL,
  expires_at_ms INTEGER NOT NULL,
  last_access_seq INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
)";
#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub default_ttl: Duration,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_entries: 2048,
            max_bytes: 64 * 1024 * 1024,
            default_ttl: DEFAULT_TTL,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CacheRequest {
    pub cache_name: String,
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub bypass_stale: bool,
}

#[derive(Clone, Debug)]
pub struct CacheResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

#[derive(Clone, Debug)]
pub enum CacheLookup {
    Fresh(CacheResponse),
    StaleWhileRevalidate(CacheResponse),
    StaleIfError(CacheResponse),
    Miss,
}

#[derive(Clone, Copy, Debug)]
pub struct HotCacheL1Meta {
    pub shard: usize,
    pub shard_epoch: u64,
    pub expires_at_ms: i64,
    pub swr_until_ms: i64,
}

#[derive(Clone, Debug)]
pub struct HotCacheHit {
    pub status: u16,
    pub flat_headers: Option<Arc<str>>,
    pub body: Bytes,
    pub revalidate: bool,
    pub l1_meta: Option<HotCacheL1Meta>,
}

#[derive(Clone, Debug)]
pub enum HotCacheLookup {
    Hit(HotCacheHit),
    Miss,
}

struct PooledCacheDatabase {
    database: Arc<Database>,
    idle: Arc<Mutex<Vec<Connection>>>,
}

struct CacheConnection {
    conn: Option<Connection>,
    idle: Arc<Mutex<Vec<Connection>>>,
}

impl std::ops::Deref for CacheConnection {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("checked out cache connection")
    }
}

impl Drop for CacheConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            let mut idle = self
                .idle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if idle.len() < CACHE_POOL_MAX_IDLE {
                idle.push(conn);
            }
        }
    }
}

struct LazyCacheDatabase {
    path: PathBuf,
    exists_on_disk: AtomicBool,
    init_lock: AsyncMutex<()>,
    database: OnceLock<PooledCacheDatabase>,
}

impl LazyCacheDatabase {
    async fn ensure_database(&self) -> Result<&PooledCacheDatabase> {
        if let Some(pooled) = self.database.get() {
            return Ok(pooled);
        }
        let _guard = self.init_lock.lock().await;
        if let Some(pooled) = self.database.get() {
            return Ok(pooled);
        }
        let database = Arc::new(
            Builder::new_local(self.path.to_string_lossy().as_ref())
                .build()
                .await
                .map_err(cache_error)?,
        );
        if !self.exists_on_disk.load(Ordering::Acquire) {
            initialize_cache_schema(&database).await?;
            self.exists_on_disk.store(true, Ordering::Release);
        }
        let _ = self.database.set(PooledCacheDatabase {
            database,
            idle: Arc::new(Mutex::new(Vec::new())),
        });
        Ok(self.database.get().expect("cache database initialized"))
    }
}

#[derive(Clone)]
pub struct CacheStore {
    db: Arc<LazyCacheDatabase>,
    config: CacheConfig,
    access_seq: Arc<AtomicU64>,
    mutation_epoch: Arc<AtomicU64>,
    mutation_lock: Arc<AsyncMutex<()>>,
    hot_cache: Arc<HotCache>,
    #[cfg(test)]
    test_hooks: Arc<CacheTestHooks>,
}

trait CacheBaseKeyLookup {
    fn parts(&self) -> (&str, &str, &str);
}

impl PartialEq for dyn CacheBaseKeyLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn CacheBaseKeyLookup + '_ {}

impl Hash for dyn CacheBaseKeyLookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CacheBaseKey {
    cache_name: String,
    method: String,
    url: String,
}

impl Hash for CacheBaseKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl CacheBaseKeyLookup for CacheBaseKey {
    fn parts(&self) -> (&str, &str, &str) {
        (&self.cache_name, &self.method, &self.url)
    }
}

impl<'a> Borrow<dyn CacheBaseKeyLookup + 'a> for CacheBaseKey {
    fn borrow(&self) -> &(dyn CacheBaseKeyLookup + 'a) {
        self
    }
}

struct CacheBaseKeyRef<'a>(&'a str, &'a str, &'a str);

impl CacheBaseKeyLookup for CacheBaseKeyRef<'_> {
    fn parts(&self) -> (&str, &str, &str) {
        (self.0, self.1, self.2)
    }
}

impl CacheBaseKey {
    fn new(cache_name: String, method: String, url: String) -> Self {
        Self {
            cache_name,
            method,
            url,
        }
    }
}

fn is_normalized_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b"!#$%&'*+-.^_`|~".contains(&b)
        })
}

fn is_normalized_header_value(value: &str) -> bool {
    let trimmed = value.trim_matches([' ', '\t', '\n', '\r']);
    trimmed.len() == value.len()
        && !value.bytes().any(|b| matches!(b, b'\n' | b'\r' | 0))
        && (value.is_ascii() || value.chars().all(|ch| u32::from(ch) <= 255))
}

fn flatten_cache_headers(headers: &[(String, String)]) -> Option<Arc<str>> {
    if headers.is_empty() {
        return Some(Arc::from(""));
    }
    let mut cap = 0usize;
    for (name, value) in headers {
        if !is_normalized_header_name(name) || !is_normalized_header_value(value) {
            return None;
        }
        cap += name.len() + value.len() + 2;
    }
    let mut out = String::with_capacity(cap);
    for (idx, (name, value)) in headers.iter().enumerate() {
        if idx > 0 {
            out.push('\0');
        }
        out.push_str(name);
        out.push('\0');
        out.push_str(value);
    }
    Some(Arc::from(out))
}

struct HotCacheEntry {
    id: String,
    base_key: CacheBaseKey,
    vary_headers: Vec<String>,
    vary_values: Vec<String>,
    response: CacheResponse,
    flat_headers: Option<Arc<str>>,
    expires_at_ms: i64,
    swr_until_ms: i64,
    sie_until_ms: i64,
    size_bytes: usize,
    last_seen: AtomicU64,
    referenced: AtomicBool,
    access_seq: AtomicI64,
}

impl HotCacheEntry {
    fn new(
        id: String,
        base_key: CacheBaseKey,
        vary_headers: Vec<String>,
        vary_values: Vec<String>,
        response: CacheResponse,
        expires_at_ms: i64,
    ) -> Self {
        let response_headers = to_header_map(&response.headers);
        let response_control =
            parse_cache_control(header_value(&response_headers, "cache-control"));
        let swr_until_ms = stale_deadline_ms(
            expires_at_ms,
            response_control.stale_while_revalidate.unwrap_or(0),
        );
        let sie_until_ms =
            stale_deadline_ms(expires_at_ms, response_control.stale_if_error.unwrap_or(0));
        let size_bytes = hot_entry_size(&id, &base_key, &vary_headers, &vary_values, &response);
        let flat_headers = flatten_cache_headers(&response.headers);
        Self {
            id,
            base_key,
            vary_headers,
            vary_values,
            response,
            flat_headers,
            expires_at_ms,
            swr_until_ms,
            sie_until_ms,
            size_bytes,
            last_seen: AtomicU64::new(0),
            referenced: AtomicBool::new(false),
            access_seq: AtomicI64::new(0),
        }
    }
}

struct HotCache {
    max_recency_entries: usize,
    max_entries: usize,
    max_bytes: usize,
    insert_epoch: AtomicU64,
    total_entries: AtomicUsize,
    total_bytes: AtomicUsize,
    evict_lock: Mutex<()>,
    shards: [RwLock<HotCacheShard>; CACHE_SHARDS],
    shard_epochs: [AlignedAtomicU64; CACHE_SHARDS],
    recency: Mutex<HashMap<String, i64>>,
}

#[derive(Default)]
struct HotCacheShard {
    entries: HashMap<String, Arc<HotCacheEntry>>,
    base_index: HashMap<CacheBaseKey, Vec<String>>,
}

#[cfg(test)]
struct CacheTestPause {
    reached: oneshot::Sender<()>,
    resume: Arc<Notify>,
}

#[cfg(test)]
#[derive(Default)]
struct CacheTestHooks {
    after_disk_read: Mutex<Option<CacheTestPause>>,
    before_hot_insert: Mutex<Option<CacheTestPause>>,
}

#[cfg(test)]
impl CacheTestHooks {
    fn install(slot: &Mutex<Option<CacheTestPause>>) -> (oneshot::Receiver<()>, Arc<Notify>) {
        let (reached, wait_reached) = oneshot::channel();
        let resume = Arc::new(Notify::new());
        *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(CacheTestPause {
            reached,
            resume: Arc::clone(&resume),
        });
        (wait_reached, resume)
    }

    fn install_after_disk_read(&self) -> (oneshot::Receiver<()>, Arc<Notify>) {
        Self::install(&self.after_disk_read)
    }

    fn install_before_hot_insert(&self) -> (oneshot::Receiver<()>, Arc<Notify>) {
        Self::install(&self.before_hot_insert)
    }

    async fn pause(slot: &Mutex<Option<CacheTestPause>>) {
        let pause = slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(pause) = pause {
            let _ = pause.reached.send(());
            pause.resume.notified().await;
        }
    }
}

struct CacheRecord {
    id: String,
    vary_headers_json: String,
    vary_values_json: String,
    status: i64,
    headers_json: String,
    body: Vec<u8>,
    expires_at_ms: i64,
}

struct CacheDeleteCandidate {
    id: String,
}

struct CacheCleanupCandidate {
    id: String,
    headers_json: String,
    expires_at_ms: i64,
}

#[derive(Default)]
struct CacheControl {
    no_store: bool,
    no_cache: bool,
    private: bool,
    max_age: Option<u64>,
    s_maxage: Option<u64>,
    stale_while_revalidate: Option<u64>,
    stale_if_error: Option<u64>,
}

impl HotCache {
    fn new(config: &CacheConfig) -> Self {
        Self {
            max_recency_entries: config.max_entries,
            max_entries: config.max_entries.min(HOT_CACHE_MAX_ENTRIES),
            max_bytes: config.max_bytes.min(HOT_CACHE_MAX_BYTES),
            insert_epoch: AtomicU64::new(0),
            total_entries: AtomicUsize::new(0),
            total_bytes: AtomicUsize::new(0),
            evict_lock: Mutex::new(()),
            shards: std::array::from_fn(|_| RwLock::new(HotCacheShard::default())),
            shard_epochs: std::array::from_fn(|_| AlignedAtomicU64::default()),
            recency: Mutex::new(HashMap::new()),
        }
    }

    #[inline]
    fn shard_epoch(&self, shard: usize) -> u64 {
        self.shard_epochs[shard].load(Ordering::Acquire)
    }

    #[inline]
    fn l1_meta_for(
        &self,
        shard_idx: usize,
        entry: &HotCacheEntry,
        kind: u8,
    ) -> Option<HotCacheL1Meta> {
        (kind <= 1
            && self.max_entries > 128
            && self.max_recency_entries > 128
            && entry.vary_headers.is_empty())
        .then(|| HotCacheL1Meta {
            shard: shard_idx,
            shard_epoch: self.shard_epochs[shard_idx].load(Ordering::Acquire),
            expires_at_ms: entry.expires_at_ms,
            swr_until_ms: entry.swr_until_ms,
        })
    }

    fn shard_for(cache_name: &str, method: &str, url: &str) -> usize {
        cache_shard_3(cache_name, method, url)
    }

    fn touch_entry_shared(&self, entry: &HotCacheEntry, access_seq_counter: &AtomicU64) {
        let cur_epoch = self.insert_epoch.load(Ordering::Relaxed);
        if entry.last_seen.load(Ordering::Relaxed) != cur_epoch {
            entry.last_seen.store(cur_epoch, Ordering::Relaxed);
        }
        if !entry.referenced.load(Ordering::Relaxed) {
            entry.referenced.store(true, Ordering::Relaxed);
        }
        if self.max_recency_entries > 0 {
            let cur_seq = access_seq_counter.load(Ordering::Relaxed) as i64;
            let entry_seq = entry.access_seq.load(Ordering::Relaxed);
            if entry_seq.saturating_add(1) < cur_seq {
                let next = access_seq_counter.fetch_add(1, Ordering::Relaxed) as i64;
                entry.access_seq.store(next, Ordering::Relaxed);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn lookup_entry(
        &self,
        cache_name: &str,
        method: &str,
        url: &str,
        request_headers: Option<&HashMap<String, String>>,
        now_ms: i64,
        bypass_stale: bool,
        access_seq_counter: &AtomicU64,
    ) -> Option<(Arc<HotCacheEntry>, u8, Option<HotCacheL1Meta>)> {
        let shard_idx = Self::shard_for(cache_name, method, url);
        let empty_headers = HashMap::new();
        let mut expired_to_remove: Vec<Arc<HotCacheEntry>> = Vec::new();
        let found = {
            let state = self.read_shard(shard_idx);
            let lookup: &(dyn CacheBaseKeyLookup + '_) = &CacheBaseKeyRef(cache_name, method, url);
            let ids = state.base_index.get(lookup)?;
            if ids.len() == 1 {
                let entry = state.entries.get(&ids[0])?;
                let headers_map = request_headers.unwrap_or(&empty_headers);
                if entry.vary_headers.is_empty()
                    || vary_values_match(&entry.vary_headers, &entry.vary_values, headers_map)
                {
                    if now_ms <= entry.expires_at_ms {
                        self.touch_entry_shared(entry, access_seq_counter);
                        let meta = self.l1_meta_for(shard_idx, entry, 0);
                        return Some((Arc::clone(entry), 0, meta));
                    }
                    if now_ms > entry.swr_until_ms.max(entry.sie_until_ms) {
                        expired_to_remove.push(Arc::clone(entry));
                        None
                    } else if bypass_stale {
                        None
                    } else if now_ms <= entry.swr_until_ms
                        && entry.swr_until_ms > entry.expires_at_ms
                    {
                        self.touch_entry_shared(entry, access_seq_counter);
                        let meta = self.l1_meta_for(shard_idx, entry, 1);
                        return Some((Arc::clone(entry), 1, meta));
                    } else if now_ms <= entry.sie_until_ms
                        && entry.sie_until_ms > entry.expires_at_ms
                    {
                        self.touch_entry_shared(entry, access_seq_counter);
                        return Some((Arc::clone(entry), 2, None));
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                let mut candidates = ids
                    .iter()
                    .filter_map(|id| {
                        let entry = state.entries.get(id)?;
                        let score = (
                            entry.last_seen.load(Ordering::Relaxed),
                            entry.referenced.load(Ordering::Relaxed),
                        );
                        Some((score, Arc::clone(entry)))
                    })
                    .collect::<Vec<_>>();
                candidates.sort_unstable_by_key(|candidate| std::cmp::Reverse(candidate.0));
                let headers_map = request_headers.unwrap_or(&empty_headers);
                let mut result = None;
                for (_, entry) in candidates {
                    if !entry.vary_headers.is_empty()
                        && !vary_values_match(&entry.vary_headers, &entry.vary_values, headers_map)
                    {
                        continue;
                    }
                    if now_ms <= entry.expires_at_ms {
                        self.touch_entry_shared(&entry, access_seq_counter);
                        let meta = self.l1_meta_for(shard_idx, &entry, 0);
                        result = Some((entry, 0, meta));
                        break;
                    }
                    if now_ms > entry.swr_until_ms.max(entry.sie_until_ms) {
                        expired_to_remove.push(entry);
                        continue;
                    }
                    if bypass_stale {
                        continue;
                    }
                    if now_ms <= entry.swr_until_ms && entry.swr_until_ms > entry.expires_at_ms {
                        self.touch_entry_shared(&entry, access_seq_counter);
                        let meta = self.l1_meta_for(shard_idx, &entry, 1);
                        result = Some((entry, 1, meta));
                        break;
                    }
                    if now_ms <= entry.sie_until_ms && entry.sie_until_ms > entry.expires_at_ms {
                        self.touch_entry_shared(&entry, access_seq_counter);
                        result = Some((entry, 2, None));
                        break;
                    }
                }
                result
            }
        };
        for entry in expired_to_remove {
            self.remove_if_current(shard_idx, &entry);
        }
        found
    }

    #[allow(clippy::too_many_arguments)]
    fn lookup(
        &self,
        cache_name: &str,
        method: &str,
        url: &str,
        request_headers: Option<&HashMap<String, String>>,
        now_ms: i64,
        bypass_stale: bool,
        access_seq_counter: &AtomicU64,
    ) -> Option<CacheLookup> {
        let (entry, kind, _) = self.lookup_entry(
            cache_name,
            method,
            url,
            request_headers,
            now_ms,
            bypass_stale,
            access_seq_counter,
        )?;
        let response = entry.response.clone();
        Some(match kind {
            0 => CacheLookup::Fresh(response),
            1 => CacheLookup::StaleWhileRevalidate(response),
            _ => CacheLookup::StaleIfError(response),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn lookup_fast(
        &self,
        cache_name: &str,
        method: &str,
        url: &str,
        request_headers: Option<&HashMap<String, String>>,
        now_ms: i64,
        bypass_stale: bool,
        access_seq_counter: &AtomicU64,
    ) -> Option<HotCacheHit> {
        let (entry, kind, l1_meta) = self.lookup_entry(
            cache_name,
            method,
            url,
            request_headers,
            now_ms,
            bypass_stale,
            access_seq_counter,
        )?;
        Some(HotCacheHit {
            status: entry.response.status,
            flat_headers: entry.flat_headers.clone(),
            body: entry.response.body.clone(),
            revalidate: kind == 1,
            l1_meta,
        })
    }

    fn record_evicted_recency(&self, id: String, seq: i64) {
        if seq <= 0 || self.max_recency_entries == 0 {
            return;
        }
        let mut recency = self
            .recency
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if recency.len() >= self.max_recency_entries
            && !recency.contains_key(&id)
            && let Some(oldest) = recency
                .iter()
                .min_by_key(|(_, sequence)| *sequence)
                .map(|(k, _)| k.clone())
        {
            recency.remove(&oldest);
        }
        recency.insert(id, seq);
    }

    fn evict_one_global(&self) -> bool {
        let mut victim: Option<(usize, (u64, bool), String)> = None;
        for (idx, shard) in self.shards.iter().enumerate() {
            let state = shard
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (id, entry) in &state.entries {
                let score = (
                    entry.last_seen.load(Ordering::Relaxed),
                    entry.referenced.load(Ordering::Relaxed),
                );
                if victim.as_ref().is_none_or(|(_, best, _)| score < *best) {
                    victim = Some((idx, score, id.clone()));
                }
            }
        }
        let Some((idx, _, id)) = victim else {
            return false;
        };
        let removed = {
            let mut state = self.write_shard(idx);
            state.remove_entry(&id)
        };
        if let Some(entry) = removed {
            self.total_entries.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_sub(entry.size_bytes, Ordering::Relaxed);
            self.record_evicted_recency(entry.id.clone(), entry.access_seq.load(Ordering::Relaxed));
            true
        } else {
            false
        }
    }

    fn insert(&self, entry: HotCacheEntry) {
        let shard_idx = Self::shard_for(
            &entry.base_key.cache_name,
            &entry.base_key.method,
            &entry.base_key.url,
        );
        {
            let removed = self.write_shard(shard_idx).remove_entry(&entry.id);
            if let Some(old) = removed {
                self.total_entries.fetch_sub(1, Ordering::Relaxed);
                self.total_bytes
                    .fetch_sub(old.size_bytes, Ordering::Relaxed);
                self.record_evicted_recency(old.id.clone(), old.access_seq.load(Ordering::Relaxed));
            }
        }
        if self.max_entries == 0 || self.max_bytes == 0 || entry.size_bytes > self.max_bytes {
            return;
        }
        if self.total_entries.load(Ordering::Relaxed) >= self.max_entries
            || self
                .total_bytes
                .load(Ordering::Relaxed)
                .saturating_add(entry.size_bytes)
                > self.max_bytes
        {
            let _guard = self
                .evict_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while self.total_entries.load(Ordering::Relaxed) >= self.max_entries
                || self
                    .total_bytes
                    .load(Ordering::Relaxed)
                    .saturating_add(entry.size_bytes)
                    > self.max_bytes
            {
                if !self.evict_one_global() {
                    break;
                }
            }
        }
        let epoch = self.insert_epoch.fetch_add(1, Ordering::Relaxed) + 1;
        entry.last_seen.store(epoch, Ordering::Relaxed);
        let added_bytes = entry.size_bytes;
        let removed = {
            let mut state = self.write_shard(shard_idx);
            state.insert(entry)
        };
        if let Some(old) = removed {
            if added_bytes >= old.size_bytes {
                self.total_bytes
                    .fetch_add(added_bytes - old.size_bytes, Ordering::Relaxed);
            } else {
                self.total_bytes
                    .fetch_sub(old.size_bytes - added_bytes, Ordering::Relaxed);
            }
        } else {
            self.total_entries.fetch_add(1, Ordering::Relaxed);
            self.total_bytes.fetch_add(added_bytes, Ordering::Relaxed);
        }
    }

    fn remove_if_current(&self, shard_idx: usize, entry: &Arc<HotCacheEntry>) {
        let removed = {
            let mut state = self.write_shard(shard_idx);
            if state
                .entries
                .get(&entry.id)
                .is_some_and(|current| Arc::ptr_eq(current, entry))
            {
                state.remove_entry(&entry.id)
            } else {
                None
            }
        };
        if let Some(old) = removed {
            self.total_entries.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_sub(old.size_bytes, Ordering::Relaxed);
            self.record_evicted_recency(old.id.clone(), old.access_seq.load(Ordering::Relaxed));
        }
    }

    fn invalidate_ids<'a>(&self, ids: impl IntoIterator<Item = &'a str>) {
        let id_list: Vec<&str> = ids.into_iter().collect();
        if id_list.is_empty() {
            return;
        }
        for idx in 0..CACHE_SHARDS {
            let mut state = self.write_shard(idx);
            for id in &id_list {
                if let Some(old) = state.remove_entry(id) {
                    self.total_entries.fetch_sub(1, Ordering::Relaxed);
                    self.total_bytes
                        .fetch_sub(old.size_bytes, Ordering::Relaxed);
                }
            }
        }
        let mut recency = self
            .recency
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for id in id_list {
            recency.remove(id);
        }
    }

    fn invalidate_base(&self, base_key: &CacheBaseKey) {
        let shard_idx = Self::shard_for(&base_key.cache_name, &base_key.method, &base_key.url);
        let removed_ids = {
            let mut state = self.write_shard(shard_idx);
            let ids = state.base_index.get(base_key).cloned().unwrap_or_default();
            for id in &ids {
                if let Some(old) = state.remove_entry(id) {
                    self.total_entries.fetch_sub(1, Ordering::Relaxed);
                    self.total_bytes
                        .fetch_sub(old.size_bytes, Ordering::Relaxed);
                }
            }
            ids
        };
        if !removed_ids.is_empty() {
            let mut recency = self
                .recency
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for id in removed_ids {
                recency.remove(&id);
            }
        }
    }

    fn record_access(&self, id: String, sequence: i64) {
        for shard in &self.shards {
            let state = shard
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = state.entries.get(&id) {
                entry.access_seq.store(sequence, Ordering::Relaxed);
                return;
            }
        }
        self.record_evicted_recency(id, sequence);
    }

    fn live_recency_snapshot(&self) -> HashMap<String, i64> {
        let mut out = self
            .recency
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        for shard in &self.shards {
            let state = shard
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (id, entry) in &state.entries {
                let seq = entry.access_seq.load(Ordering::Relaxed);
                if seq > 0 {
                    out.insert(id.clone(), seq);
                }
            }
        }
        out
    }

    fn read_shard(&self, idx: usize) -> RwLockReadGuard<'_, HotCacheShard> {
        self.shards[idx]
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write_shard(&self, idx: usize) -> EpochWriteGuard<'_, HotCacheShard> {
        EpochWriteGuard::new(
            self.shards[idx]
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            &self.shard_epochs[idx],
        )
    }
}

impl HotCacheShard {
    fn insert(&mut self, entry: HotCacheEntry) -> Option<Arc<HotCacheEntry>> {
        let prev = self.remove_entry(&entry.id);
        let entry = Arc::new(entry);
        self.base_index
            .entry(entry.base_key.clone())
            .or_default()
            .push(entry.id.clone());
        self.entries.insert(entry.id.clone(), Arc::clone(&entry));
        prev
    }

    fn remove_entry(&mut self, id: &str) -> Option<Arc<HotCacheEntry>> {
        let entry = self.entries.remove(id)?;
        let remove_base = if let Some(ids) = self.base_index.get_mut(&entry.base_key) {
            ids.retain(|candidate| candidate != id);
            ids.is_empty()
        } else {
            false
        };
        if remove_base {
            self.base_index.remove(&entry.base_key);
        }
        Some(entry)
    }
}

impl CacheStore {
    pub async fn open(path: impl AsRef<std::path::Path>, config: CacheConfig) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut exists_on_disk = false;
        let mut initial_access_seq = 1u64;
        if path.exists() {
            // Validate schema and recover persisted access sequence for existing
            // cache databases, then drop the handle so unused cache stores do not
            // retain Turso BufferPool arenas at idle.
            let database = Builder::new_local(path.to_string_lossy().as_ref())
                .build()
                .await
                .map_err(cache_error)?;
            initialize_cache_schema(&database).await?;
            let conn = database.connect().map_err(cache_error)?;
            configure_cache_connection(&conn).await?;
            let mut rows = query_cached(
                &conn,
                "SELECT COALESCE(MAX(last_access_seq), 0)
                 FROM worker_cache_entries",
                (),
            )
            .await
            .map_err(cache_error)?;
            let persisted_max = rows
                .next()
                .await
                .map_err(cache_error)?
                .map(|row| row.get::<i64>(0).map_err(cache_error))
                .transpose()?
                .unwrap_or(0)
                .max(0) as u64;
            initial_access_seq = persisted_max.saturating_add(1);
            drop(rows);
            drop(conn);
            drop(database);
            exists_on_disk = true;
        }
        Ok(Self {
            db: Arc::new(LazyCacheDatabase {
                path,
                exists_on_disk: AtomicBool::new(exists_on_disk),
                init_lock: AsyncMutex::new(()),
                database: OnceLock::new(),
            }),
            hot_cache: Arc::new(HotCache::new(&config)),
            config,
            access_seq: Arc::new(AtomicU64::new(initial_access_seq)),
            mutation_epoch: Arc::new(AtomicU64::new(0)),
            mutation_lock: Arc::new(AsyncMutex::new(())),
            #[cfg(test)]
            test_hooks: Arc::new(CacheTestHooks::default()),
        })
    }

    pub fn is_database_open(&self) -> bool {
        self.db.database.get().is_some()
    }

    #[inline]
    pub fn hot_shard_epoch(&self, shard: usize) -> u64 {
        self.hot_cache.shard_epoch(shard)
    }

    /// Fast synchronous hot-cache lookup returning pre-flattened headers + shared
    /// `Bytes` body (zero header formatting or `Vec<(String, String)>` cloning).
    pub fn try_get_hot_fast(&self, request: &CacheRequest) -> Result<Option<HotCacheLookup>> {
        let Some(method) = normalize_cache_method_ref(&request.method) else {
            return Ok(Some(HotCacheLookup::Miss));
        };
        let request_headers = if request.headers.is_empty() {
            None
        } else {
            let map = to_header_map(&request.headers);
            let request_control = parse_cache_control(header_value(&map, "cache-control"));
            if request_control.no_store || request_control.no_cache {
                return Ok(Some(HotCacheLookup::Miss));
            }
            Some(map)
        };
        let cache_name = normalize_cache_name_ref(&request.cache_name);
        let now_ms = epoch_ms_i64()?;
        if let Some(hit) = self.hot_cache.lookup_fast(
            cache_name,
            method,
            &request.url,
            request_headers.as_ref(),
            now_ms,
            request.bypass_stale,
            &self.access_seq,
        ) {
            return Ok(Some(HotCacheLookup::Hit(hit)));
        }
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(Some(HotCacheLookup::Miss));
        }
        Ok(None)
    }

    /// Synchronous hot-cache lookup returning `Some(CacheLookup)` when answered
    /// directly from RAM (or when no cache DB exists on disk), and `None` when
    /// callers must fall back to SQLite via [`Self::get`].
    pub fn try_get_hot(&self, request: &CacheRequest) -> Result<Option<CacheLookup>> {
        let Some(method) = normalize_cache_method_ref(&request.method) else {
            return Ok(Some(CacheLookup::Miss));
        };
        let request_headers = if request.headers.is_empty() {
            None
        } else {
            let map = to_header_map(&request.headers);
            let request_control = parse_cache_control(header_value(&map, "cache-control"));
            if request_control.no_store || request_control.no_cache {
                return Ok(Some(CacheLookup::Miss));
            }
            Some(map)
        };
        let cache_name = normalize_cache_name_ref(&request.cache_name);
        let now_ms = epoch_ms_i64()?;
        if let Some(lookup) = self.hot_cache.lookup(
            cache_name,
            method,
            &request.url,
            request_headers.as_ref(),
            now_ms,
            request.bypass_stale,
            &self.access_seq,
        ) {
            return Ok(Some(lookup));
        }
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(Some(CacheLookup::Miss));
        }
        Ok(None)
    }

    pub async fn get(&self, request: &CacheRequest) -> Result<CacheLookup> {
        let Some(method_ref) = normalize_cache_method_ref(&request.method) else {
            return Ok(CacheLookup::Miss);
        };
        let request_headers_opt = if request.headers.is_empty() {
            None
        } else {
            let map = to_header_map(&request.headers);
            let request_control = parse_cache_control(header_value(&map, "cache-control"));
            if request_control.no_store || request_control.no_cache {
                return Ok(CacheLookup::Miss);
            }
            Some(map)
        };

        let cache_name_ref = normalize_cache_name_ref(&request.cache_name);
        let now_ms = epoch_ms_i64()?;
        if let Some(lookup) = self.hot_cache.lookup(
            cache_name_ref,
            method_ref,
            &request.url,
            request_headers_opt.as_ref(),
            now_ms,
            request.bypass_stale,
            &self.access_seq,
        ) {
            return Ok(lookup);
        }
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(CacheLookup::Miss);
        }
        let cache_name = cache_name_ref.to_string();
        let method = method_ref.to_string();
        let request_headers = request_headers_opt.unwrap_or_default();
        let base_key = CacheBaseKey::new(cache_name.clone(), method.clone(), request.url.clone());

        let mutation_epoch = self.mutation_epoch.load(Ordering::Acquire);
        let conn = self.connect().await?;
        let mut rows = query_cached(
            &conn,
                "SELECT id, vary_headers_json, vary_values_json, status, headers_json, body_blob, expires_at_ms
                 FROM worker_cache_entries
                 WHERE cache_name = ?1 AND method = ?2 AND url = ?3
                 ORDER BY last_access_seq DESC",
                (cache_name.as_str(), method.as_str(), request.url.as_str()),
            )
            .await
            .map_err(cache_error)?;

        let mut expired = Vec::new();
        let mut stale = Vec::new();
        let mut selected_id = String::new();
        let mut selected_hot_entry = None;
        let mut lookup = CacheLookup::Miss;

        while let Some(row) = rows.next().await.map_err(cache_error)? {
            let mut record = row_to_record(&row)?;
            let vary_headers: Vec<String> =
                match crate::json::from_string(std::mem::take(&mut record.vary_headers_json)) {
                    Ok(value) => value,
                    Err(_) => {
                        stale.push(CacheDeleteCandidate { id: record.id });
                        continue;
                    }
                };
            let stored_vary_values: Vec<String> =
                match crate::json::from_string(std::mem::take(&mut record.vary_values_json)) {
                    Ok(value) => value,
                    Err(_) => {
                        stale.push(CacheDeleteCandidate { id: record.id });
                        continue;
                    }
                };
            let request_vary_values = derive_vary_values(&vary_headers, &request_headers);
            if request_vary_values != stored_vary_values {
                continue;
            }

            let headers: Vec<(String, String)> =
                match crate::json::from_string(std::mem::take(&mut record.headers_json)) {
                    Ok(value) => value,
                    Err(_) => {
                        stale.push(CacheDeleteCandidate { id: record.id });
                        continue;
                    }
                };

            let response = CacheResponse {
                status: record.status as u16,
                headers,
                body: Bytes::from(record.body),
            };
            let response_headers = to_header_map(&response.headers);
            let response_control =
                parse_cache_control(header_value(&response_headers, "cache-control"));
            let swr_until_ms = stale_deadline_ms(
                record.expires_at_ms,
                response_control.stale_while_revalidate.unwrap_or(0),
            );
            let sie_until_ms = stale_deadline_ms(
                record.expires_at_ms,
                response_control.stale_if_error.unwrap_or(0),
            );
            let max_stale_until_ms = swr_until_ms.max(sie_until_ms);

            if now_ms <= record.expires_at_ms {
                selected_id = record.id.clone();
                selected_hot_entry = Some(HotCacheEntry::new(
                    record.id,
                    base_key.clone(),
                    vary_headers,
                    stored_vary_values,
                    response.clone(),
                    record.expires_at_ms,
                ));
                lookup = CacheLookup::Fresh(response);
                break;
            }

            if now_ms > max_stale_until_ms {
                expired.push(CacheDeleteCandidate { id: record.id });
                continue;
            }

            if request.bypass_stale {
                continue;
            }

            if now_ms <= swr_until_ms && response_control.stale_while_revalidate.unwrap_or(0) > 0 {
                selected_id = record.id.clone();
                selected_hot_entry = Some(HotCacheEntry::new(
                    record.id,
                    base_key.clone(),
                    vary_headers,
                    stored_vary_values,
                    response.clone(),
                    record.expires_at_ms,
                ));
                lookup = CacheLookup::StaleWhileRevalidate(response);
            } else if now_ms <= sie_until_ms && response_control.stale_if_error.unwrap_or(0) > 0 {
                selected_id = record.id.clone();
                selected_hot_entry = Some(HotCacheEntry::new(
                    record.id,
                    base_key.clone(),
                    vary_headers,
                    stored_vary_values,
                    response.clone(),
                    record.expires_at_ms,
                ));
                lookup = CacheLookup::StaleIfError(response);
            } else {
                continue;
            }
            break;
        }
        drop(rows);
        #[cfg(test)]
        CacheTestHooks::pause(&self.test_hooks.after_disk_read).await;

        if !expired.is_empty() || !stale.is_empty() || selected_hot_entry.is_some() {
            let _mutation_guard = self.mutation_lock.lock().await;
            if self.mutation_epoch.load(Ordering::Acquire) == mutation_epoch {
                if !expired.is_empty() {
                    self.remove_records(&conn, &expired).await?;
                }
                if !stale.is_empty() {
                    self.remove_records(&conn, &stale).await?;
                }
                #[cfg(test)]
                if selected_hot_entry.is_some() {
                    CacheTestHooks::pause(&self.test_hooks.before_hot_insert).await;
                }
                if let Some(entry) = selected_hot_entry.take() {
                    self.hot_cache.insert(entry);
                }
            }
        }
        if !selected_id.is_empty() {
            self.hot_cache
                .record_access(selected_id, self.next_access_seq());
        }

        Ok(lookup)
    }

    pub async fn put(&self, request: &CacheRequest, response: CacheResponse) -> Result<bool> {
        let method = request.method.trim().to_ascii_uppercase();
        if method != "GET" {
            return Ok(false);
        }
        let request_headers = to_header_map(&request.headers);
        if request_headers.contains_key("authorization") || request_headers.contains_key("cookie") {
            return Ok(false);
        }
        let request_control = parse_cache_control(header_value(&request_headers, "cache-control"));
        if request_control.no_store {
            return Ok(false);
        }

        if !(200..300).contains(&response.status) {
            return Ok(false);
        }

        let response_headers = to_header_map(&response.headers);
        let response_control =
            parse_cache_control(header_value(&response_headers, "cache-control"));
        if response_control.no_store || response_control.no_cache || response_control.private {
            return Ok(false);
        }
        if response_headers.contains_key("set-cookie") {
            return Ok(false);
        }

        let Some(vary_headers) = parse_vary_headers(&response.headers) else {
            return Ok(false);
        };
        let vary_values = derive_vary_values(&vary_headers, &request_headers);

        let ttl = choose_ttl(response_control, self.config.default_ttl);
        if ttl.is_zero() {
            return Ok(false);
        }

        let cache_name = normalize_cache_name(&request.cache_name);
        let size_bytes =
            estimate_entry_size(&cache_name, &method, &request.url, &response, &vary_values);
        if size_bytes > self.config.max_bytes {
            return Ok(false);
        }
        let base_key = CacheBaseKey::new(cache_name.clone(), method.clone(), request.url.clone());

        let vary_headers_json = crate::json::to_string(&vary_headers)
            .map_err(|error| PlatformError::runtime(format!("cache error: {error}")))?;
        let vary_values_json = crate::json::to_string(&vary_values)
            .map_err(|error| PlatformError::runtime(format!("cache error: {error}")))?;
        let headers_json = crate::json::to_string(&response.headers)
            .map_err(|error| PlatformError::runtime(format!("cache error: {error}")))?;

        let conn = self.connect().await?;
        let now_ms = epoch_ms_i64()?;
        let expires_at_ms = now_ms + ttl.as_millis() as i64;
        let access_seq = self.next_access_seq();
        let entry_id = Uuid::new_v4().to_string();
        let _mutation_guard = self.mutation_lock.lock().await;

        let existing_variant = retry_busy(
            || async {
                let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).await?;
                let written = async {
                    let existing_variant = self
                        .load_variant_candidates(
                            &tx,
                            &cache_name,
                            &method,
                            &request.url,
                            &vary_headers_json,
                            &vary_values_json,
                        )
                        .await?;
                    execute_cached(
                        &tx,
                        "INSERT INTO worker_cache_entries (
                               id, cache_name, method, url, vary_headers_json, vary_values_json,
                               status, headers_json, body_blob, body_size,
                               expires_at_ms, last_access_seq, updated_at_ms
                             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                             ON CONFLICT(cache_name, method, url, vary_headers_json, vary_values_json)
                             DO UPDATE SET
                               status = excluded.status,
                               headers_json = excluded.headers_json,
                               body_blob = excluded.body_blob,
                               body_size = excluded.body_size,
                               expires_at_ms = excluded.expires_at_ms,
                               last_access_seq = excluded.last_access_seq,
                               updated_at_ms = excluded.updated_at_ms",
                        (
                            entry_id.as_str(),
                            cache_name.as_str(),
                            method.as_str(),
                            request.url.as_str(),
                            vary_headers_json.as_str(),
                            vary_values_json.as_str(),
                            response.status as i64,
                            headers_json.as_str(),
                            response.body.as_ref(),
                            size_bytes as i64,
                            expires_at_ms,
                            access_seq,
                            now_ms,
                        ),
                    )
                    .await?;
                    Ok(existing_variant)
                }
                .await;
                let existing_variant = match written {
                    Ok(existing_variant) => existing_variant,
                    Err(error) => {
                        let _ = drive_local(tx.rollback()).await;
                        return Err(error);
                    }
                };
                if let Err(error) = drive_local(tx.commit()).await {
                    // A commit error can be ambiguous. Invalidate conservatively
                    // so a prior decoded response cannot outlive a disk commit.
                    self.hot_cache.invalidate_base(&base_key);
                    self.mutation_epoch.fetch_add(1, Ordering::AcqRel);
                    return Err(error);
                }
                Ok(existing_variant)
            },
            is_retryable_turso_error,
        )
        .await
        .map_err(cache_error_after_retry)?;
        let committed_id = existing_variant
            .first()
            .map(|existing| existing.id.clone())
            .unwrap_or_else(|| entry_id.clone());
        self.hot_cache.invalidate_base(&base_key);
        self.mutation_epoch.fetch_add(1, Ordering::AcqRel);
        if existing_variant.len() > 1 {
            self.remove_records(&conn, &existing_variant[1..]).await?;
        }
        self.cleanup_expired(&conn, now_ms).await?;
        self.evict_if_needed(&conn).await?;
        let hot_entry = HotCacheEntry::new(
            committed_id,
            base_key,
            vary_headers,
            vary_values,
            response,
            expires_at_ms,
        );
        hot_entry.access_seq.store(access_seq, Ordering::Relaxed);
        self.hot_cache.insert(hot_entry);
        Ok(true)
    }

    pub async fn delete(&self, request: &CacheRequest) -> Result<bool> {
        let Some(method) = normalize_cache_method(&request.method) else {
            return Ok(false);
        };
        let request_headers = to_header_map(&request.headers);
        let cache_name = normalize_cache_name(&request.cache_name);
        let base_key = CacheBaseKey::new(cache_name.clone(), method.clone(), request.url.clone());
        let _mutation_guard = self.mutation_lock.lock().await;
        self.hot_cache.invalidate_base(&base_key);
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(false);
        }
        let conn = self.connect().await?;
        let records = self
            .load_candidates(&conn, &cache_name, &method, &request.url)
            .await?;

        let mut to_delete = Vec::new();
        for mut record in records {
            let vary_headers: Vec<String> =
                match crate::json::from_string(std::mem::take(&mut record.vary_headers_json)) {
                    Ok(value) => value,
                    Err(_) => {
                        to_delete.push(CacheDeleteCandidate { id: record.id });
                        continue;
                    }
                };
            let stored_vary_values: Vec<String> =
                match crate::json::from_string(std::mem::take(&mut record.vary_values_json)) {
                    Ok(value) => value,
                    Err(_) => {
                        to_delete.push(CacheDeleteCandidate { id: record.id });
                        continue;
                    }
                };
            if derive_vary_values(&vary_headers, &request_headers) == stored_vary_values {
                to_delete.push(CacheDeleteCandidate { id: record.id });
            }
        }

        if to_delete.is_empty() {
            return Ok(false);
        }

        self.remove_records(&conn, &to_delete).await?;
        self.hot_cache.invalidate_base(&base_key);
        Ok(true)
    }

    async fn load_candidates(
        &self,
        conn: &Connection,
        cache_name: &str,
        method: &str,
        url: &str,
    ) -> Result<Vec<CacheRecord>> {
        let mut rows = query_cached(
            conn,
                "SELECT id, vary_headers_json, vary_values_json, status, headers_json, body_blob, expires_at_ms
                 FROM worker_cache_entries
                 WHERE cache_name = ?1 AND method = ?2 AND url = ?3",
                (cache_name, method, url),
            )
            .await
            .map_err(cache_error)?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(cache_error)? {
            out.push(row_to_record(&row)?);
        }
        Ok(out)
    }

    async fn load_variant_candidates(
        &self,
        conn: &Connection,
        cache_name: &str,
        method: &str,
        url: &str,
        vary_headers_json: &str,
        vary_values_json: &str,
    ) -> turso::Result<Vec<CacheDeleteCandidate>> {
        let mut rows = query_cached(
            conn,
            "SELECT id
                 FROM worker_cache_entries
                 WHERE cache_name = ?1 AND method = ?2 AND url = ?3
                   AND vary_headers_json = ?4 AND vary_values_json = ?5",
            (cache_name, method, url, vary_headers_json, vary_values_json),
        )
        .await?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(CacheDeleteCandidate {
                id: row.get::<String>(0)?,
            });
        }
        Ok(out)
    }

    async fn cleanup_expired(&self, conn: &Connection, now_ms: i64) -> Result<()> {
        let mut cursor_expires_at = i64::MIN;
        let mut cursor_id = String::new();
        loop {
            let mut rows = query_cached(
                conn,
                "SELECT id, headers_json, expires_at_ms
                     FROM worker_cache_entries
                     WHERE expires_at_ms <= ?1
                       AND (expires_at_ms > ?2 OR (expires_at_ms = ?2 AND id > ?3))
                     ORDER BY expires_at_ms ASC, id ASC
                     LIMIT 64",
                (now_ms, cursor_expires_at, cursor_id.as_str()),
            )
            .await
            .map_err(cache_error)?;
            let mut expired = Vec::new();
            let mut scanned_any = false;
            while let Some(row) = rows.next().await.map_err(cache_error)? {
                scanned_any = true;
                let candidate = CacheCleanupCandidate {
                    id: row.get::<String>(0).map_err(cache_error)?,
                    headers_json: row.get::<String>(1).map_err(cache_error)?,
                    expires_at_ms: row.get::<i64>(2).map_err(cache_error)?,
                };
                cursor_expires_at = candidate.expires_at_ms;
                cursor_id = candidate.id.clone();
                let should_delete = match crate::json::from_string::<Vec<(String, String)>>(
                    candidate.headers_json.clone(),
                ) {
                    Ok(headers) => {
                        let response_headers = to_header_map(&headers);
                        let response_control =
                            parse_cache_control(header_value(&response_headers, "cache-control"));
                        now_ms > max_stale_deadline_ms(candidate.expires_at_ms, &response_control)
                    }
                    Err(_) => true,
                };
                if should_delete {
                    expired.push(CacheDeleteCandidate { id: candidate.id });
                }
            }
            drop(rows);
            if !scanned_any {
                break;
            }
            if expired.is_empty() {
                continue;
            }
            self.remove_records(conn, &expired).await?;
        }
        Ok(())
    }

    async fn evict_if_needed(&self, conn: &Connection) -> Result<()> {
        let (mut count, mut total_bytes) = self.cache_usage(conn).await?;
        if count <= self.config.max_entries && total_bytes <= self.config.max_bytes {
            return Ok(());
        }
        let mut rows = query_cached(
            conn,
            "SELECT id, last_access_seq, body_size FROM worker_cache_entries",
            (),
        )
        .await
        .map_err(cache_error)?;
        let recency = self.hot_cache.live_recency_snapshot();
        let mut candidates = Vec::new();
        while let Some(row) = rows.next().await.map_err(cache_error)? {
            let id = row.get::<String>(0).map_err(cache_error)?;
            let sequence = row.get::<i64>(1).map_err(cache_error)?;
            let body_size = row.get::<i64>(2).map_err(cache_error)?.max(0) as usize;
            let effective_seq = recency.get(&id).copied().unwrap_or(sequence);
            candidates.push((effective_seq, id, body_size));
        }
        drop(rows);
        candidates.sort_unstable_by_key(|(seq, _, _)| *seq);
        let mut victims = Vec::new();
        for (_, id, body_size) in candidates {
            if count <= self.config.max_entries && total_bytes <= self.config.max_bytes {
                break;
            }
            count = count.saturating_sub(1);
            total_bytes = total_bytes.saturating_sub(body_size);
            victims.push(CacheDeleteCandidate { id });
        }
        if !victims.is_empty() {
            self.remove_records(conn, &victims).await?;
        }
        Ok(())
    }

    async fn cache_usage(&self, conn: &Connection) -> Result<(usize, usize)> {
        let mut rows = query_cached(
            conn,
            "SELECT COUNT(*), COALESCE(SUM(body_size), 0)
                 FROM worker_cache_entries",
            (),
        )
        .await
        .map_err(cache_error)?;
        if let Some(row) = rows.next().await.map_err(cache_error)? {
            let count = row.get::<i64>(0).map_err(cache_error)?.max(0) as usize;
            let bytes = row.get::<i64>(1).map_err(cache_error)?.max(0) as usize;
            return Ok((count, bytes));
        }
        Ok((0, 0))
    }

    async fn remove_records(
        &self,
        conn: &Connection,
        records: &[CacheDeleteCandidate],
    ) -> Result<()> {
        for record in records {
            self.hot_cache.invalidate_ids([record.id.as_str()]);
            let changed = retry_busy(
                || {
                    execute_cached(
                        conn,
                        "DELETE FROM worker_cache_entries WHERE id = ?1",
                        (record.id.as_str(),),
                    )
                },
                is_retryable_turso_error,
            )
            .await
            .map_err(cache_error_after_retry)?;
            if changed > 0 {
                self.mutation_epoch.fetch_add(1, Ordering::AcqRel);
            }
        }
        Ok(())
    }

    async fn connect(&self) -> Result<CacheConnection> {
        let pooled = self.db.ensure_database().await?;
        let conn = pooled
            .idle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pop();
        let conn = match conn {
            Some(conn) => conn,
            None => {
                let conn = pooled.database.connect().map_err(cache_error)?;
                configure_cache_connection(&conn).await?;
                conn
            }
        };
        Ok(CacheConnection {
            conn: Some(conn),
            idle: Arc::clone(&pooled.idle),
        })
    }

    fn next_access_seq(&self) -> i64 {
        self.access_seq
            .fetch_add(1, Ordering::Relaxed)
            .min(i64::MAX as u64) as i64
    }

    pub async fn checkpoint(&self) -> Result<()> {
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(pooled) = self.db.database.get() {
            return checkpoint_database(&pooled.database)
                .await
                .map_err(cache_error);
        }
        let database = Builder::new_local(self.db.path.to_string_lossy().as_ref())
            .build()
            .await
            .map_err(cache_error)?;
        checkpoint_database(&database).await.map_err(cache_error)
    }

    pub async fn health_check(&self) -> Result<()> {
        if !self.db.exists_on_disk.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(pooled) = self.db.database.get() {
            return health_check_cache_database(&pooled.database).await;
        }
        let database = Builder::new_local(self.db.path.to_string_lossy().as_ref())
            .build()
            .await
            .map_err(cache_error)?;
        health_check_cache_database(&database).await
    }
}

async fn health_check_cache_database(database: &Database) -> Result<()> {
    health_check_database(database).await.map_err(cache_error)?;
    let conn = database.connect().map_err(cache_error)?;
    configure_cache_connection(&conn).await?;
    let version = storage_schema_version(&conn, "cache")
        .await
        .map_err(cache_error)?;
    if version != CACHE_SCHEMA_VERSION {
        return Err(PlatformError::runtime(format!(
            "cache error: schema version {version} is not ready; expected {CACHE_SCHEMA_VERSION}"
        )));
    }
    Ok(())
}

fn row_to_record(row: &turso::Row) -> Result<CacheRecord> {
    Ok(CacheRecord {
        id: row.get::<String>(0).map_err(cache_error)?,
        vary_headers_json: row.get::<String>(1).map_err(cache_error)?,
        vary_values_json: row.get::<String>(2).map_err(cache_error)?,
        status: row.get::<i64>(3).map_err(cache_error)?,
        headers_json: row.get::<String>(4).map_err(cache_error)?,
        body: row.get::<Vec<u8>>(5).map_err(cache_error)?,
        expires_at_ms: row.get::<i64>(6).map_err(cache_error)?,
    })
}

fn normalize_cache_method_ref(method: &str) -> Option<&'static str> {
    let method = method.trim();
    if method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD") {
        Some("GET")
    } else {
        None
    }
}

fn normalize_cache_method(method: &str) -> Option<String> {
    normalize_cache_method_ref(method).map(str::to_string)
}

fn normalize_cache_name_ref(value: &str) -> &str {
    let normalized = value.trim();
    if normalized.is_empty() {
        "default"
    } else {
        normalized
    }
}

fn normalize_cache_name(value: &str) -> String {
    normalize_cache_name_ref(value).to_string()
}

fn to_header_map(headers: &[(String, String)]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for (name, value) in headers {
        let normalized = name.trim().to_ascii_lowercase();
        if normalized.is_empty() {
            continue;
        }
        let trimmed = value.trim();
        map.entry(normalized)
            .and_modify(|existing: &mut String| {
                if !existing.is_empty() {
                    existing.push_str(", ");
                }
                existing.push_str(trimmed);
            })
            .or_insert_with(|| trimmed.to_string());
    }
    map
}

fn header_value<'a>(headers: &'a HashMap<String, String>, name: &str) -> &'a str {
    headers
        .get(&name.trim().to_ascii_lowercase())
        .map(|value| value.as_str())
        .unwrap_or("")
}

fn parse_cache_control(value: &str) -> CacheControl {
    let mut control = CacheControl::default();
    for raw_directive in value.split(',') {
        let directive = raw_directive.trim().to_ascii_lowercase();
        if directive.is_empty() {
            continue;
        }

        match directive.as_str() {
            "no-store" => {
                control.no_store = true;
                continue;
            }
            "no-cache" => {
                control.no_cache = true;
                continue;
            }
            "private" => {
                control.private = true;
                continue;
            }
            _ => {}
        }

        if let Some(value) = directive.strip_prefix("s-maxage=") {
            control.s_maxage = parse_u64_token(value);
            continue;
        }
        if let Some(value) = directive.strip_prefix("max-age=") {
            control.max_age = parse_u64_token(value);
            continue;
        }
        if let Some(value) = directive.strip_prefix("stale-while-revalidate=") {
            control.stale_while_revalidate = parse_u64_token(value);
            continue;
        }
        if let Some(value) = directive.strip_prefix("stale-if-error=") {
            control.stale_if_error = parse_u64_token(value);
        }
    }

    control
}

fn parse_u64_token(value: &str) -> Option<u64> {
    value.trim().trim_matches('"').parse::<u64>().ok()
}

fn stale_deadline_ms(expires_at_ms: i64, stale_seconds: u64) -> i64 {
    let capped_seconds = stale_seconds.min((i64::MAX / 1000) as u64);
    expires_at_ms.saturating_add((capped_seconds as i64).saturating_mul(1000))
}

fn max_stale_deadline_ms(expires_at_ms: i64, control: &CacheControl) -> i64 {
    stale_deadline_ms(
        expires_at_ms,
        control
            .stale_while_revalidate
            .unwrap_or(0)
            .max(control.stale_if_error.unwrap_or(0)),
    )
}

fn parse_vary_headers(response_headers: &[(String, String)]) -> Option<Vec<String>> {
    let mut seen = HashSet::new();
    let mut vary = Vec::new();
    for (name, value) in response_headers {
        if !name.eq_ignore_ascii_case("vary") {
            continue;
        }
        for token in value.split(',') {
            let normalized = token.trim().to_ascii_lowercase();
            if normalized.is_empty() {
                continue;
            }
            if normalized == "*" {
                return None;
            }
            if seen.insert(normalized.clone()) {
                vary.push(normalized);
            }
        }
    }
    Some(vary)
}

fn derive_vary_values(
    vary_headers: &[String],
    request_headers: &HashMap<String, String>,
) -> Vec<String> {
    vary_headers
        .iter()
        .map(|name| header_value(request_headers, name).to_string())
        .collect()
}

fn vary_values_match(
    vary_headers: &[String],
    vary_values: &[String],
    request_headers: &HashMap<String, String>,
) -> bool {
    vary_headers.len() == vary_values.len()
        && vary_headers
            .iter()
            .zip(vary_values)
            .all(|(name, value)| header_value(request_headers, name) == value)
}

fn choose_ttl(control: CacheControl, fallback: Duration) -> Duration {
    let secs = control
        .s_maxage
        .or(control.max_age)
        .unwrap_or(fallback.as_secs());
    Duration::from_secs(secs)
        .min(MAX_TTL)
        .max(Duration::from_secs(0))
}

fn estimate_entry_size(
    cache_name: &str,
    method: &str,
    url: &str,
    response: &CacheResponse,
    vary_values: &[String],
) -> usize {
    let headers_bytes = response
        .headers
        .iter()
        .map(|(name, value)| name.len() + value.len())
        .sum::<usize>();
    let vary_bytes = vary_values.iter().map(String::len).sum::<usize>();
    cache_name.len() + method.len() + url.len() + headers_bytes + vary_bytes + response.body.len()
}

fn hot_entry_size(
    id: &str,
    base_key: &CacheBaseKey,
    vary_headers: &[String],
    vary_values: &[String],
    response: &CacheResponse,
) -> usize {
    let headers_bytes = response
        .headers
        .iter()
        .map(|(name, value)| name.len().saturating_add(value.len()))
        .sum::<usize>();
    id.len()
        .saturating_add(base_key.cache_name.len())
        .saturating_add(base_key.method.len())
        .saturating_add(base_key.url.len())
        .saturating_add(vary_headers.iter().map(String::len).sum::<usize>())
        .saturating_add(vary_values.iter().map(String::len).sum::<usize>())
        .saturating_add(headers_bytes)
        .saturating_add(response.body.len())
}

async fn configure_cache_connection(conn: &Connection) -> Result<()> {
    configure_turso_connection(conn, cache_error)?;
    conn.pragma_update("synchronous", "'NORMAL'")
        .await
        .map_err(cache_error)?;
    Ok(())
}

async fn ensure_cache_indexes(conn: &Connection) -> Result<()> {
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_cache_variant
         ON worker_cache_entries(cache_name, method, url, vary_headers_json, vary_values_json)",
        (),
    )
    .await
    .map_err(cache_error)?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_worker_cache_lookup
         ON worker_cache_entries(cache_name, method, url)",
        (),
    )
    .await
    .map_err(cache_error)?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_worker_cache_expiry
         ON worker_cache_entries(expires_at_ms)",
        (),
    )
    .await
    .map_err(cache_error)?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_worker_cache_lru
         ON worker_cache_entries(last_access_seq, updated_at_ms)",
        (),
    )
    .await
    .map_err(cache_error)?;
    Ok(())
}

async fn initialize_cache_schema(database: &Database) -> Result<()> {
    let conn = database.connect().map_err(cache_error)?;
    configure_cache_connection(&conn).await?;
    let mut tables = conn
        .query(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
            (),
        )
        .await
        .map_err(cache_error)?;
    let mut names = HashSet::new();
    while let Some(row) = tables.next().await.map_err(cache_error)? {
        names.insert(row.get::<String>(0).map_err(cache_error)?);
    }
    drop(tables);
    if !names.is_empty() {
        if !names.contains("dd_storage_schema_migrations") {
            return Err(cache_error(
                "unrecognized cache format; remove this rebuildable cache database",
            ));
        }
        let version = storage_schema_version(&conn, "cache")
            .await
            .map_err(cache_error)?;
        if version != CACHE_SCHEMA_VERSION {
            return Err(cache_error(format!(
                "cache schema version {version}, expected {CACHE_SCHEMA_VERSION}; remove this rebuildable cache database"
            )));
        }
        return Ok(());
    }
    conn.execute(CREATE_CACHE_TABLE_SQL, ())
        .await
        .map_err(cache_error)?;
    ensure_cache_indexes(&conn).await?;
    ensure_storage_migration_table(&conn)
        .await
        .map_err(cache_error)?;
    record_cache_schema_version(&conn).await
}

async fn record_cache_schema_version(conn: &Connection) -> Result<()> {
    record_storage_schema_version(conn, "cache", CACHE_SCHEMA_VERSION, epoch_ms_i64()?)
        .await
        .map_err(cache_error)?;
    Ok(())
}

fn epoch_ms_i64() -> Result<i64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| PlatformError::internal(format!("system clock error: {error}")))?;
    Ok(duration.as_millis() as i64)
}

fn cache_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::runtime(format!("cache error: {error}"))
}

fn cache_error_after_retry(error: turso::Error) -> PlatformError {
    if is_retryable_turso_error(&error) {
        PlatformError::storage_unavailable(format!("cache error: {error}"))
    } else {
        cache_error(error)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CacheBaseKey, CacheConfig, CacheLookup, CacheRequest, CacheResponse, CacheStore,
        HOT_CACHE_MAX_BYTES, HOT_CACHE_MAX_ENTRIES, HotCache, HotCacheEntry,
    };
    use bytes::Bytes;
    use common::Result;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Barrier;
    use turso::Builder;
    use uuid::Uuid;

    async fn test_store(config: CacheConfig) -> CacheStore {
        let blob_dir = format!("/tmp/dd-cache-blob-test-{}", Uuid::new_v4());
        test_store_with_blob_dir(config, &blob_dir).await
    }

    async fn test_store_with_blob_dir(config: CacheConfig, blob_dir: &str) -> CacheStore {
        let database_path = format!("/tmp/dd-cache-test-{}.db", Uuid::new_v4());
        test_store_at_path(config, &database_path, blob_dir).await
    }

    async fn test_store_at_path(
        config: CacheConfig,
        database_path: &str,
        blob_dir: &str,
    ) -> CacheStore {
        let _ = blob_dir;
        CacheStore::open(database_path, config)
            .await
            .expect("cache store")
    }

    async fn persisted_access_seq(store: &CacheStore, url: &str) -> i64 {
        let conn = store.connect().await.expect("cache connection");
        let mut rows = conn
            .query(
                "SELECT last_access_seq FROM worker_cache_entries WHERE url = ?1",
                (url,),
            )
            .await
            .expect("query cache recency");
        rows.next()
            .await
            .expect("read cache recency")
            .expect("cache entry")
            .get::<i64>(0)
            .expect("last access sequence")
    }

    fn request(path: &str) -> CacheRequest {
        CacheRequest {
            cache_name: "default".to_string(),
            method: "GET".to_string(),
            url: format!("http://worker{path}"),
            headers: Vec::new(),
            bypass_stale: false,
        }
    }

    fn response(body: &str) -> CacheResponse {
        CacheResponse {
            status: 200,
            headers: vec![("cache-control".to_string(), "max-age=60".to_string())],
            body: Bytes::copy_from_slice(body.as_bytes()),
        }
    }

    #[test]
    fn hot_cache_enforces_entry_and_byte_bounds() {
        fn hot_entry(id: usize) -> HotCacheEntry {
            HotCacheEntry::new(
                id.to_string(),
                CacheBaseKey::new(
                    "default".into(),
                    "GET".into(),
                    format!("http://worker/{id}"),
                ),
                Vec::new(),
                Vec::new(),
                CacheResponse {
                    status: 200,
                    headers: Vec::new(),
                    body: Bytes::from(vec![id as u8]),
                },
                i64::MAX,
            )
        }

        let cache = HotCache::new(&CacheConfig {
            max_entries: HOT_CACHE_MAX_ENTRIES,
            max_bytes: HOT_CACHE_MAX_BYTES,
            default_ttl: Duration::from_secs(60),
        });
        for id in 0..=HOT_CACHE_MAX_ENTRIES {
            cache.insert(hot_entry(id));
        }
        assert_eq!(
            cache
                .total_entries
                .load(std::sync::atomic::Ordering::Relaxed),
            HOT_CACHE_MAX_ENTRIES
        );
        assert!(
            cache
                .shards
                .iter()
                .all(|s| !s.read().unwrap().entries.contains_key("0"))
        );
        assert!(
            cache.total_bytes.load(std::sync::atomic::Ordering::Relaxed) <= HOT_CACHE_MAX_BYTES
        );

        let mut oversized = hot_entry(HOT_CACHE_MAX_ENTRIES + 1);
        oversized.size_bytes = HOT_CACHE_MAX_BYTES + 1;
        let oversized_id = oversized.id.clone();
        cache.insert(oversized);
        assert!(
            cache
                .shards
                .iter()
                .all(|s| !s.read().unwrap().entries.contains_key(&oversized_id))
        );
        assert_eq!(
            cache
                .total_entries
                .load(std::sync::atomic::Ordering::Relaxed),
            HOT_CACHE_MAX_ENTRIES
        );
    }

    #[tokio::test]
    async fn put_then_get_hits() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(5),
        })
        .await;
        let req = request("/x");
        assert!(store.put(&req, response("one")).await?);
        let hit = store.get(&req).await?;
        match hit {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"one"),
            other => panic!("expected fresh hit, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test]
    async fn head_responses_cannot_replace_or_create_get_entries() -> Result<()> {
        let store = test_store(CacheConfig::default()).await;
        let get = request("/head");
        let mut head = get.clone();
        head.method = "HEAD".into();
        assert!(!store.put(&head, response("")).await?);
        assert!(matches!(store.get(&get).await?, CacheLookup::Miss));
        assert!(store.put(&get, response("get body")).await?);
        assert!(!store.put(&head, response("")).await?);
        for request in [&get, &head] {
            let CacheLookup::Fresh(response) = store.get(request).await? else {
                panic!("GET and HEAD lookups must share the stored GET response");
            };
            assert_eq!(response.body.as_ref(), b"get body");
        }
        Ok(())
    }

    #[tokio::test]
    async fn repeated_hot_hits_share_response_body_storage() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(5),
        })
        .await;
        let req = request("/shared-body");
        assert!(store.put(&req, response("shared")).await?);

        let CacheLookup::Fresh(first) = store.get(&req).await? else {
            panic!("first cache lookup should be fresh");
        };
        let CacheLookup::Fresh(second) = store.get(&req).await? else {
            panic!("second cache lookup should be fresh");
        };

        assert_eq!(first.body.as_ptr(), second.body.as_ptr());
        Ok(())
    }

    #[tokio::test]
    async fn hot_hits_keep_recency_in_memory() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/coalesced-recency");
        assert!(store.put(&req, response("hot")).await?);
        let before = persisted_access_seq(&store, &req.url).await;

        for _ in 0..32 {
            assert!(matches!(store.get(&req).await?, CacheLookup::Fresh(_)));
        }
        assert_eq!(persisted_access_seq(&store, &req.url).await, before);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(persisted_access_seq(&store, &req.url).await, before);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn completed_delete_cannot_be_overwritten_by_inflight_disk_read() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/delete-read-race");
        assert!(store.put(&req, response("old")).await?);
        store.hot_cache.invalidate_base(&CacheBaseKey::new(
            "default".into(),
            "GET".into(),
            req.url.clone(),
        ));

        let (reached, resume) = store.test_hooks.install_before_hot_insert();
        let get_store = store.clone();
        let get_request = req.clone();
        let get = tokio::spawn(async move { get_store.get(&get_request).await });
        reached.await.expect("disk read should reach hot insert");

        let delete_store = store.clone();
        let delete_request = req.clone();
        let delete = tokio::spawn(async move { delete_store.delete(&delete_request).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !delete.is_finished(),
            "delete must wait for the disk-read insertion boundary"
        );

        resume.notify_one();
        assert!(matches!(
            get.await.expect("get task")?,
            CacheLookup::Fresh(_)
        ));
        assert!(delete.await.expect("delete task")?);
        assert!(matches!(store.get(&req).await?, CacheLookup::Miss));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_disk_cleanup_cannot_delete_concurrent_refresh() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/cleanup-refresh-race");
        assert!(store.put(&req, response("old")).await?);
        store.hot_cache.invalidate_base(&CacheBaseKey::new(
            "default".into(),
            "GET".into(),
            req.url.clone(),
        ));
        let conn = store.connect().await?;
        conn.execute(
            "UPDATE worker_cache_entries SET expires_at_ms = 0 WHERE url = ?1",
            (req.url.as_str(),),
        )
        .await
        .expect("expire cache row");

        let (reached, resume) = store.test_hooks.install_after_disk_read();
        let get_store = store.clone();
        let get_request = req.clone();
        let stale_get = tokio::spawn(async move { get_store.get(&get_request).await });
        reached.await.expect("stale disk read should pause");

        assert!(store.put(&req, response("fresh")).await?);
        resume.notify_one();
        assert!(matches!(
            stale_get.await.expect("stale get task")?,
            CacheLookup::Miss
        ));
        match store.get(&req).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"fresh"),
            other => panic!("expected refreshed cache row, got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn restart_initializes_access_sequence_from_persisted_max() -> Result<()> {
        let database_path = format!("/tmp/dd-cache-restart-test-{}.db", Uuid::new_v4());
        let blob_dir = format!("/tmp/dd-cache-restart-blob-test-{}", Uuid::new_v4());
        let config = CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        };
        let first = test_store_at_path(config.clone(), &database_path, &blob_dir).await;
        let first_request = request("/before-restart");
        assert!(first.put(&first_request, response("first")).await?);
        assert!(matches!(
            first.get(&first_request).await?,
            CacheLookup::Fresh(_)
        ));
        let persisted_max = persisted_access_seq(&first, &first_request.url).await;
        drop(first);

        let restarted = test_store_at_path(config, &database_path, &blob_dir).await;
        assert_eq!(
            restarted
                .access_seq
                .load(std::sync::atomic::Ordering::Acquire),
            persisted_max as u64 + 1
        );
        let second_request = request("/after-restart");
        assert!(restarted.put(&second_request, response("second")).await?);
        assert!(persisted_access_seq(&restarted, &second_request.url).await > persisted_max);
        Ok(())
    }

    #[tokio::test]
    async fn vary_header_selects_variant() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(5),
        })
        .await;
        let mut req_a = request("/vary");
        req_a
            .headers
            .push(("accept-language".to_string(), "en".to_string()));
        let mut req_b = request("/vary");
        req_b
            .headers
            .push(("accept-language".to_string(), "fr".to_string()));

        let mut res_a = response("hello");
        res_a
            .headers
            .push(("vary".to_string(), "accept-language".to_string()));
        let mut res_b = response("salut");
        res_b
            .headers
            .push(("vary".to_string(), "accept-language".to_string()));

        assert!(store.put(&req_a, res_a).await?);
        assert!(store.put(&req_b, res_b).await?);
        match store.get(&req_a).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"hello"),
            other => panic!("expected fresh en hit, got {:?}", other),
        }
        match store.get(&req_b).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"salut"),
            other => panic!("expected fresh fr hit, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test]
    async fn lru_eviction_respects_size_limits() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 2,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req_a = request("/a");
        let req_b = request("/b");
        let req_c = request("/c");

        assert!(store.put(&req_a, response("a")).await?);
        assert!(store.put(&req_b, response("b")).await?);
        let _ = store.get(&req_b).await?;
        assert!(store.put(&req_c, response("c")).await?);

        assert!(matches!(store.get(&req_a).await?, CacheLookup::Miss));
        match store.get(&req_b).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"b"),
            other => panic!("expected fresh b hit, got {:?}", other),
        }
        match store.get(&req_c).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"c"),
            other => panic!("expected fresh c hit, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test]
    async fn cache_hit_refreshes_lru_recency() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 2,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req_a = request("/lru-a");
        let req_b = request("/lru-b");
        let req_c = request("/lru-c");

        assert!(store.put(&req_a, response("a")).await?);
        assert!(store.put(&req_b, response("b")).await?);
        match store.get(&req_a).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"a"),
            other => panic!("expected fresh a hit, got {:?}", other),
        }
        assert!(store.put(&req_c, response("c")).await?);

        assert!(matches!(store.get(&req_b).await?, CacheLookup::Miss));
        match store.get(&req_a).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"a"),
            other => panic!("expected fresh a hit after eviction, got {:?}", other),
        }
        match store.get(&req_c).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"c"),
            other => panic!("expected fresh c hit, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test]
    async fn large_body_uses_database_blob_storage() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/blob");
        let body = "x".repeat(1024);
        let cached_response = CacheResponse {
            status: 200,
            headers: vec![("cache-control".to_string(), "max-age=60".to_string())],
            body: Bytes::copy_from_slice(body.as_bytes()),
        };

        assert!(store.put(&req, cached_response).await?);
        match store.get(&req).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.len(), 1024),
            other => panic!("expected BLOB fresh hit, got {:?}", other),
        }
        let conn = store.connect().await?;
        let mut rows = conn
            .query(
                "SELECT length(body_blob) FROM worker_cache_entries WHERE url = ?1",
                (req.url.as_str(),),
            )
            .await
            .map_err(super::cache_error)?;
        let row = rows
            .next()
            .await
            .map_err(super::cache_error)?
            .expect("cache row");
        assert_eq!(row.get::<i64>(0).map_err(super::cache_error)?, 1024);
        Ok(())
    }

    #[tokio::test]
    async fn put_overwrites_existing_variant_without_unique_conflict() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/overwrite");

        assert!(store.put(&req, response("one")).await?);
        assert!(store.put(&req, response("two")).await?);

        match store.get(&req).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"two"),
            other => panic!("expected overwritten cache entry, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_puts_same_variant_are_normal_overwrites() -> Result<()> {
        let blob_dir = format!("/tmp/dd-cache-blob-test-{}", Uuid::new_v4());
        let store = test_store_with_blob_dir(
            CacheConfig {
                max_entries: 8,
                max_bytes: 1024 * 1024,
                default_ttl: Duration::from_secs(60),
            },
            &blob_dir,
        )
        .await;
        let req = request("/concurrent-overwrite");
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();

        for index in 0..16 {
            let store = store.clone();
            let req = req.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                store.put(&req, response(&format!("body-{index}"))).await
            }));
        }

        for handle in handles {
            assert!(handle.await.expect("put task should join")?);
        }

        match store.get(&req).await? {
            CacheLookup::Fresh(value) => {
                let body =
                    String::from_utf8(value.body.to_vec()).expect("cache body should be utf8");
                assert!(body.starts_with("body-"));
            }
            other => panic!("expected fresh concurrent overwrite hit, got {:?}", other),
        }
        assert!(!std::path::Path::new(&blob_dir).exists());
        Ok(())
    }

    #[tokio::test]
    async fn future_cache_schema_version_is_rejected_without_mutating_data() -> Result<()> {
        let database_path = format!("/tmp/dd-cache-future-test-{}.db", Uuid::new_v4());
        let blob_dir = format!("/tmp/dd-cache-future-blobs-{}", Uuid::new_v4());
        let store = test_store_at_path(
            CacheConfig::default(),
            database_path.as_str(),
            blob_dir.as_str(),
        )
        .await;
        assert!(
            store
                .put(&request("/future"), response("future-guard"))
                .await?
        );
        drop(store);

        let database = Builder::new_local(&database_path)
            .build()
            .await
            .map_err(super::cache_error)?;
        let conn = database.connect().map_err(super::cache_error)?;
        conn.execute(
            "INSERT INTO dd_storage_schema_migrations (component, version, applied_at_ms)
             VALUES ('cache', ?1, 1)",
            (super::CACHE_SCHEMA_VERSION + 1,),
        )
        .await
        .map_err(super::cache_error)?;
        drop(conn);
        drop(database);

        let error = match CacheStore::open(&database_path, CacheConfig::default()).await {
            Ok(_) => panic!("future cache schema must fail startup"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("cache schema version"));

        let database = Builder::new_local(&database_path)
            .build()
            .await
            .map_err(super::cache_error)?;
        let conn = database.connect().map_err(super::cache_error)?;
        let mut rows = conn
            .query(
                "SELECT body_blob FROM worker_cache_entries WHERE url = 'http://worker/future'",
                (),
            )
            .await
            .map_err(super::cache_error)?;
        assert_eq!(
            rows.next()
                .await
                .map_err(super::cache_error)?
                .expect("preserved cache row")
                .get::<Vec<u8>>(0)
                .map_err(super::cache_error)?,
            b"future-guard"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cache_connections_use_normal_synchronous_durability() -> Result<()> {
        let store = test_store(CacheConfig::default()).await;
        let conn = store.connect().await?;
        let mut rows = conn
            .query("PRAGMA synchronous", ())
            .await
            .map_err(super::cache_error)?;
        let row = rows
            .next()
            .await
            .map_err(super::cache_error)?
            .expect("synchronous row");
        assert_eq!(row.get::<i64>(0).map_err(super::cache_error)?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn delete_removes_recently_overwritten_variant() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/delete");

        assert!(store.put(&req, response("temp")).await?);
        assert!(store.put(&req, response("temp-2")).await?);
        assert!(store.delete(&req).await?);
        assert!(matches!(store.get(&req).await?, CacheLookup::Miss));
        Ok(())
    }

    #[tokio::test]
    async fn stale_while_revalidate_lookup_serves_stale() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/swr");
        let cached_response = CacheResponse {
            status: 200,
            headers: vec![(
                "cache-control".to_string(),
                "max-age=1, stale-while-revalidate=30".to_string(),
            )],
            body: Bytes::from_static(b"stale"),
        };

        assert!(store.put(&req, cached_response).await?);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(matches!(
            store.get(&req).await?,
            CacheLookup::StaleWhileRevalidate(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn swr_entry_survives_unrelated_put_after_expiry() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/swr-cleanup");
        let cached_response = CacheResponse {
            status: 200,
            headers: vec![(
                "cache-control".to_string(),
                "max-age=1, stale-while-revalidate=30".to_string(),
            )],
            body: Bytes::from_static(b"stale"),
        };

        assert!(store.put(&req, cached_response).await?);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            store
                .put(&request("/unrelated-swr"), response("fresh"))
                .await?
        );
        assert!(matches!(
            store.get(&req).await?,
            CacheLookup::StaleWhileRevalidate(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn stale_if_error_lookup_serves_stale() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/sie");
        let cached_response = CacheResponse {
            status: 200,
            headers: vec![(
                "cache-control".to_string(),
                "max-age=1, stale-if-error=30".to_string(),
            )],
            body: Bytes::from_static(b"stale"),
        };

        assert!(store.put(&req, cached_response).await?);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(matches!(
            store.get(&req).await?,
            CacheLookup::StaleIfError(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn sie_entry_survives_unrelated_put_after_expiry() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/sie-cleanup");
        let cached_response = CacheResponse {
            status: 200,
            headers: vec![(
                "cache-control".to_string(),
                "max-age=1, stale-if-error=30".to_string(),
            )],
            body: Bytes::from_static(b"stale"),
        };

        assert!(store.put(&req, cached_response).await?);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            store
                .put(&request("/unrelated-sie"), response("fresh"))
                .await?
        );
        assert!(matches!(
            store.get(&req).await?,
            CacheLookup::StaleIfError(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn bypass_stale_skips_stale_windows() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let mut req = request("/bypass");
        let response = CacheResponse {
            status: 200,
            headers: vec![(
                "cache-control".to_string(),
                "max-age=1, stale-while-revalidate=30, stale-if-error=30".to_string(),
            )],
            body: Bytes::from_static(b"stale"),
        };

        assert!(store.put(&req, response).await?);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        req.bypass_stale = true;
        assert!(matches!(store.get(&req).await?, CacheLookup::Miss));
        Ok(())
    }

    #[tokio::test]
    async fn put_same_variant_replaces_previous_entry() -> Result<()> {
        let store = test_store(CacheConfig {
            max_entries: 8,
            max_bytes: 1024 * 1024,
            default_ttl: Duration::from_secs(60),
        })
        .await;
        let req = request("/replace");

        assert!(store.put(&req, response("first")).await?);
        assert!(store.put(&req, response("second")).await?);

        match store.get(&req).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"second"),
            other => panic!("expected fresh second value, got {:?}", other),
        }
        assert!(store.delete(&req).await?);
        assert!(matches!(store.get(&req).await?, CacheLookup::Miss));

        Ok(())
    }

    #[tokio::test]
    async fn lazy_cache_skips_database_open_until_first_write_and_across_idle_restart() -> Result<()>
    {
        let root = std::env::temp_dir().join(format!("dd-cache-lazy-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).map_err(super::cache_error)?;
        let db_path = root.join("cache.db");

        let store = CacheStore::open(&db_path, CacheConfig::default()).await?;
        assert!(!store.is_database_open());
        assert!(!db_path.exists());

        let req = request("/lazy");
        assert!(matches!(store.get(&req).await?, CacheLookup::Miss));
        assert!(!store.delete(&req).await?);
        store.checkpoint().await?;
        store.health_check().await?;
        assert!(!store.is_database_open());
        assert!(!db_path.exists());

        assert!(store.put(&req, response("cached")).await?);
        assert!(store.is_database_open());
        assert!(db_path.exists());
        drop(store);

        let reopened = CacheStore::open(&db_path, CacheConfig::default()).await?;
        assert!(!reopened.is_database_open());
        reopened.health_check().await?;
        reopened.checkpoint().await?;
        assert!(!reopened.is_database_open());
        match reopened.get(&req).await? {
            CacheLookup::Fresh(value) => assert_eq!(value.body.as_ref(), b"cached"),
            other => panic!("expected fresh value after reopen, got {:?}", other),
        }
        assert!(reopened.is_database_open());
        drop(reopened);
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    }
}
