use bytes::Bytes;
use common::{PlatformError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::any::Any;
use std::borrow::Borrow;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Instant;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use turso::{Builder, Connection, Database};

use crate::kv::{KvValue, KvWriteCommit, ShardedKvCache};
use crate::memory::{
    DEFAULT_OUTBOX_CLAIM_BYTE_LIMIT, MemoryBatchApplyResult, MemoryCommit, MemorySnapshot,
    MemorySnapshotChange, MemorySnapshotKey, OutboxClaimBudget, SnapshotCache,
};
use crate::turso_util::{
    CACHE_SHARDS, cache_shard_2, configure_turso_connection, drive_local, execute_cached,
    is_retryable_turso_error, query_cached, retry_busy,
};

pub const STATE_SHARDS: usize = 4;
const QUEUE_COMMANDS: usize = 4096;
const QUEUE_BYTES: usize = 16 * 1024 * 1024;
const ENTITY_PIPELINE_CACHE_PER_SHARD: usize = 128;
pub(crate) const MANIFEST: &str = "state-layout.json";
pub(crate) const COMPLETE: &str = "state-complete";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageSyncMode {
    #[default]
    Full,
    Normal,
}

impl StorageSyncMode {
    fn from_env() -> Self {
        match std::env::var("DD_STORAGE_SYNC")
            .ok()
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("normal") => Self::Normal,
            _ => Self::Full,
        }
    }

    fn pragma_sql(self) -> &'static str {
        match self {
            Self::Full => "PRAGMA synchronous = FULL",
            Self::Normal => "PRAGMA synchronous = NORMAL",
        }
    }
}

trait EntityKeyLookup {
    fn parts(&self) -> (&str, &str);
}

impl PartialEq for dyn EntityKeyLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn EntityKeyLookup + '_ {}

impl Hash for dyn EntityKeyLookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl EntityKeyLookup for (String, String) {
    fn parts(&self) -> (&str, &str) {
        (&self.0, &self.1)
    }
}

impl<'a> Borrow<dyn EntityKeyLookup + 'a> for (String, String) {
    fn borrow(&self) -> &(dyn EntityKeyLookup + 'a) {
        self
    }
}

struct EntityKeyRef<'a>(&'a str, &'a str);

impl EntityKeyLookup for EntityKeyRef<'_> {
    fn parts(&self) -> (&str, &str) {
        (self.0, self.1)
    }
}

const CALLBACK_LOCK_MAX_STEALS: usize = 16;

/// Unheld-wake mutual exclusion lock for short (~5 us) `Memory.atomic` callbacks.
/// Unlike `tokio::sync::Mutex`, releasing the lock clears ownership immediately
/// before waking a sleeping waiter, avoiding ~100 us lock-holder preemption across
/// isolate OS threads while bounding fast-path steals to prevent starvation.
struct CallbackLock {
    locked: AtomicBool,
    waiters: AtomicUsize,
    steals: AtomicUsize,
    notify: Notify,
}

struct CallbackLockGuard {
    lock: Arc<CallbackLock>,
}

impl Drop for CallbackLockGuard {
    fn drop(&mut self) {
        self.lock.locked.store(false, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.lock.waiters.load(Ordering::SeqCst) > 0 {
            self.lock.notify.notify_one();
        }
    }
}

impl CallbackLock {
    fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
            waiters: AtomicUsize::new(0),
            steals: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    fn try_lock(self: &Arc<Self>) -> Option<CallbackLockGuard> {
        let has_waiters = self.waiters.load(Ordering::Acquire) > 0;
        if has_waiters && self.steals.load(Ordering::Relaxed) >= CALLBACK_LOCK_MAX_STEALS {
            return None;
        }
        if self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            if has_waiters {
                self.steals.fetch_add(1, Ordering::Relaxed);
            }
            return Some(CallbackLockGuard {
                lock: Arc::clone(self),
            });
        }
        None
    }

    async fn lock(self: &Arc<Self>) -> CallbackLockGuard {
        if self.waiters.load(Ordering::Acquire) == 0
            && self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            return CallbackLockGuard {
                lock: Arc::clone(self),
            };
        }
        struct WaiterGuard<'a>(&'a CallbackLock);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                let prev = self.0.waiters.fetch_sub(1, Ordering::SeqCst);
                if prev > 1 && !self.0.locked.load(Ordering::SeqCst) {
                    self.0.notify.notify_one();
                }
            }
        }
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiter = WaiterGuard(self);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                self.steals.store(0, Ordering::Relaxed);
                return CallbackLockGuard {
                    lock: Arc::clone(self),
                };
            }
            notified.await;
        }
    }
}

pub(crate) struct EntityPipeline {
    callback_lock: Arc<CallbackLock>,
    state: Mutex<EntityPipelineState>,
    drained: Arc<Notify>,
    committed_seq_tx: watch::Sender<u64>,
}

struct EntityPipelineState {
    speculative: Option<Arc<MemorySnapshot>>,
    inflight_count: usize,
    queued_seq: u64,
    committed_seq: u64,
    chain_epoch: u64,
    failed_epoch: Option<u64>,
}

impl EntityPipeline {
    fn new() -> Self {
        let (committed_seq_tx, _) = watch::channel(0u64);
        Self {
            callback_lock: Arc::new(CallbackLock::new()),
            state: Mutex::new(EntityPipelineState {
                speculative: None,
                inflight_count: 0,
                queued_seq: 0,
                committed_seq: 0,
                chain_epoch: 0,
                failed_epoch: None,
            }),
            drained: Arc::new(Notify::new()),
            committed_seq_tx,
        }
    }

    fn is_idle(&self) -> bool {
        self.state
            .lock()
            .expect("entity pipeline lock poisoned")
            .inflight_count
            == 0
    }

    pub(crate) fn is_chain_failed(&self, chain_epoch: u64) -> bool {
        self.state
            .lock()
            .expect("entity pipeline lock poisoned")
            .failed_epoch
            == Some(chain_epoch)
    }

    fn finish_committed(&self, seq: u64) {
        let notify_drained = {
            let mut st = self.state.lock().expect("entity pipeline lock poisoned");
            st.inflight_count = st.inflight_count.saturating_sub(1);
            if seq > st.committed_seq {
                st.committed_seq = seq;
            }
            let drained = st.inflight_count == 0;
            if drained {
                st.speculative = None;
                if st.failed_epoch.is_some() {
                    st.failed_epoch = None;
                    st.chain_epoch = st.chain_epoch.wrapping_add(1);
                }
            }
            let _ = self.committed_seq_tx.send(st.committed_seq);
            drained
        };
        if notify_drained {
            self.drained.notify_waiters();
        }
    }

    fn mark_failed(&self, chain_epoch: u64, seq: u64) {
        let notify_drained = {
            let mut st = self.state.lock().expect("entity pipeline lock poisoned");
            st.failed_epoch = Some(chain_epoch);
            st.speculative = None;
            st.inflight_count = st.inflight_count.saturating_sub(1);
            if seq > st.committed_seq {
                st.committed_seq = seq;
            }
            let drained = st.inflight_count == 0;
            if drained {
                st.failed_epoch = None;
                st.chain_epoch = st.chain_epoch.wrapping_add(1);
            }
            let _ = self.committed_seq_tx.send(st.committed_seq);
            drained
        };
        if notify_drained {
            self.drained.notify_waiters();
        }
    }

    async fn wait_drained(&self) {
        loop {
            let notified = self.drained.notified();
            if self
                .state
                .lock()
                .expect("entity pipeline lock poisoned")
                .inflight_count
                == 0
            {
                return;
            }
            notified.await;
        }
    }

    pub async fn wait_durable(&self, target_seq: u64, chain_epoch: u64) -> Result<()> {
        let mut rx = self.committed_seq_tx.subscribe();
        loop {
            let (done, failed) = {
                let st = self.state.lock().expect("entity pipeline lock poisoned");
                let failed = st.failed_epoch == Some(chain_epoch)
                    || (st.chain_epoch != chain_epoch && st.committed_seq < target_seq);
                (st.committed_seq >= target_seq, failed)
            };
            if failed {
                return Err(PlatformError::storage_unavailable(
                    "preceding speculative memory commit failed",
                ));
            }
            if done {
                return Ok(());
            }
            if rx.changed().await.is_err() {
                return Ok(());
            }
        }
    }
}

/// Short-lived per-entity execution guard for pipelined `Memory.atomic` callbacks.
/// Released immediately after synchronous JS execution + RAM validation + queue submit
/// so subsequent concurrent transactions coalesce into the same WAL group commit.
pub struct EntityCallbackGuard {
    pipeline: Arc<EntityPipeline>,
    owner_epoch: i64,
    observed_seq: Option<(u64, u64)>,
    guard: CallbackLockGuard,
    admission: OwnedSemaphorePermit,
}

impl EntityCallbackGuard {
    pub fn owner_epoch(&self) -> i64 {
        self.owner_epoch
    }

    /// Returns `Some((target_seq, chain_epoch))` if the callback observed uncommitted
    /// speculative state from an in-flight pipelined commit. Read-only callbacks must
    /// wait for `target_seq` to become durable before returning externally.
    pub fn speculative_barrier(&self) -> Option<(u64, u64)> {
        self.observed_seq
    }

    /// Wait for any speculative state observed by a read-only callback to become
    /// durable, releasing the callback lock immediately so writers keep pipelining.
    pub async fn finish_readonly(self) -> Result<()> {
        let Self {
            pipeline,
            observed_seq,
            guard,
            admission,
            ..
        } = self;
        drop(guard);
        let result = if let Some((target_seq, chain_epoch)) = observed_seq {
            pipeline.wait_durable(target_seq, chain_epoch).await
        } else {
            Ok(())
        };
        drop(admission);
        result
    }

    /// Upgrade into an exclusive `MemoryLease` (waiting for any prior pipelined
    /// commits on this entity to finish committing while holding the callback lock).
    pub async fn into_exclusive_lease(self) -> Arc<MemoryLease> {
        let Self {
            pipeline,
            owner_epoch,
            guard,
            admission,
            ..
        } = self;
        pipeline.wait_drained().await;
        Arc::new(MemoryLease {
            owner_epoch,
            _guard: guard,
            _admission: admission,
        })
    }
}

/// Handle returned after a pipelined commit is enqueued and the entity callback lock
/// has been released. Awaiting [`wait`](Self::wait) blocks until durable SQLite COMMIT.
pub struct PendingPipelinedCommit {
    completion: oneshot::Receiver<Result<WriteReply>>,
    _admission: OwnedSemaphorePermit,
}

impl PendingPipelinedCommit {
    pub async fn wait(self) -> Result<MemoryBatchApplyResult> {
        let Self {
            completion,
            _admission,
        } = self;
        let result = completion.await.map_err(|error| {
            PlatformError::runtime(format!("state writer stopped before commit: {error}"))
        })??;
        Ok(*result
            .downcast::<MemoryBatchApplyResult>()
            .expect("pipelined memory commit response type"))
    }
}

pub struct StateStore {
    shards: Vec<StateShard>,
    sync_mode: StorageSyncMode,
    _lock: std::fs::File,
    owner_epoch: AtomicI64,
    pipelines: [Mutex<EntityPipelines>; CACHE_SHARDS],
    lease_admissions: Arc<Semaphore>,
    pub(crate) memory_snapshots: Arc<SnapshotCache>,
    pub(crate) kv_cache: Arc<ShardedKvCache>,
    pub(crate) outbox_claim_budget: Mutex<Arc<OutboxClaimBudget>>,
}

type EntityPipelines = HashMap<(String, String), Arc<EntityPipeline>>;

#[derive(Debug, Clone, Default, Serialize)]
pub struct StatePerformanceSnapshot {
    pub committed_groups: u64,
    pub committed_commands: u64,
    pub rollbacks: u64,
    pub discarded_connections: u64,
    pub busy_retries: u64,
    pub pending_commands: usize,
    pub pending_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timings: Option<StateTimingSnapshot>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct StateTimingSnapshot {
    pub queued_commands: u64,
    pub sql_attempts: u64,
    pub queue_wait_us: u64,
    pub sql_us: u64,
    pub commit_us: u64,
    pub snapshot_publish_us: u64,
}

#[derive(Default)]
struct WriterMetrics {
    committed_groups: AtomicU64,
    committed_commands: AtomicU64,
    rollbacks: AtomicU64,
    discarded_connections: AtomicU64,
    busy_retries: AtomicU64,
    profile_enabled: AtomicBool,
    queued_commands: AtomicU64,
    sql_attempts: AtomicU64,
    queue_wait_us: AtomicU64,
    sql_us: AtomicU64,
    commit_us: AtomicU64,
    snapshot_publish_us: AtomicU64,
}

struct WritePhaseTiming<'a> {
    started: Option<Instant>,
    total_us: &'a AtomicU64,
}

impl<'a> WritePhaseTiming<'a> {
    fn new(enabled: bool, total_us: &'a AtomicU64) -> Self {
        Self {
            started: enabled.then(Instant::now),
            total_us,
        }
    }
}

impl Drop for WritePhaseTiming<'_> {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            self.total_us
                .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        }
    }
}

struct OpenedShard {
    database: Arc<Database>,
    readers: Arc<ReadPool>,
}

struct ShardWriter {
    sender: Option<mpsc::Sender<WriteCommand>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for ShardWriter {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            thread.join().expect("state writer panicked");
        }
    }
}

struct StateShard {
    index: usize,
    path: PathBuf,
    sync_mode: StorageSyncMode,
    exists_on_disk: AtomicBool,
    /// Bit 0 is `1` when this shard may have `pending` or `inflight` outbox rows.
    /// Bits 1..63 hold a monotonic generation incremented on every outbox enqueue/retry.
    outbox_state: AtomicU64,
    init_lock: tokio::sync::Mutex<()>,
    opened: OnceLock<OpenedShard>,
    writer_lock: Mutex<()>,
    writer: OnceLock<ShardWriter>,
    bytes: Arc<Semaphore>,
    commands: Arc<Semaphore>,
    epoch: Arc<AtomicU64>,
    kv_epoch: Arc<AtomicU64>,
    metrics: Arc<WriterMetrics>,
}

impl StateShard {
    async fn ensure_opened(&self) -> Result<&OpenedShard> {
        if let Some(opened) = self.opened.get() {
            return Ok(opened);
        }
        let _guard = self.init_lock.lock().await;
        if let Some(opened) = self.opened.get() {
            return Ok(opened);
        }
        let database = Arc::new(
            Builder::new_local(self.path.to_string_lossy().as_ref())
                .build()
                .await
                .map_err(storage_error)?,
        );
        if !self.exists_on_disk.load(Ordering::Acquire) {
            let conn = database.connect().map_err(storage_error)?;
            configure_connection_with_mode(&conn, self.sync_mode).await?;
            for statement in include_str!("state_schema.sql")
                .split(';')
                .filter(|sql| !sql.trim().is_empty())
            {
                drive_local(conn.execute(statement, ()))
                    .await
                    .map_err(storage_error)?;
            }
            migrate_state_schema(&conn).await?;
            drop(conn);
            self.exists_on_disk.store(true, Ordering::Release);
        }
        let opened = OpenedShard {
            database,
            readers: Arc::new(ReadPool {
                idle: Mutex::new(Vec::new()),
                permits: Arc::new(Semaphore::new(8)),
            }),
        };
        let _ = self.opened.set(opened);
        Ok(self.opened.get().expect("state shard initialized"))
    }

    async fn ensure_writer(
        &self,
        memory_snapshots: &Arc<SnapshotCache>,
        kv_cache: &Arc<ShardedKvCache>,
    ) -> Result<&mpsc::Sender<WriteCommand>> {
        if let Some(writer) = self.writer.get() {
            return Ok(writer.sender.as_ref().expect("live state writer"));
        }
        let opened = self.ensure_opened().await?;
        let _guard = self.writer_lock.lock().expect("state writer lock poisoned");
        if let Some(writer) = self.writer.get() {
            return Ok(writer.sender.as_ref().expect("live state writer"));
        }
        let (sender, receiver) = mpsc::channel(QUEUE_COMMANDS);
        let sync_mode = self.sync_mode;
        let writer_database = Arc::clone(&opened.database);
        let writer_epoch = Arc::clone(&self.epoch);
        let writer_kv_epoch = Arc::clone(&self.kv_epoch);
        let writer_metrics = Arc::clone(&self.metrics);
        let writer_snapshots = Arc::clone(memory_snapshots);
        let writer_kv_cache = Arc::clone(kv_cache);
        let thread = std::thread::Builder::new()
            .name(format!("state-{:02}", self.index))
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("state writer runtime");
                runtime.block_on(run_writer(
                    sync_mode,
                    writer_database,
                    writer_epoch,
                    writer_kv_epoch,
                    writer_metrics,
                    writer_snapshots,
                    writer_kv_cache,
                    receiver,
                ));
            })
            .map_err(storage_error)?;
        let _ = self.writer.set(ShardWriter {
            sender: Some(sender),
            thread: Some(thread),
        });
        Ok(self
            .writer
            .get()
            .expect("state writer initialized")
            .sender
            .as_ref()
            .expect("live state writer"))
    }
}

struct ReadPool {
    idle: Mutex<Vec<Connection>>,
    permits: Arc<Semaphore>,
}

pub(crate) struct ReadConnection {
    conn: Option<Connection>,
    pool: Arc<ReadPool>,
    _permit: OwnedSemaphorePermit,
}

impl std::ops::Deref for ReadConnection {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("checked out state reader")
    }
}

impl Drop for ReadConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool
                .idle
                .lock()
                .expect("state readers lock poisoned")
                .push(conn);
        }
    }
}

pub(crate) enum WriteError {
    Database(turso::Error),
    Rejected(PlatformError),
}

impl From<turso::Error> for WriteError {
    fn from(error: turso::Error) -> Self {
        Self::Database(error)
    }
}
impl From<PlatformError> for WriteError {
    fn from(error: PlatformError) -> Self {
        Self::Rejected(error)
    }
}
impl From<WriteError> for PlatformError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Database(error) if is_retryable_turso_error(&error) => {
                PlatformError::storage_unavailable(format!(
                    "state writer exhausted lock retries: {error}"
                ))
            }
            WriteError::Database(error) => storage_error(error),
            WriteError::Rejected(error) => error,
        }
    }
}

pub(crate) type WriteFuture<'a, T> =
    Pin<Box<dyn Future<Output = std::result::Result<T, WriteError>> + 'a>>;
type WriteReply = Box<dyn Any + Send>;
type WriteOperation =
    Box<dyn for<'a> Fn(&'a Connection, i64) -> WriteFuture<'a, WriteOutcome<WriteReply>> + Send>;

pub(crate) struct WriteOutcome<T> {
    pub value: T,
    pub snapshot: Option<MemorySnapshotChange>,
}

impl<T> From<T> for WriteOutcome<T> {
    fn from(value: T) -> Self {
        Self {
            value,
            snapshot: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct WriteOptions {
    pub invalidate_memory: Option<MemorySnapshotKey>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Manifest {
    format: u32,
    shards: usize,
    routing: String,
}

pub(crate) struct KvWritePayload {
    pub worker: String,
    pub binding: String,
    pub key: String,
    pub value: Bytes,
    pub encoding: String,
    pub deleted: bool,
}

pub(crate) struct MemoryWritePayload {
    pub namespace: String,
    pub worker: String,
    pub binding: String,
    pub entity: String,
    pub commit: Arc<MemoryCommit>,
    pub now_ms: i64,
    pub outbox_budget: Option<Arc<OutboxClaimBudget>>,
    pub size_validated: bool,
    pub pipelined: Option<(Arc<EntityPipeline>, u64, u64)>,
}

enum StateWritePayload {
    Kv(KvWritePayload),
    Memory(MemoryWritePayload),
    Custom(WriteOperation),
}

struct WriteCommand {
    payload: StateWritePayload,
    reply: oneshot::Sender<Result<WriteReply>>,
    options: WriteOptions,
    queued_at: Option<Instant>,
    _bytes: OwnedSemaphorePermit,
    _command: OwnedSemaphorePermit,
}

impl WriteCommand {
    fn complete(self, result: Result<WriteReply>) {
        let Self {
            payload,
            reply,
            options,
            queued_at: _,
            _bytes: bytes,
            _command: command,
        } = self;
        // Release payloads and admission before the caller can submit another write.
        drop(payload);
        drop(options);
        drop(bytes);
        drop(command);
        let _ = reply.send(result);
    }
}

impl StateStore {
    pub async fn open(root: impl AsRef<Path>) -> Result<Arc<Self>> {
        Self::open_layout(root.as_ref(), false).await
    }

    pub(crate) async fn create_conversion(root: &Path) -> Result<Arc<Self>> {
        Self::open_layout(root, true).await
    }

    async fn open_layout(root: &Path, converting: bool) -> Result<Arc<Self>> {
        if !converting
            && root.parent().is_some_and(|parent| {
                parent.join("conversion-incomplete").exists()
                    || (parent.join("archive").exists()
                        && std::fs::read(parent.join("conversion-complete"))
                            .ok()
                            .as_deref()
                            != Some(b"2\n"))
            })
        {
            return Err(storage_error(format!(
                "conversion of {} is incomplete",
                root.display()
            )));
        }
        let existing = root.join(MANIFEST).exists();
        let expected = Manifest {
            format: 2,
            shards: STATE_SHARDS,
            routing: "sha256-length-prefixed-v1".into(),
        };
        if root.join(MANIFEST).exists() {
            let bytes = std::fs::read(root.join(MANIFEST)).map_err(storage_error)?;
            let actual: Manifest = serde_json::from_slice(&bytes).map_err(storage_error)?;
            if actual != expected
                || std::fs::read(root.join(COMPLETE)).ok().as_deref() != Some(b"2\n")
            {
                return Err(PlatformError::runtime(format!(
                    "state directory {} has an incompatible or incomplete layout; use dd storage convert into a new destination",
                    root.display()
                )));
            }
        } else {
            if root.exists()
                && std::fs::read_dir(root)
                    .map_err(storage_error)?
                    .next()
                    .is_some()
            {
                return Err(PlatformError::runtime(format!(
                    "state directory {} is not empty and has no routing manifest; use dd storage convert",
                    root.display()
                )));
            }
            std::fs::create_dir_all(root).map_err(storage_error)?;
            write_file_synced(
                &root.join(MANIFEST),
                &serde_json::to_vec_pretty(&expected).map_err(storage_error)?,
            )?;
        }
        let lock = std::fs::File::open(root.join(MANIFEST)).map_err(storage_error)?;
        lock.try_lock().map_err(|error| {
            storage_error(format!(
                "state directory {} is already open: {error}",
                root.display()
            ))
        })?;
        let sync_mode = StorageSyncMode::from_env();
        let mut shards = Vec::with_capacity(STATE_SHARDS);
        let memory_snapshots = Arc::new(SnapshotCache::default());
        let kv_cache = Arc::new(ShardedKvCache::default());
        let mut owner_epoch = 0i64;
        for index in 0..STATE_SHARDS {
            let path = root.join(format!("shard-{index:02}.db"));
            let mut exists_on_disk = false;
            let mut has_pending_outbox = false;
            if existing && path.exists() {
                exists_on_disk = true;
                // Open each existing shard sequentially to validate schema, run
                // migrations, recover owner_epoch, and detect pending outbox rows,
                // then drop it immediately so unused shards do not retain Turso
                // BufferPool arenas or writer threads while idle.
                let database = Builder::new_local(path.to_string_lossy().as_ref())
                    .build()
                    .await
                    .map_err(storage_error)?;
                let conn = database.connect().map_err(storage_error)?;
                configure_connection_with_mode(&conn, sync_mode).await?;
                let mut rows = query_cached(&conn, "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name IN ('state_floor','worker_kv','memory_state','memory_meta','memory_commands','memory_outbox')", ()).await.map_err(storage_error)?;
                let count = rows
                    .next()
                    .await
                    .map_err(storage_error)?
                    .expect("schema count")
                    .get::<i64>(0)
                    .map_err(storage_error)?;
                if count != 6 {
                    return Err(storage_error(format!(
                        "state shard {} has {count} required tables, expected 6",
                        path.display()
                    )));
                }
                drop(rows);
                let mut rows = query_cached(
                    &conn,
                    "SELECT version FROM state_floor WHERE singleton = 1",
                    (),
                )
                .await
                .map_err(storage_error)?;
                if rows.next().await.map_err(storage_error)?.is_none() {
                    return Err(storage_error(format!(
                        "state shard {} is missing its version floor",
                        path.display()
                    )));
                }
                drop(rows);
                migrate_state_schema(&conn).await?;
                let mut rows = query_cached(
                    &conn,
                    "SELECT COALESCE(MAX(owner_epoch), 0) FROM memory_meta",
                    (),
                )
                .await
                .map_err(storage_error)?;
                if let Some(row) = rows.next().await.map_err(storage_error)? {
                    owner_epoch = owner_epoch.max(row.get::<i64>(0).map_err(storage_error)?);
                }
                drop(rows);
                let mut rows = query_cached(
                    &conn,
                    "SELECT 1 FROM memory_outbox WHERE status IN ('pending','inflight') LIMIT 1",
                    (),
                )
                .await
                .map_err(storage_error)?;
                has_pending_outbox = rows.next().await.map_err(storage_error)?.is_some();
                drop(rows);
                drop(conn);
                drop(database);
            }
            shards.push(StateShard {
                index,
                path,
                sync_mode,
                exists_on_disk: AtomicBool::new(exists_on_disk),
                outbox_state: AtomicU64::new(u64::from(has_pending_outbox)),
                init_lock: tokio::sync::Mutex::new(()),
                opened: OnceLock::new(),
                writer_lock: Mutex::new(()),
                writer: OnceLock::new(),
                bytes: Arc::new(Semaphore::new(QUEUE_BYTES)),
                commands: Arc::new(Semaphore::new(QUEUE_COMMANDS)),
                epoch: Arc::new(AtomicU64::new(0)),
                kv_epoch: Arc::new(AtomicU64::new(0)),
                metrics: Arc::new(WriterMetrics::default()),
            });
        }
        if !converting && !root.join(COMPLETE).exists() {
            write_file_synced(&root.join(COMPLETE), b"2\n")?;
        }
        Ok(Arc::new(Self {
            shards,
            sync_mode,
            _lock: lock,
            owner_epoch: AtomicI64::new(owner_epoch),
            pipelines: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            lease_admissions: Arc::new(Semaphore::new(4096)),
            memory_snapshots,
            kv_cache,
            outbox_claim_budget: Mutex::new(Arc::new(OutboxClaimBudget::new(
                DEFAULT_OUTBOX_CLAIM_BYTE_LIMIT,
            ))),
        }))
    }

    pub fn shard_index(worker: &str, binding: &str, entity: &str) -> usize {
        let mut hash = Sha256::new();
        hash.update(b"dd-state-shard-v1\0");
        for component in [worker, binding, entity] {
            hash.update((component.len() as u64).to_be_bytes());
            hash.update(component.as_bytes());
        }
        let digest = hash.finalize();
        u64::from_be_bytes(digest[..8].try_into().expect("SHA-256 prefix")) as usize % STATE_SHARDS
    }

    fn get_or_insert_pipeline(&self, namespace: &str, entity: &str) -> Arc<EntityPipeline> {
        let shard = cache_shard_2(namespace, entity);
        let mut pipelines = self.pipelines[shard]
            .lock()
            .expect("entity pipeline map poisoned");
        let lookup: &(dyn EntityKeyLookup + '_) = &EntityKeyRef(namespace, entity);
        if let Some(pipeline) = pipelines.get(lookup) {
            return Arc::clone(pipeline);
        }
        if pipelines.len() >= ENTITY_PIPELINE_CACHE_PER_SHARD {
            pipelines.retain(|_, p| Arc::strong_count(p) > 1 || !p.is_idle());
        }
        let pipeline = Arc::new(EntityPipeline::new());
        pipelines.insert(
            (namespace.to_owned(), entity.to_owned()),
            Arc::clone(&pipeline),
        );
        pipeline
    }

    /// Synchronous speculative-pipeline callback entry: acquires the short-lived
    /// callback lock without blocking if uncontended and returns the latest
    /// speculative snapshot (if a prior commit is currently in-flight).
    pub(crate) fn try_begin_pipelined_atomic_sync(
        &self,
        namespace: &str,
        entity: &str,
    ) -> Result<Option<(EntityCallbackGuard, Option<Arc<MemorySnapshot>>)>> {
        if namespace.len() + entity.len() > 1024 || entity.is_empty() {
            return Err(PlatformError::bad_request(format!(
                "memory lease identity length {} exceeds 1024 or entity is empty",
                namespace.len() + entity.len()
            )));
        }
        let admission = Arc::clone(&self.lease_admissions)
            .try_acquire_owned()
            .map_err(|_| PlatformError::overloaded("memory lease admission limit 4096 exceeded"))?;
        let pipeline = self.get_or_insert_pipeline(namespace, entity);
        let Some(guard) = pipeline.callback_lock.try_lock() else {
            return Ok(None);
        };
        let (speculative, observed_seq) = {
            let st = pipeline
                .state
                .lock()
                .expect("entity pipeline lock poisoned");
            if st.failed_epoch.is_some() {
                return Ok(None);
            }
            let obs = (st.inflight_count > 0).then_some((st.queued_seq, st.chain_epoch));
            (st.speculative.clone(), obs)
        };
        let owner_epoch = self.next_owner_epoch()?;
        Ok(Some((
            EntityCallbackGuard {
                pipeline,
                owner_epoch,
                observed_seq,
                guard,
                admission,
            },
            speculative,
        )))
    }

    /// Async speculative-pipeline callback entry: waits ONLY for the ~5 us callback
    /// lock (not disk fsync!) and returns the latest speculative snapshot if another
    /// pipelined commit is currently in-flight.
    pub(crate) async fn begin_pipelined_atomic(
        &self,
        namespace: &str,
        entity: &str,
    ) -> Result<(EntityCallbackGuard, Option<Arc<MemorySnapshot>>)> {
        if namespace.len() + entity.len() > 1024 || entity.is_empty() {
            return Err(PlatformError::bad_request(format!(
                "memory lease identity length {} exceeds 1024 or entity is empty",
                namespace.len() + entity.len()
            )));
        }
        let admission = Arc::clone(&self.lease_admissions)
            .try_acquire_owned()
            .map_err(|_| PlatformError::overloaded("memory lease admission limit 4096 exceeded"))?;
        let pipeline = self.get_or_insert_pipeline(namespace, entity);
        let guard = pipeline.callback_lock.lock().await;
        let has_failed = pipeline
            .state
            .lock()
            .expect("entity pipeline lock poisoned")
            .failed_epoch
            .is_some();
        if has_failed {
            pipeline.wait_drained().await;
        }
        let (speculative, observed_seq) = {
            let st = pipeline
                .state
                .lock()
                .expect("entity pipeline lock poisoned");
            let obs = (st.inflight_count > 0).then_some((st.queued_seq, st.chain_epoch));
            (st.speculative.clone(), obs)
        };
        let owner_epoch = self.next_owner_epoch()?;
        Ok((
            EntityCallbackGuard {
                pipeline,
                owner_epoch,
                observed_seq,
                guard,
                admission,
            },
            speculative,
        ))
    }

    pub fn try_acquire_lease_sync(
        &self,
        namespace: &str,
        entity: &str,
    ) -> Result<Option<Arc<MemoryLease>>> {
        if namespace.len() + entity.len() > 1024 || entity.is_empty() {
            return Err(PlatformError::bad_request(format!(
                "memory lease identity length {} exceeds 1024 or entity is empty",
                namespace.len() + entity.len()
            )));
        }
        let admission = Arc::clone(&self.lease_admissions)
            .try_acquire_owned()
            .map_err(|_| PlatformError::overloaded("memory lease admission limit 4096 exceeded"))?;
        let pipeline = self.get_or_insert_pipeline(namespace, entity);
        let Some(guard) = pipeline.callback_lock.try_lock() else {
            return Ok(None);
        };
        if !pipeline.is_idle() {
            return Ok(None);
        }
        Ok(Some(Arc::new(MemoryLease {
            owner_epoch: self.next_owner_epoch()?,
            _guard: guard,
            _admission: admission,
        })))
    }

    pub async fn acquire_lease(&self, namespace: &str, entity: &str) -> Result<Arc<MemoryLease>> {
        if namespace.len() + entity.len() > 1024 || entity.is_empty() {
            return Err(PlatformError::bad_request(format!(
                "memory lease identity length {} exceeds 1024 or entity is empty",
                namespace.len() + entity.len()
            )));
        }
        let admission = Arc::clone(&self.lease_admissions)
            .try_acquire_owned()
            .map_err(|_| PlatformError::overloaded("memory lease admission limit 4096 exceeded"))?;
        let pipeline = self.get_or_insert_pipeline(namespace, entity);
        let guard = pipeline.callback_lock.lock().await;
        pipeline.wait_drained().await;
        Ok(Arc::new(MemoryLease {
            owner_epoch: self.next_owner_epoch()?,
            _guard: guard,
            _admission: admission,
        }))
    }

    pub fn next_owner_epoch(&self) -> Result<i64> {
        let current = self.owner_epoch.load(Ordering::Relaxed);
        if current == i64::MAX {
            return Err(PlatformError::runtime(format!(
                "memory owner epoch exhausted at {current}"
            )));
        }
        let prev = self.owner_epoch.fetch_add(1, Ordering::AcqRel);
        if prev == i64::MAX {
            self.owner_epoch.store(i64::MAX, Ordering::Release);
            return Err(PlatformError::runtime(format!(
                "memory owner epoch exhausted at {prev}"
            )));
        }
        Ok(prev + 1)
    }

    pub fn owner_epoch_floor(&self) -> u64 {
        self.owner_epoch.load(Ordering::SeqCst) as u64
    }

    pub fn opened_shard_count(&self) -> usize {
        self.shards
            .iter()
            .filter(|shard| shard.opened.get().is_some())
            .count()
    }

    pub(crate) fn epoch(&self, shard: usize) -> u64 {
        self.shards[shard].epoch.load(Ordering::Acquire)
    }

    pub(crate) fn kv_epoch(&self, shard: usize) -> u64 {
        self.shards[shard].kv_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn outbox_state(&self, shard: usize) -> u64 {
        self.shards[shard].outbox_state.load(Ordering::Acquire)
    }

    pub(crate) fn mark_outbox_pending(&self, shard: usize) {
        let _ = self.shards[shard].outbox_state.try_update(
            Ordering::SeqCst,
            Ordering::Relaxed,
            |state| Some((state & !1).wrapping_add(2) | 1),
        );
    }

    pub(crate) fn clear_outbox_pending_if_unchanged(&self, shard: usize, expected: u64) {
        if (expected & 1) != 0 {
            let _ = self.shards[shard].outbox_state.compare_exchange(
                expected,
                expected & !1,
                Ordering::SeqCst,
                Ordering::Relaxed,
            );
        }
    }

    async fn read_opened(shard: &StateShard) -> Result<ReadConnection> {
        let opened = shard.ensure_opened().await?;
        let permit = Arc::clone(&opened.readers.permits)
            .acquire_owned()
            .await
            .map_err(storage_error)?;
        let conn = opened
            .readers
            .idle
            .lock()
            .expect("state readers lock poisoned")
            .pop();
        let conn = match conn {
            Some(conn) => conn,
            None => {
                let conn = opened.database.connect().map_err(storage_error)?;
                configure_connection_with_mode(&conn, shard.sync_mode).await?;
                conn
            }
        };
        Ok(ReadConnection {
            conn: Some(conn),
            pool: Arc::clone(&opened.readers),
            _permit: permit,
        })
    }

    pub(crate) async fn read(&self, shard: usize) -> Result<ReadConnection> {
        Self::read_opened(&self.shards[shard]).await
    }

    pub(crate) async fn read_if_present(&self, shard: usize) -> Result<Option<ReadConnection>> {
        let shard = &self.shards[shard];
        if !shard.exists_on_disk.load(Ordering::Acquire) {
            return Ok(None);
        }
        Ok(Some(Self::read_opened(shard).await?))
    }

    fn admit_write(
        shard: &StateShard,
        bytes: usize,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        if bytes > QUEUE_BYTES {
            return Err(PlatformError::bad_request(format!(
                "state mutation size {bytes} exceeds maximum {QUEUE_BYTES} bytes"
            )));
        }
        let bytes = bytes.max(1) as u32;
        let byte_permit = Arc::clone(&shard.bytes)
            .try_acquire_many_owned(bytes)
            .map_err(|_| {
                PlatformError::overloaded(format!(
                    "state writer byte limit {QUEUE_BYTES} exceeded by {bytes}-byte request"
                ))
            })?;
        let command_permit = Arc::clone(&shard.commands)
            .try_acquire_owned()
            .map_err(|_| {
                PlatformError::overloaded(format!(
                    "state writer command limit {QUEUE_COMMANDS} exceeded"
                ))
            })?;
        Ok((byte_permit, command_permit))
    }

    pub(crate) async fn write_kv(
        &self,
        shard_idx: usize,
        bytes: usize,
        payload: KvWritePayload,
    ) -> Result<i64> {
        let shard = &self.shards[shard_idx];
        let (byte_permit, command_permit) = Self::admit_write(shard, bytes)?;
        let sender = shard
            .ensure_writer(&self.memory_snapshots, &self.kv_cache)
            .await?;
        let (reply, completion) = oneshot::channel();
        let command = WriteCommand {
            queued_at: shard
                .metrics
                .profile_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now),
            payload: StateWritePayload::Kv(payload),
            reply,
            options: WriteOptions::default(),
            _bytes: byte_permit,
            _command: command_permit,
        };
        sender.try_send(command).map_err(|error| {
            PlatformError::runtime(format!("state writer admission failed: {error}"))
        })?;
        let result = completion.await.map_err(|error| {
            PlatformError::runtime(format!("state writer stopped before commit: {error}"))
        })??;
        Ok(*result.downcast::<i64>().expect("kv write version reply"))
    }

    pub(crate) async fn write_memory(
        &self,
        shard_idx: usize,
        bytes: usize,
        payload: MemoryWritePayload,
    ) -> Result<MemoryBatchApplyResult> {
        let shard = &self.shards[shard_idx];
        let (byte_permit, command_permit) = Self::admit_write(shard, bytes)?;
        let sender = shard
            .ensure_writer(&self.memory_snapshots, &self.kv_cache)
            .await?;
        let (reply, completion) = oneshot::channel();
        let invalidate = Some((payload.namespace.clone(), payload.entity.clone()));
        let command = WriteCommand {
            queued_at: shard
                .metrics
                .profile_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now),
            payload: StateWritePayload::Memory(payload),
            reply,
            options: WriteOptions {
                invalidate_memory: invalidate,
            },
            _bytes: byte_permit,
            _command: command_permit,
        };
        sender.try_send(command).map_err(|error| {
            PlatformError::runtime(format!("state writer admission failed: {error}"))
        })?;
        let result = completion.await.map_err(|error| {
            PlatformError::runtime(format!("state writer stopped before commit: {error}"))
        })??;
        Ok(*result
            .downcast::<MemoryBatchApplyResult>()
            .expect("memory write reply"))
    }

    /// Enqueues a pre-validated speculative memory commit in strict FIFO order while
    /// holding `guard`, advances the entity's in-RAM speculative snapshot, and
    /// IMMEDIATELY drops the per-entity callback lock before disk `fsync` completes.
    pub(crate) async fn submit_pipelined_memory(
        &self,
        guard: EntityCallbackGuard,
        shard_idx: usize,
        bytes: usize,
        mut payload: MemoryWritePayload,
        next_snapshot: Arc<MemorySnapshot>,
    ) -> Result<PendingPipelinedCommit> {
        let shard = &self.shards[shard_idx];
        let (byte_permit, command_permit) = Self::admit_write(shard, bytes)?;
        let sender = shard
            .ensure_writer(&self.memory_snapshots, &self.kv_cache)
            .await?;
        let EntityCallbackGuard {
            pipeline,
            guard: callback_guard,
            admission,
            ..
        } = guard;
        let (chain_epoch, seq, prev_spec) = {
            let mut st = pipeline
                .state
                .lock()
                .expect("entity pipeline lock poisoned");
            if st.failed_epoch.is_some() {
                return Err(PlatformError::storage_unavailable(
                    "preceding speculative memory commit failed",
                ));
            }
            let prev_spec = st.speculative.replace(next_snapshot);
            st.inflight_count += 1;
            st.queued_seq = st.queued_seq.wrapping_add(1);
            (st.chain_epoch, st.queued_seq, prev_spec)
        };
        payload.pipelined = Some((Arc::clone(&pipeline), chain_epoch, seq));
        let invalidate = Some((payload.namespace.clone(), payload.entity.clone()));
        let (reply, completion) = oneshot::channel();
        let command = WriteCommand {
            queued_at: shard
                .metrics
                .profile_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now),
            payload: StateWritePayload::Memory(payload),
            reply,
            options: WriteOptions {
                invalidate_memory: invalidate,
            },
            _bytes: byte_permit,
            _command: command_permit,
        };
        if let Err(error) = sender.try_send(command) {
            let mut st = pipeline
                .state
                .lock()
                .expect("entity pipeline lock poisoned");
            st.inflight_count = st.inflight_count.saturating_sub(1);
            st.speculative = prev_spec;
            return Err(PlatformError::runtime(format!(
                "state writer admission failed: {error}"
            )));
        }
        // Release the callback lock immediately so subsequent transactions on this
        // entity execute in ~5 us and coalesce into the same WAL group commit.
        drop(callback_guard);
        Ok(PendingPipelinedCommit {
            completion,
            _admission: admission,
        })
    }

    pub(crate) async fn write<T: Any + Send, F>(
        &self,
        shard: usize,
        bytes: usize,
        options: WriteOptions,
        operation: F,
    ) -> Result<T>
    where
        F: for<'a> Fn(&'a Connection, i64) -> WriteFuture<'a, WriteOutcome<T>>
            + Send
            + Sync
            + 'static,
    {
        let shard = &self.shards[shard];
        let (byte_permit, command_permit) = Self::admit_write(shard, bytes)?;
        let sender = shard
            .ensure_writer(&self.memory_snapshots, &self.kv_cache)
            .await?;
        let (reply, completion) = oneshot::channel();
        let operation = Arc::new(operation);
        let command = WriteCommand {
            queued_at: shard
                .metrics
                .profile_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now),
            payload: StateWritePayload::Custom(Box::new(move |conn, version| {
                let operation = Arc::clone(&operation);
                Box::pin(async move {
                    operation(conn, version).await.map(|outcome| WriteOutcome {
                        value: Box::new(outcome.value) as WriteReply,
                        snapshot: outcome.snapshot,
                    })
                })
            })),
            reply,
            options,
            _bytes: byte_permit,
            _command: command_permit,
        };
        sender.try_send(command).map_err(|error| {
            PlatformError::runtime(format!("state writer admission failed: {error}"))
        })?;
        let result = completion.await.map_err(|error| {
            PlatformError::runtime(format!("state writer stopped before commit: {error}"))
        })??;
        Ok(*result.downcast::<T>().expect("state writer response type"))
    }

    pub fn performance_snapshot(&self) -> StatePerformanceSnapshot {
        let mut snapshot = StatePerformanceSnapshot::default();
        for shard in &self.shards {
            snapshot.committed_groups += shard.metrics.committed_groups.load(Ordering::Relaxed);
            snapshot.committed_commands += shard.metrics.committed_commands.load(Ordering::Relaxed);
            snapshot.rollbacks += shard.metrics.rollbacks.load(Ordering::Relaxed);
            snapshot.discarded_connections +=
                shard.metrics.discarded_connections.load(Ordering::Relaxed);
            snapshot.busy_retries += shard.metrics.busy_retries.load(Ordering::Relaxed);
            snapshot.pending_commands += QUEUE_COMMANDS - shard.commands.available_permits();
            snapshot.pending_bytes += QUEUE_BYTES - shard.bytes.available_permits();
            if shard.metrics.profile_enabled.load(Ordering::Relaxed) {
                let timings = snapshot.timings.get_or_insert_default();
                timings.queued_commands += shard.metrics.queued_commands.load(Ordering::Relaxed);
                timings.sql_attempts += shard.metrics.sql_attempts.load(Ordering::Relaxed);
                timings.queue_wait_us += shard.metrics.queue_wait_us.load(Ordering::Relaxed);
                timings.sql_us += shard.metrics.sql_us.load(Ordering::Relaxed);
                timings.commit_us += shard.metrics.commit_us.load(Ordering::Relaxed);
                timings.snapshot_publish_us +=
                    shard.metrics.snapshot_publish_us.load(Ordering::Relaxed);
            }
        }
        snapshot
    }

    pub fn set_profile_enabled(&self, enabled: bool) {
        for shard in &self.shards {
            shard
                .metrics
                .profile_enabled
                .store(enabled, Ordering::Relaxed);
        }
    }

    pub async fn checkpoint(&self) -> Result<()> {
        for index in 0..STATE_SHARDS {
            let shard = &self.shards[index];
            if !shard.exists_on_disk.load(Ordering::Acquire) {
                continue;
            }
            if shard.opened.get().is_some() {
                let conn = self.read(index).await?;
                checkpoint_state_connection(index, &conn).await?;
            } else {
                let database = Builder::new_local(shard.path.to_string_lossy().as_ref())
                    .build()
                    .await
                    .map_err(storage_error)?;
                let conn = database.connect().map_err(storage_error)?;
                configure_connection_with_mode(&conn, self.sync_mode).await?;
                checkpoint_state_connection(index, &conn).await?;
            }
        }
        Ok(())
    }
    pub async fn health_check(&self) -> Result<()> {
        for index in 0..STATE_SHARDS {
            let shard = &self.shards[index];
            if !shard.exists_on_disk.load(Ordering::Acquire) {
                continue;
            }
            if shard.opened.get().is_some() {
                let conn = self.read(index).await?;
                health_check_state_connection(index, &conn).await?;
            } else {
                let database = Builder::new_local(shard.path.to_string_lossy().as_ref())
                    .build()
                    .await
                    .map_err(storage_error)?;
                let conn = database.connect().map_err(storage_error)?;
                configure_connection_with_mode(&conn, self.sync_mode).await?;
                health_check_state_connection(index, &conn).await?;
            }
        }
        Ok(())
    }
}

async fn checkpoint_state_connection(index: usize, conn: &Connection) -> Result<()> {
    let mut rows = conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
        .await
        .map_err(storage_error)?;
    while let Some(row) = drive_local(rows.next()).await.map_err(storage_error)? {
        if row.get::<i64>(0).map_err(storage_error)? != 0 {
            return Err(PlatformError::storage_unavailable(format!(
                "state shard {index} checkpoint is busy"
            )));
        }
    }
    Ok(())
}

async fn health_check_state_connection(index: usize, conn: &Connection) -> Result<()> {
    let mut rows = query_cached(
        conn,
        "SELECT version FROM state_floor WHERE singleton = 1",
        (),
    )
    .await
    .map_err(storage_error)?;
    if rows.next().await.map_err(storage_error)?.is_none() {
        return Err(storage_error(format!(
            "state shard {index} is missing its version floor"
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_writer(
    sync_mode: StorageSyncMode,
    database: Arc<Database>,
    epoch: Arc<AtomicU64>,
    kv_epoch: Arc<AtomicU64>,
    metrics: Arc<WriterMetrics>,
    snapshots: Arc<SnapshotCache>,
    kv_cache: Arc<ShardedKvCache>,
    mut receiver: mpsc::Receiver<WriteCommand>,
) {
    let mut conn = None;
    let mut cached_version: Option<i64> = None;
    while let Some(first) = receiver.recv().await {
        let mut batch = vec![first];
        while batch.len() < 128 {
            match receiver.try_recv() {
                Ok(command) => batch.push(command),
                Err(_) => break,
            }
        }
        for command in &batch {
            if let Some(queued_at) = command.queued_at {
                metrics.queued_commands.fetch_add(1, Ordering::Relaxed);
                metrics
                    .queue_wait_us
                    .fetch_add(queued_at.elapsed().as_micros() as u64, Ordering::Relaxed);
            }
        }
        let mark_pipeline_failure = batch.len() == 1;
        let result = commit_group(
            sync_mode,
            &database,
            &mut conn,
            &mut cached_version,
            &metrics,
            &epoch,
            &kv_epoch,
            &snapshots,
            &kv_cache,
            &batch,
            mark_pipeline_failure,
        )
        .await;
        match result {
            Ok(replies) => {
                for (command, reply) in batch.into_iter().zip(replies) {
                    command.complete(Ok(reply.value));
                }
            }
            Err(_) if batch.len() > 1 => {
                for command in batch {
                    let result = commit_group(
                        sync_mode,
                        &database,
                        &mut conn,
                        &mut cached_version,
                        &metrics,
                        &epoch,
                        &kv_epoch,
                        &snapshots,
                        &kv_cache,
                        std::slice::from_ref(&command),
                        true,
                    )
                    .await
                    .map(|mut replies| replies.remove(0).value);
                    command.complete(result);
                }
            }
            Err(error) => {
                batch.remove(0).complete(Err(error));
            }
        }
    }
}

fn invalidate_caches_for_batch(
    epoch: &AtomicU64,
    kv_epoch: &AtomicU64,
    snapshots: &SnapshotCache,
    kv_cache: &ShardedKvCache,
    batch: &[WriteCommand],
    mark_pipeline_failure: bool,
) {
    let mut has_kv = false;
    let mut has_non_kv = false;
    let mut removed = Vec::new();
    for command in batch {
        match &command.payload {
            StateWritePayload::Kv(kv) => {
                if !has_kv {
                    kv_epoch.fetch_add(1, Ordering::AcqRel);
                    has_kv = true;
                }
                kv_cache.remove_key(&kv.worker, &kv.binding, &kv.key);
            }
            StateWritePayload::Memory(mem) => {
                if !has_non_kv {
                    epoch.fetch_add(1, Ordering::AcqRel);
                    has_non_kv = true;
                }
                if let Some(key) = &command.options.invalidate_memory
                    && let Some(snapshot) = snapshots.remove(key)
                {
                    removed.push(snapshot);
                }
                if mark_pipeline_failure && let Some((pipeline, chain_epoch, seq)) = &mem.pipelined
                {
                    pipeline.mark_failed(*chain_epoch, *seq);
                }
            }
            StateWritePayload::Custom(_) => {
                if !has_non_kv {
                    epoch.fetch_add(1, Ordering::AcqRel);
                    has_non_kv = true;
                }
                if let Some(key) = &command.options.invalidate_memory
                    && let Some(snapshot) = snapshots.remove(key)
                {
                    removed.push(snapshot);
                }
            }
        }
    }
    drop(removed);
}

#[allow(clippy::too_many_arguments)]
async fn execute_memory_write<'a>(
    conn: &Connection,
    cmd_idx: usize,
    version: i64,
    snapshots: &SnapshotCache,
    batch_meta: &mut HashMap<(&'a str, &'a str, &'a str), (i64, i64, bool)>,
    unvalidated_entities: &HashSet<(&'a str, &'a str, &'a str)>,
    last_mem_mutation: &HashMap<(&'a str, &'a str, &'a str, &'a str), (usize, usize)>,
    mem: &'a MemoryWritePayload,
) -> std::result::Result<WriteOutcome<WriteReply>, WriteError> {
    if let Some((pipeline, chain_epoch, _)) = &mem.pipelined
        && pipeline.is_chain_failed(*chain_epoch)
    {
        return Err(PlatformError::storage_unavailable(
            "preceding speculative memory commit failed",
        )
        .into());
    }
    let _outbox_budget = mem.outbox_budget.as_ref();
    let entity_tuple = (
        mem.worker.as_str(),
        mem.binding.as_str(),
        mem.entity.as_str(),
    );
    let (current, previous_owner) =
        if let Some(&(cur, prev_owner, _)) = batch_meta.get(&entity_tuple) {
            (cur, prev_owner)
        } else {
            let mut rows = query_cached(
                conn,
                "SELECT max_version, owner_epoch FROM memory_meta
             WHERE worker=?1 AND binding=?2 AND entity_key=?3",
                entity_tuple,
            )
            .await?;
            let pair = rows
                .next()
                .await?
                .map(|row| Ok::<_, turso::Error>((row.get::<i64>(0)?, row.get::<i64>(1)?)))
                .transpose()?
                .unwrap_or((-1, 0));
            drop(rows);
            pair
        };
    if let Some(owner) = mem.commit.owner_epoch
        && owner < previous_owner
    {
        return Err(PlatformError::runtime(format!(
            "stale memory owner epoch {owner}; current owner epoch {previous_owner} for {}/{}/{}",
            mem.worker, mem.binding, mem.entity
        ))
        .into());
    }
    let revision = if mem.commit.mutations.is_empty() && mem.commit.outbox_effects.is_empty() {
        current
    } else {
        version
    };
    // Skip both SQL `entity_size()` scans whenever sizes were pre-validated in RAM
    // or can be validated directly against the matching cached snapshot.
    let mut need_sql_size_check = false;
    let mut previous_size = None;
    if !mem.commit.mutations.is_empty() && !mem.size_validated {
        let validated_in_ram = snapshots
            .lookup_key(&mem.namespace, &mem.entity)
            .filter(|(snap, _)| snap.max_version == current)
            .map(|(snap, _)| snap.validate_mutations_size(&mem.commit.mutations));
        match validated_in_ram {
            Some(Ok(())) => {}
            Some(Err(err)) => return Err(err.into()),
            None => {
                previous_size = Some(
                    crate::memory::entity_size(conn, &mem.worker, &mem.binding, &mem.entity)
                        .await?,
                );
                need_sql_size_check = true;
            }
        }
    }
    let can_coalesce_mutations = !need_sql_size_check
        && mem.size_validated
        && !unvalidated_entities.contains(&entity_tuple)
        && !last_mem_mutation.is_empty();
    for (m_idx, mutation) in mem.commit.mutations.iter().enumerate() {
        if can_coalesce_mutations
            && last_mem_mutation
                .get(&(
                    entity_tuple.0,
                    entity_tuple.1,
                    entity_tuple.2,
                    mutation.key.as_str(),
                ))
                .copied()
                != Some((cmd_idx, m_idx))
        {
            continue;
        }
        if mutation.deleted {
            execute_cached(
                conn,
                "DELETE FROM memory_state WHERE worker=?1 AND binding=?2 AND entity_key=?3 AND item_key=?4",
                (
                    mem.worker.as_str(),
                    mem.binding.as_str(),
                    mem.entity.as_str(),
                    mutation.key.as_str(),
                ),
            )
            .await?;
            continue;
        }
        execute_cached(
            conn,
            "INSERT INTO memory_state(worker,binding,entity_key,item_key,value,encoding,deleted,version)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(worker,binding,entity_key,item_key) DO UPDATE SET
             value=excluded.value,encoding=excluded.encoding,
             deleted=excluded.deleted,version=excluded.version",
            (
                mem.worker.as_str(),
                mem.binding.as_str(),
                mem.entity.as_str(),
                mutation.key.as_str(),
                mutation.value.as_ref(),
                mutation.encoding.as_str(),
                i64::from(mutation.deleted),
                revision,
            ),
        )
        .await?;
    }
    if need_sql_size_check && let Some(previous_size) = previous_size {
        crate::memory::entity_size(conn, &mem.worker, &mem.binding, &mem.entity)
            .await?
            .validate(Some(previous_size))?;
    }
    let next_owner = mem.commit.owner_epoch.unwrap_or(previous_owner);
    batch_meta.insert(entity_tuple, (revision, next_owner, true));
    for (ordinal, effect) in mem.commit.outbox_effects.iter().enumerate() {
        let mut hash = Sha256::new();
        for component in [&mem.worker, &mem.binding, &mem.entity] {
            hash.update((component.len() as u64).to_be_bytes());
            hash.update(component.as_bytes());
        }
        hash.update(version.to_be_bytes());
        hash.update((ordinal as u64).to_be_bytes());
        let digest = hash
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let effect_id = format!("memfx_{digest}");
        execute_cached(
            conn,
            "INSERT INTO memory_outbox(worker,binding,entity_key,effect_id,revision,ordinal,
             kind,payload_blob,status,attempt_count,next_attempt_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'pending',0,?9)",
            (
                mem.worker.as_str(),
                mem.binding.as_str(),
                mem.entity.as_str(),
                effect_id,
                revision,
                ordinal as i64,
                effect.kind.as_str(),
                effect.payload.as_slice(),
                mem.now_ms,
            ),
        )
        .await?;
    }
    if let Some(command) = &mem.commit.command_result {
        execute_cached(
            conn,
            "INSERT INTO memory_commands(worker,binding,entity_key,idempotency_key,result_blob,revision)
             VALUES (?1,?2,?3,?4,?5,?6)",
            (
                mem.worker.as_str(),
                mem.binding.as_str(),
                mem.entity.as_str(),
                command.idempotency_key.as_str(),
                command.result.as_slice(),
                revision,
            ),
        )
        .await?;
    }
    Ok(WriteOutcome {
        value: Box::new(MemoryBatchApplyResult {
            max_version: revision,
        }) as WriteReply,
        snapshot: Some(MemorySnapshotChange {
            previous_version: current,
            version: revision,
            commit: Arc::clone(&mem.commit),
        }),
    })
}

#[allow(clippy::too_many_arguments)]
async fn commit_group(
    sync_mode: StorageSyncMode,
    database: &Database,
    slot: &mut Option<Connection>,
    cached_version: &mut Option<i64>,
    metrics: &WriterMetrics,
    epoch: &AtomicU64,
    kv_epoch: &AtomicU64,
    snapshots: &SnapshotCache,
    kv_cache: &ShardedKvCache,
    batch: &[WriteCommand],
    mark_pipeline_failure: bool,
) -> Result<Vec<WriteOutcome<WriteReply>>> {
    // Identify the final KV write per key in this batch (write-last coalescing).
    let mut last_kv_index: HashMap<(&str, &str, &str), usize> = HashMap::new();
    let has_custom = batch
        .iter()
        .any(|command| matches!(command.payload, StateWritePayload::Custom(_)));
    let mut unvalidated_entities: HashSet<(&str, &str, &str)> = HashSet::new();
    let mut last_mem_mutation: HashMap<(&str, &str, &str, &str), (usize, usize)> = HashMap::new();
    for (idx, command) in batch.iter().enumerate() {
        match &command.payload {
            StateWritePayload::Kv(kv) => {
                last_kv_index.insert(
                    (kv.worker.as_str(), kv.binding.as_str(), kv.key.as_str()),
                    idx,
                );
            }
            StateWritePayload::Memory(mem) if !has_custom && batch.len() > 1 => {
                let entity = (
                    mem.worker.as_str(),
                    mem.binding.as_str(),
                    mem.entity.as_str(),
                );
                if !mem.size_validated {
                    unvalidated_entities.insert(entity);
                } else {
                    for (m_idx, mutation) in mem.commit.mutations.iter().enumerate() {
                        last_mem_mutation.insert(
                            (entity.0, entity.1, entity.2, mutation.key.as_str()),
                            (idx, m_idx),
                        );
                    }
                }
            }
            StateWritePayload::Memory(_) | StateWritePayload::Custom(_) => {}
        }
    }

    // Each attempt takes the connection and returns it unless its rollback
    // failed, so a retry after a failed rollback starts on a fresh connection.
    let slot = Cell::from_mut(slot);
    let cached_version = Cell::from_mut(cached_version);
    let attempts = Cell::new(0_u32);
    let result = retry_busy(
        || async {
            let attempt = attempts.replace(attempts.get() + 1);
            if attempt > 0 {
                metrics.busy_retries.fetch_add(1, Ordering::Relaxed);
                cached_version.set(None);
            }
            let owned = match slot.take() {
                Some(conn) => conn,
                None => {
                    cached_version.set(None);
                    let conn = database.connect().map_err(storage_error)?;
                    configure_connection_with_mode(&conn, sync_mode).await?;
                    conn
                }
            };
            let conn = &owned;
            let profile = metrics.profile_enabled.load(Ordering::Relaxed);
            let result: std::result::Result<(Vec<WriteOutcome<WriteReply>>, i64), WriteError> =
                async {
                    let sql_timing = WritePhaseTiming::new(profile, &metrics.sql_us);
                    if profile {
                        metrics.sql_attempts.fetch_add(1, Ordering::Relaxed);
                    }
                    execute_cached(conn, "BEGIN IMMEDIATE", ()).await?;
                    let mut version = match cached_version.get() {
                        Some(v) => v,
                        None => {
                            let mut rows = query_cached(
                                conn,
                                "SELECT version FROM state_floor WHERE singleton = 1",
                                (),
                            )
                            .await?;
                            let floor = rows
                                .next()
                                .await?
                                .expect("state version floor")
                                .get::<i64>(0)?;
                            drop(rows);
                            floor
                        }
                    };
                    let mut replies = Vec::with_capacity(batch.len());
                    let mut batch_meta: HashMap<(&str, &str, &str), (i64, i64, bool)> =
                        HashMap::new();
                    for (idx, command) in batch.iter().enumerate() {
                        version = version.checked_add(1).ok_or_else(|| {
                            PlatformError::runtime(format!("state version exhausted at {version}"))
                        })?;
                        match &command.payload {
                            StateWritePayload::Kv(kv) => {
                                let key_ref =
                                    (kv.worker.as_str(), kv.binding.as_str(), kv.key.as_str());
                                if last_kv_index.get(&key_ref).copied() == Some(idx) {
                                    execute_cached(
                                        conn,
                                        "INSERT INTO worker_kv(worker,binding,key,value,encoding,deleted,version)
                                         VALUES (?1,?2,?3,?4,?5,?6,?7)
                                         ON CONFLICT(worker,binding,key) DO UPDATE SET
                                         value=excluded.value,encoding=excluded.encoding,
                                         deleted=excluded.deleted,version=excluded.version",
                                        (
                                            kv.worker.as_str(),
                                            kv.binding.as_str(),
                                            kv.key.as_str(),
                                            kv.value.as_ref(),
                                            kv.encoding.as_str(),
                                            i64::from(kv.deleted),
                                            version,
                                        ),
                                    )
                                    .await?;
                                }
                                replies.push(WriteOutcome {
                                    value: Box::new(version) as WriteReply,
                                    snapshot: None,
                                });
                            }
                            StateWritePayload::Memory(mem) => {
                                replies.push(
                                    execute_memory_write(
                                        conn,
                                        idx,
                                        version,
                                        snapshots,
                                        &mut batch_meta,
                                        &unvalidated_entities,
                                        &last_mem_mutation,
                                        mem,
                                    )
                                    .await?,
                                );
                            }
                            StateWritePayload::Custom(operation) => {
                                // Flush any buffered memory_meta updates before a custom op runs.
                                for (&(w, b, e), &mut (rev, owner, ref mut dirty)) in
                                    &mut batch_meta
                                {
                                    if *dirty {
                                        execute_cached(
                                            conn,
                                            "INSERT INTO memory_meta(worker,binding,entity_key,max_version,owner_epoch)
                                             VALUES (?1,?2,?3,?4,?5)
                                             ON CONFLICT(worker,binding,entity_key) DO UPDATE SET
                                             max_version=excluded.max_version,owner_epoch=excluded.owner_epoch",
                                            (w, b, e, rev, owner),
                                        )
                                        .await?;
                                        *dirty = false;
                                    }
                                }
                                replies.push(operation(conn, version).await?);
                            }
                        }
                    }
                    // Coalesced memory_meta upsert: 1 write per unique entity per batch.
                    for ((w, b, e), (rev, owner, dirty)) in batch_meta {
                        if dirty {
                            execute_cached(
                                conn,
                                "INSERT INTO memory_meta(worker,binding,entity_key,max_version,owner_epoch)
                                 VALUES (?1,?2,?3,?4,?5)
                                 ON CONFLICT(worker,binding,entity_key) DO UPDATE SET
                                 max_version=excluded.max_version,owner_epoch=excluded.owner_epoch",
                                (w, b, e, rev, owner),
                            )
                            .await?;
                        }
                    }
                    execute_cached(
                        conn,
                        "UPDATE state_floor SET version = ?1 WHERE singleton = 1",
                        (version,),
                    )
                    .await?;
                    drop(sql_timing);
                    let _commit_timing = WritePhaseTiming::new(profile, &metrics.commit_us);
                    execute_cached(conn, "COMMIT", ()).await?;
                    Ok((replies, version))
                }
                .await;
            if result.is_err() {
                cached_version.set(None);
                if execute_cached(conn, "ROLLBACK", ()).await.is_err() {
                    // A failed rollback leaves the commit outcome unknown before a retry.
                    invalidate_caches_for_batch(
                        epoch,
                        kv_epoch,
                        snapshots,
                        kv_cache,
                        batch,
                        false,
                    );
                    metrics
                        .discarded_connections
                        .fetch_add(1, Ordering::Relaxed);
                    return result;
                }
                metrics.rollbacks.fetch_add(1, Ordering::Relaxed);
            } else if let Ok((_, committed_version)) = &result {
                cached_version.set(Some(*committed_version));
            }
            slot.set(Some(owned));
            result
        },
        |error| matches!(error, WriteError::Database(error) if is_retryable_turso_error(error)),
    )
    .await;
    let (replies, _) = match result {
        Ok(ok) => ok,
        Err(error) => {
            invalidate_caches_for_batch(
                epoch,
                kv_epoch,
                snapshots,
                kv_cache,
                batch,
                mark_pipeline_failure,
            );
            return Err(error.into());
        }
    };
    let profile = metrics.profile_enabled.load(Ordering::Relaxed);
    let _publish_timing = WritePhaseTiming::new(profile, &metrics.snapshot_publish_us);

    // Publish KV write-throughs and bump `kv_epoch` only if KV writes occurred.
    if !last_kv_index.is_empty() {
        kv_epoch.fetch_add(1, Ordering::AcqRel);
        let mut kv_commits = Vec::with_capacity(last_kv_index.len());
        for (_, idx) in last_kv_index {
            if let StateWritePayload::Kv(kv) = &batch[idx].payload {
                kv_commits.push(KvWriteCommit {
                    worker_name: kv.worker.clone(),
                    binding: kv.binding.clone(),
                    key: kv.key.clone(),
                    value: (!kv.deleted).then(|| KvValue {
                        value: kv.value.clone(),
                        encoding: kv.encoding.clone(),
                    }),
                });
            }
        }
        kv_cache.publish_committed(kv_commits);
    }

    // Publish Memory snapshot updates and release pipelined waiters.
    let mut has_memory_or_custom = false;
    let mut changes = Vec::new();
    for (command, reply) in batch.iter().zip(&replies) {
        if !matches!(command.payload, StateWritePayload::Kv(_)) {
            has_memory_or_custom = true;
        }
        if let Some(key) = command.options.invalidate_memory.as_ref() {
            changes.push((key, reply.snapshot.as_ref()));
        }
    }
    if has_memory_or_custom {
        epoch.fetch_add(1, Ordering::AcqRel);
        snapshots.publish_committed(&changes);
        for command in batch {
            if let StateWritePayload::Memory(mem) = &command.payload
                && let Some((pipeline, _, seq)) = &mem.pipelined
            {
                pipeline.finish_committed(*seq);
            }
        }
    }

    metrics.committed_groups.fetch_add(1, Ordering::Relaxed);
    metrics
        .committed_commands
        .fetch_add(batch.len() as u64, Ordering::Relaxed);
    Ok(replies)
}

pub(crate) async fn configure_connection(conn: &Connection) -> Result<()> {
    configure_connection_with_mode(conn, StorageSyncMode::Full).await
}

async fn configure_connection_with_mode(conn: &Connection, mode: StorageSyncMode) -> Result<()> {
    configure_turso_connection(conn, storage_error)?;
    drive_local(conn.execute(mode.pragma_sql(), ()))
        .await
        .map_err(storage_error)?;
    Ok(())
}

async fn migrate_state_schema(conn: &Connection) -> Result<()> {
    let mut rows = conn
        .query("PRAGMA user_version", ())
        .await
        .map_err(storage_error)?;
    let version = rows
        .next()
        .await
        .map_err(storage_error)?
        .expect("state schema version")
        .get::<i64>(0)
        .map_err(storage_error)?;
    drop(rows);
    if version > 1 {
        return Err(storage_error(format!(
            "state schema version {version} is newer than supported version 1"
        )));
    }
    if version == 1 {
        return Ok(());
    }
    let mut rows = conn
        .query("PRAGMA table_info(memory_outbox)", ())
        .await
        .map_err(storage_error)?;
    let mut ordinal_exists = false;
    while let Some(row) = rows.next().await.map_err(storage_error)? {
        ordinal_exists |= row.get::<String>(1).map_err(storage_error)? == "ordinal";
    }
    drop(rows);
    retry_busy(
        || async {
            let result: turso::Result<()> = async {
                conn.execute("BEGIN IMMEDIATE", ()).await?;
                if !ordinal_exists {
                    // Old effect IDs hashed their position, so historical order cannot be recovered.
                    conn.execute("ALTER TABLE memory_outbox ADD COLUMN ordinal INTEGER NOT NULL DEFAULT 0", ()).await?;
                }
                conn.execute("CREATE INDEX IF NOT EXISTS memory_outbox_entity_order ON memory_outbox(worker,binding,entity_key,revision,ordinal,effect_id)", ()).await?;
                conn.execute("DROP INDEX IF EXISTS memory_outbox_due", ()).await?;
                conn.execute("CREATE INDEX memory_outbox_due ON memory_outbox(status,next_attempt_at_ms,revision,ordinal,effect_id)", ()).await?;
                conn.execute("DELETE FROM memory_state WHERE deleted<>0", ()).await?;
                conn.execute("PRAGMA user_version=1", ()).await?;
                conn.execute("COMMIT", ()).await?;
                Ok(())
            }
            .await;
            if result.is_err() {
                let _ = conn.execute("ROLLBACK", ()).await;
            }
            result
        },
        is_retryable_turso_error,
    )
    .await
    .map_err(storage_error)
}

pub(crate) fn write_file_synced(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(storage_error)?;
    file.write_all(bytes).map_err(storage_error)?;
    file.sync_all().map_err(storage_error)?;
    std::fs::File::open(path.parent().expect("state file parent"))
        .and_then(|parent| parent.sync_all())
        .map_err(storage_error)
}

pub(crate) fn storage_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::runtime(format!("state storage: {error}"))
}

pub struct MemoryLease {
    owner_epoch: i64,
    _guard: CallbackLockGuard,
    _admission: OwnedSemaphorePermit,
}
impl MemoryLease {
    pub fn owner_epoch(&self) -> i64 {
        self.owner_epoch
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::{MemoryBatchMutation, MemoryStore, worker_namespace};
    use std::time::Duration;

    #[tokio::test]
    async fn queued_bytes_reject_retryably_and_release_after_commit() {
        let root = std::env::temp_dir().join(format!("dd-writer-budget-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let kv = crate::kv::KvStore::from_state(Arc::clone(&state));
        let blocker = state
            .read(StateStore::shard_index("worker", "KV", "key"))
            .await
            .unwrap();
        blocker.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        let value = vec![b'a'; 9 * 1024 * 1024];
        let mut commit = Box::pin(kv.put_value("worker", "KV", "key", &value, "utf8"));
        std::future::poll_fn(|context| {
            assert!(commit.as_mut().poll(context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let error = kv
            .put_value("worker", "KV", "key", &value, "utf8")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), common::ErrorKind::Overloaded);
        blocker.execute("ROLLBACK", ()).await.unwrap();
        drop(blocker);
        commit.await.unwrap();
        let completed = state.performance_snapshot();
        assert_eq!(completed.pending_commands, 0);
        assert_eq!(completed.pending_bytes, 0);
        kv.put_value("worker", "KV", "key", &value, "utf8")
            .await
            .expect("a completed write must release admission for the next large write");
        kv.put("worker", "KV", "key", "after pressure")
            .await
            .unwrap();
        assert_eq!(
            kv.get("worker", "KV", "key").await.unwrap().unwrap().value,
            b"after pressure".as_slice()
        );
        drop(kv);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn canceled_commit_keeps_the_entity_leased_until_its_queued_write_finishes() {
        let root =
            std::env::temp_dir().join(format!("dd-canceled-commit-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "MEMORY");
        assert!(
            memory
                .snapshot(&namespace, "entity")
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        let lease = memory.acquire_lease(&namespace, "entity").await.unwrap();
        let owner = lease.owner_epoch();
        let blocker = state
            .read(StateStore::shard_index("worker", "MEMORY", "entity"))
            .await
            .unwrap();
        blocker.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        let mutations = [MemoryBatchMutation {
            key: "key".into(),
            value: b"committed".as_slice().into(),
            encoding: "utf8".into(),
            deleted: false,
        }];
        let mut commit = Box::pin(memory.apply_batch(
            &namespace,
            "entity",
            crate::memory::MemoryCommit {
                mutations: mutations.into(),
                owner_epoch: Some(owner),
                lease: Some(lease),
                ..Default::default()
            },
        ));
        std::future::poll_fn(|context| {
            assert!(
                commit.as_mut().poll(context).is_pending(),
                "external write lock must delay commit"
            );
            std::task::Poll::Ready(())
        })
        .await;
        drop(commit);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                memory.acquire_lease(&namespace, "entity")
            )
            .await
            .is_err(),
            "canceled caller must leave the queued commit holding its entity lease"
        );
        blocker.execute("ROLLBACK", ()).await.unwrap();
        drop(blocker);
        let next = tokio::time::timeout(
            Duration::from_secs(5),
            memory.acquire_lease(&namespace, "entity"),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            memory.snapshot(&namespace, "entity").await.unwrap().entries[0]
                .value
                .as_ref(),
            b"committed"
        );
        drop(next);
        drop(memory);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn ambiguous_commit_invalidates_cached_values_before_retrying() {
        let root =
            std::env::temp_dir().join(format!("dd-ambiguous-cache-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "MEMORY");
        memory
            .apply_batch(
                &namespace,
                "entity",
                crate::memory::MemoryCommit {
                    mutations: vec![MemoryBatchMutation {
                        key: "key".into(),
                        value: b"before".as_slice().into(),
                        encoding: "utf8".into(),
                        deleted: false,
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            memory.snapshot(&namespace, "entity").await.unwrap().entries[0]
                .value
                .as_ref(),
            b"before"
        );

        let retry_started = Arc::new(tokio::sync::Notify::new());
        let release_retry = Arc::new(tokio::sync::Notify::new());
        let attempts = Arc::new(AtomicU64::new(0));
        let queued_state = Arc::clone(&state);
        let queued_retry_started = Arc::clone(&retry_started);
        let queued_release_retry = Arc::clone(&release_retry);
        let queued_namespace = namespace.clone();
        let commit = tokio::spawn(async move {
            queued_state.write(
                StateStore::shard_index("worker", "MEMORY", "entity"),
                1024,
                WriteOptions { invalidate_memory: Some((queued_namespace, "entity".into())) },
                move |conn, version| {
                    let attempts = Arc::clone(&attempts);
                    let retry_started = Arc::clone(&queued_retry_started);
                    let release_retry = Arc::clone(&queued_release_retry);
                    Box::pin(async move {
                        if attempts.fetch_add(1, Ordering::Relaxed) > 0 {
                            retry_started.notify_one();
                            release_retry.notified().await;
                            return Ok(().into());
                        }
                        execute_cached(conn,
                            "UPDATE memory_state SET value=?1,version=?2 WHERE worker='worker' AND binding='MEMORY' AND entity_key='entity' AND item_key='key'",
                            (b"committed".to_vec(), version),
                        ).await?;
                        execute_cached(conn,
                            "UPDATE memory_meta SET max_version=?1 WHERE worker='worker' AND binding='MEMORY' AND entity_key='entity'",
                            (version,),
                        ).await?;
                        execute_cached(conn, "UPDATE state_floor SET version=?1 WHERE singleton=1", (version,)).await?;
                        execute_cached(conn, "COMMIT", ()).await?;
                        Err(turso::Error::Busy("injected lost commit acknowledgement".into()).into())
                    })
                },
            ).await
        });
        tokio::time::timeout(Duration::from_secs(5), retry_started.notified())
            .await
            .unwrap();
        let observed = memory.snapshot(&namespace, "entity").await.unwrap();
        release_retry.notify_one();
        commit.await.unwrap().unwrap();
        assert_eq!(
            observed.entries[0].value.as_ref(),
            b"committed",
            "a retry must not expose the cache from before an ambiguous commit"
        );
        assert_eq!(
            memory.snapshot(&namespace, "entity").await.unwrap().entries[0]
                .value
                .as_ref(),
            b"committed"
        );
        drop(memory);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn grouped_memory_commits_and_failed_group_fallback_match_persisted_snapshots() {
        use crate::memory::{MemoryCommandResultWrite, MemoryCommit};
        let root = std::env::temp_dir().join(format!("dd-group-cache-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let mut memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "MEMORY");
        memory
            .apply_batch(
                &namespace,
                "entity",
                MemoryCommit {
                    command_result: Some(MemoryCommandResultWrite {
                        idempotency_key: "exists".into(),
                        result: vec![],
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for round in 0..2 {
            memory.set_snapshot_cache_limits(4096, 64 * 1024 * 1024);
            memory.snapshot(&namespace, "entity").await.unwrap();
            let before = memory.cache_performance_snapshot();
            let metrics = state.performance_snapshot();
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let writer = Arc::clone(&state);
            let queued_entered = Arc::clone(&entered);
            let queued_release = Arc::clone(&release);
            let blocker = tokio::spawn(async move {
                writer
                    .write(
                        StateStore::shard_index("worker", "MEMORY", "entity"),
                        1,
                        WriteOptions::default(),
                        move |_, _| {
                            let entered = Arc::clone(&queued_entered);
                            let release = Arc::clone(&queued_release);
                            Box::pin(async move {
                                entered.notify_one();
                                release.notified().await;
                                Ok(WriteOutcome::from(()))
                            })
                        },
                    )
                    .await
                    .unwrap();
            });
            entered.notified().await;
            let mut writes = tokio::task::JoinSet::new();
            for index in 0..16 {
                let memory = memory.clone();
                let namespace = namespace.clone();
                writes.spawn(async move {
                    let value: bytes::Bytes =
                        format!("round-{round}-write-{index}").into_bytes().into();
                    memory
                        .apply_batch(
                            &namespace,
                            "entity",
                            MemoryCommit {
                                mutations: vec![
                                    MemoryBatchMutation {
                                        key: format!("key-{index:02}"),
                                        value: value.clone(),
                                        encoding: "utf8".into(),
                                        deleted: false,
                                    },
                                    MemoryBatchMutation {
                                        key: "shared".into(),
                                        value,
                                        encoding: "utf8".into(),
                                        deleted: index % 3 == 0,
                                    },
                                ],
                                command_result: (round == 1 && index == 7).then(|| {
                                    MemoryCommandResultWrite {
                                        idempotency_key: "exists".into(),
                                        result: b"must roll back".to_vec(),
                                    }
                                }),
                                ..Default::default()
                            },
                        )
                        .await
                });
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while state.performance_snapshot().pending_commands != 17 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            release.notify_one();
            blocker.await.unwrap();
            let mut failures = 0;
            while let Some(result) = writes.join_next().await {
                failures += usize::from(result.unwrap().is_err());
            }
            assert_eq!(failures, round);
            let warm = memory.snapshot(&namespace, "entity").await.unwrap();
            assert!(matches!(warm.entries.len(), 16 | 17));
            if round == 0 {
                assert_eq!(
                    state.performance_snapshot().committed_groups - metrics.committed_groups,
                    2
                );
                assert_eq!(
                    memory.cache_performance_snapshot().snapshot_misses,
                    before.snapshot_misses
                );
            } else {
                assert!(state.performance_snapshot().rollbacks > metrics.rollbacks);
            }
            memory.set_snapshot_cache_limits(0, 0);
            let persisted = memory.snapshot(&namespace, "entity").await.unwrap();
            assert_eq!(warm.max_version, persisted.max_version);
            assert_eq!(warm.entries.len(), persisted.entries.len());
            for (cached, stored) in warm.entries.iter().zip(&persisted.entries) {
                assert_eq!(
                    (&cached.key, &cached.value, cached.version, cached.deleted),
                    (&stored.key, &stored.value, stored.version, stored.deleted)
                );
            }
        }
        drop(memory);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod migration_tests {
    use super::*;
    use crate::memory::{
        MemoryBatchMutation, MemoryCommit, MemoryOutboxDeliveryAction, MemoryOutboxDeliveryOutcome,
        MemoryOutboxEffectWrite, MemoryStore, worker_namespace,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn legacy_state_migrates_ordinals_and_compacts_deletes_without_regressing_floors() {
        let root =
            std::env::temp_dir().join(format!("dd-state-migration-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let shard = StateStore::shard_index("worker", "MEMORY", "entity");
        drop(state.read(shard).await.unwrap());
        drop(state);
        let database = Builder::new_local(
            root.join(format!("shard-{shard:02}.db"))
                .to_string_lossy()
                .as_ref(),
        )
        .build()
        .await
        .unwrap();
        let conn = database.connect().unwrap();
        configure_connection(&conn).await.unwrap();
        conn.execute("DROP INDEX memory_outbox_due", ())
            .await
            .unwrap();
        conn.execute("DROP INDEX memory_outbox_entity_order", ())
            .await
            .unwrap();
        conn.execute("ALTER TABLE memory_outbox RENAME TO current_outbox", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE memory_outbox(worker TEXT NOT NULL,binding TEXT NOT NULL,entity_key TEXT NOT NULL,effect_id TEXT NOT NULL,revision INTEGER NOT NULL,kind TEXT NOT NULL,payload_blob BLOB NOT NULL,status TEXT NOT NULL,attempt_count INTEGER NOT NULL,next_attempt_at_ms INTEGER NOT NULL,PRIMARY KEY(worker,binding,entity_key,effect_id))",()).await.unwrap();
        conn.execute("DROP TABLE current_outbox", ()).await.unwrap();
        // No old index is present: migration must add the column before creating indexes.
        conn.execute("INSERT INTO memory_outbox VALUES ('worker','MEMORY','entity','legacy-z',90,'audit.order',?1,'pending',0,0)",(b"z".as_slice(),)).await.unwrap();
        conn.execute("INSERT INTO memory_outbox VALUES ('worker','MEMORY','entity','legacy-a',90,'audit.order',?1,'pending',0,0)",(b"a".as_slice(),)).await.unwrap();
        conn.execute(
            "INSERT INTO memory_state VALUES ('worker','MEMORY','entity','deleted',?1,'utf8',1,90)",
            (b"discarded".as_slice(),),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO memory_meta VALUES ('worker','MEMORY','entity',90,777)",
            (),
        )
        .await
        .unwrap();
        conn.execute("UPDATE state_floor SET version=90", ())
            .await
            .unwrap();
        conn.execute("PRAGMA user_version=0", ()).await.unwrap();
        drop(conn);
        drop(database);
        let state = StateStore::open(&root).await.unwrap();
        let memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "MEMORY");
        let snapshot = memory.snapshot(&namespace, "entity").await.unwrap();
        assert!(snapshot.entries.is_empty());
        assert_eq!(snapshot.max_version, 90);
        let conn = state.read(shard).await.unwrap();
        let mut rows = conn
            .query("SELECT COUNT(*) FROM memory_state", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        drop(rows);
        drop(conn);
        let legacy = memory
            .claim_outbox_records(&namespace, "entity", 64, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(
            legacy
                .iter()
                .map(|record| (record.effect_id.as_str(), record.ordinal))
                .collect::<Vec<_>>(),
            [("legacy-a", 0), ("legacy-z", 0)]
        );
        let delivered = legacy
            .iter()
            .map(|record| MemoryOutboxDeliveryOutcome {
                namespace: namespace.clone(),
                memory_key: "entity".into(),
                effect_id: record.effect_id.clone(),
                action: MemoryOutboxDeliveryAction::Delivered,
            })
            .collect::<Vec<_>>();
        memory
            .apply_outbox_delivery_outcomes(&delivered)
            .await
            .unwrap();
        drop(legacy);
        let lease = memory.acquire_lease(&namespace, "entity").await.unwrap();
        assert!(lease.owner_epoch() > 777);
        let result = memory
            .apply_batch(
                &namespace,
                "entity",
                MemoryCommit {
                    mutations: vec![MemoryBatchMutation {
                        key: "restored".into(),
                        value: b"live".as_slice().into(),
                        encoding: "utf8".into(),
                        deleted: false,
                    }],
                    outbox_effects: vec![
                        MemoryOutboxEffectWrite {
                            kind: "audit.order".into(),
                            payload: b"first".to_vec(),
                        },
                        MemoryOutboxEffectWrite {
                            kind: "audit.order".into(),
                            payload: b"second".to_vec(),
                        },
                    ],
                    owner_epoch: Some(lease.owner_epoch()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(result.max_version > 90);
        let claims = memory
            .claim_outbox_records(&namespace, "entity", 64, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(
            claims
                .iter()
                .map(|record| record.payload.as_slice())
                .collect::<Vec<_>>(),
            [b"first".as_slice(), b"second".as_slice()]
        );
        drop(claims);
        drop(lease);
        drop(memory);
        drop(state);
        let memory = MemoryStore::from_state(StateStore::open(&root).await.unwrap());
        assert_eq!(
            memory
                .snapshot(&namespace, "entity")
                .await
                .unwrap()
                .max_version,
            result.max_version
        );
        drop(memory);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn pipelined_hot_entity_commits_coalesce_and_preserve_linearizability() {
        let root = std::env::temp_dir().join(format!("dd-state-pipeline-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "COUNTER");

        let lease = memory.acquire_lease(&namespace, "hot").await.unwrap();
        memory
            .apply_batch(
                &namespace,
                "hot",
                MemoryCommit {
                    mutations: vec![MemoryBatchMutation {
                        key: "count".into(),
                        value: b"0".as_slice().into(),
                        encoding: "utf8".into(),
                        deleted: false,
                    }],
                    owner_epoch: Some(lease.owner_epoch()),
                    lease: Some(lease),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // Warm SnapshotCache before pipelined fan-in.
        let initial = memory.snapshot(&namespace, "hot").await.unwrap();
        assert_eq!(initial.entries[0].value.as_ref(), b"0");

        let before_groups = state.performance_snapshot().committed_groups;
        let mut tasks = Vec::new();
        for _ in 0..64 {
            let memory = memory.clone();
            let namespace = namespace.clone();
            tasks.push(tokio::spawn(async move {
                let (guard, snap, limits_valid) =
                    memory.begin_pipelined(&namespace, "hot").await.unwrap();
                assert!(limits_valid);
                let current: i64 = snap
                    .entries
                    .iter()
                    .find(|e| e.key == "count")
                    .and_then(|e| std::str::from_utf8(&e.value).ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let next = current + 1;
                let pending = memory
                    .submit_pipelined(
                        guard,
                        &namespace,
                        "hot",
                        &snap,
                        vec![MemoryBatchMutation {
                            key: "count".into(),
                            value: next.to_string().into_bytes().into(),
                            encoding: "utf8".into(),
                            deleted: false,
                        }],
                    )
                    .await
                    .unwrap();
                pending.wait().await.unwrap();
                next
            }));
        }
        // Concurrently run a read-only pipelined barrier on the same hot entity.
        let readonly_task = {
            let memory = memory.clone();
            let namespace = namespace.clone();
            tokio::spawn(async move {
                let (guard, snap, _) = memory.begin_pipelined(&namespace, "hot").await.unwrap();
                let observed: i64 = snap
                    .entries
                    .iter()
                    .find(|e| e.key == "count")
                    .and_then(|e| std::str::from_utf8(&e.value).ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                guard.finish_readonly().await.unwrap();
                observed
            })
        };

        let mut observed_values = Vec::with_capacity(64);
        for task in tasks {
            observed_values.push(task.await.unwrap());
        }
        let readonly_observed = readonly_task.await.unwrap();
        assert!((0..=64).contains(&readonly_observed));

        observed_values.sort_unstable();
        assert_eq!(observed_values, (1..=64).collect::<Vec<_>>());

        let committed_groups = state.performance_snapshot().committed_groups - before_groups;
        assert!(
            committed_groups < 64,
            "expected pipelined writes to coalesce into fewer than 64 groups, got {committed_groups}"
        );

        let warm = memory.snapshot(&namespace, "hot").await.unwrap();
        assert_eq!(warm.entries[0].value.as_ref(), b"64");
        drop(memory);
        drop(state);

        let reopened = MemoryStore::from_state(StateStore::open(&root).await.unwrap());
        let durable = reopened.snapshot(&namespace, "hot").await.unwrap();
        assert_eq!(durable.entries[0].value.as_ref(), b"64");
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn failed_pipelined_predecessor_poisons_followers_and_recovers() {
        let root = std::env::temp_dir().join(format!("dd-state-poison-{}", uuid::Uuid::new_v4()));
        let state = StateStore::open(&root).await.unwrap();
        let memory = MemoryStore::from_state(Arc::clone(&state));
        let namespace = worker_namespace("worker", "COUNTER");
        let shard = StateStore::shard_index("worker", "COUNTER", "poison");

        let lease = memory.acquire_lease(&namespace, "poison").await.unwrap();
        let seed_epoch = lease.owner_epoch();
        memory
            .apply_batch(
                &namespace,
                "poison",
                MemoryCommit {
                    mutations: vec![MemoryBatchMutation {
                        key: "count".into(),
                        value: b"10".as_slice().into(),
                        encoding: "utf8".into(),
                        deleted: false,
                    }],
                    owner_epoch: Some(seed_epoch),
                    lease: Some(lease),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let base = memory.snapshot(&namespace, "poison").await.unwrap();
        assert_eq!(base.entries[0].value.as_ref(), b"10");

        // Park the shard writer on a custom barrier so Tx1 and Tx2 queue together.
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let barrier_task = {
            let state = Arc::clone(&state);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                state
                    .write(
                        shard,
                        64,
                        WriteOptions::default(),
                        move |_conn, _version| {
                            let started = Arc::clone(&started);
                            let release = Arc::clone(&release);
                            Box::pin(async move {
                                started.notify_one();
                                release.notified().await;
                                Ok(WriteOutcome {
                                    value: (),
                                    snapshot: None,
                                })
                            })
                        },
                    )
                    .await
                    .unwrap();
            })
        };
        started.notified().await;

        // Tx1 uses stale owner_epoch = seed_epoch - 1 (will fail in SQL), advancing speculative to "11".
        let (guard1, snap1, _) = memory.begin_pipelined(&namespace, "poison").await.unwrap();
        assert_eq!(snap1.entries[0].value.as_ref(), b"10");
        let tx1_mutations = vec![MemoryBatchMutation {
            key: "count".into(),
            value: b"11".as_slice().into(),
            encoding: "utf8".into(),
            deleted: false,
        }];
        let snap_after_tx1 = Arc::new(
            snap1
                .apply_mutations_checked(&tx1_mutations, snap1.max_version + 1)
                .unwrap(),
        );
        let pending1 = state
            .submit_pipelined_memory(
                guard1,
                shard,
                256,
                MemoryWritePayload {
                    namespace: namespace.clone(),
                    worker: "worker".into(),
                    binding: "COUNTER".into(),
                    entity: "poison".into(),
                    commit: Arc::new(MemoryCommit {
                        mutations: tx1_mutations,
                        owner_epoch: Some(seed_epoch - 1),
                        ..Default::default()
                    }),
                    now_ms: 1,
                    outbox_budget: None,
                    size_validated: true,
                    pipelined: None,
                },
                snap_after_tx1,
            )
            .await
            .unwrap();

        // Tx2 observes Tx1's speculative "11" and has a valid owner_epoch,
        // but must be poisoned by Tx1's failure and never commit "12".
        let (guard2, snap2, _) = memory.begin_pipelined(&namespace, "poison").await.unwrap();
        let tx2_owner_epoch = guard2.owner_epoch();
        assert_eq!(snap2.entries[0].value.as_ref(), b"11");
        let tx2_mutations = vec![MemoryBatchMutation {
            key: "count".into(),
            value: b"12".as_slice().into(),
            encoding: "utf8".into(),
            deleted: false,
        }];
        let snap_after_tx2 = Arc::new(
            snap2
                .apply_mutations_checked(&tx2_mutations, snap2.max_version + 1)
                .unwrap(),
        );
        let pending2 = state
            .submit_pipelined_memory(
                guard2,
                shard,
                256,
                MemoryWritePayload {
                    namespace: namespace.clone(),
                    worker: "worker".into(),
                    binding: "COUNTER".into(),
                    entity: "poison".into(),
                    commit: Arc::new(MemoryCommit {
                        mutations: tx2_mutations,
                        owner_epoch: Some(tx2_owner_epoch),
                        ..Default::default()
                    }),
                    now_ms: 2,
                    outbox_budget: None,
                    size_validated: true,
                    pipelined: None,
                },
                snap_after_tx2,
            )
            .await
            .unwrap();

        release.notify_one();
        barrier_task.await.unwrap();

        let err1 = pending1
            .wait()
            .await
            .expect_err("Tx1 must fail on stale owner epoch");
        assert!(err1.to_string().contains("stale memory owner epoch"));
        let err2 = pending2
            .wait()
            .await
            .expect_err("Tx2 must be poisoned by Tx1 failure");
        assert!(
            err2.to_string()
                .contains("preceding speculative memory commit failed"),
            "unexpected Tx2 error: {err2}"
        );

        // Fresh Tx3 recovers cleanly from disk truth ("10") and commits "13".
        let (guard3, snap3, _) = memory.begin_pipelined(&namespace, "poison").await.unwrap();
        assert_eq!(snap3.entries[0].value.as_ref(), b"10");
        let pending3 = memory
            .submit_pipelined(
                guard3,
                &namespace,
                "poison",
                &snap3,
                vec![MemoryBatchMutation {
                    key: "count".into(),
                    value: b"13".as_slice().into(),
                    encoding: "utf8".into(),
                    deleted: false,
                }],
            )
            .await
            .unwrap();
        pending3.wait().await.unwrap();

        let recovered = memory.snapshot(&namespace, "poison").await.unwrap();
        assert_eq!(recovered.entries[0].value.as_ref(), b"13");
        drop(memory);
        drop(state);
        std::fs::remove_dir_all(root).unwrap();
    }
}
