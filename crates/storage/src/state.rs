use common::{PlatformError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::any::Any;
use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread::JoinHandle;
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use turso::{Builder, Connection, Database};

use crate::memory::{
    DEFAULT_OUTBOX_CLAIM_BYTE_LIMIT, MemorySnapshotChange, MemorySnapshotKey, OutboxClaimBudget,
    SnapshotCache,
};
use crate::turso_util::{
    configure_turso_connection, execute_cached, is_retryable_turso_error, query_cached, retry_busy,
};

pub const STATE_SHARDS: usize = 32;
const QUEUE_COMMANDS: usize = 4096;
const QUEUE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MANIFEST: &str = "state-layout.json";
pub(crate) const COMPLETE: &str = "state-complete";

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Manifest {
    format: u32,
    shards: usize,
    routing: String,
}

pub struct StateStore {
    shards: Vec<StateShard>,
    _lock: std::fs::File,
    owner_epoch: AtomicI64,
    leases: [Mutex<EntityLeases>; STATE_SHARDS],
    lease_admissions: Arc<Semaphore>,
    pub(crate) memory_snapshots: Arc<SnapshotCache>,
    pub(crate) outbox_claim_budget: Mutex<Arc<OutboxClaimBudget>>,
}

type EntityLeases = HashMap<(String, String), Weak<tokio::sync::Mutex<()>>>;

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
            configure_connection(&conn).await?;
            for statement in include_str!("state_schema.sql")
                .split(';')
                .filter(|sql| !sql.trim().is_empty())
            {
                conn.execute(statement, ()).await.map_err(storage_error)?;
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
        let shard_index = self.index;
        let writer_database = Arc::clone(&opened.database);
        let writer_epoch = Arc::clone(&self.epoch);
        let writer_metrics = Arc::clone(&self.metrics);
        let writer_snapshots = Arc::clone(memory_snapshots);
        let thread = std::thread::Builder::new()
            .name(format!("state-{:02}", self.index))
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("state writer runtime");
                runtime.block_on(run_writer(
                    shard_index,
                    writer_database,
                    writer_epoch,
                    writer_metrics,
                    writer_snapshots,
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

struct WriteCommand {
    operation: WriteOperation,
    reply: oneshot::Sender<Result<WriteReply>>,
    options: WriteOptions,
    queued_at: Option<Instant>,
    _bytes: OwnedSemaphorePermit,
    _command: OwnedSemaphorePermit,
}

impl WriteCommand {
    fn complete(self, result: Result<WriteReply>) {
        let Self {
            operation,
            reply,
            options,
            queued_at: _,
            _bytes: bytes,
            _command: command,
        } = self;
        // Release payloads and admission before the caller can submit another write.
        drop(operation);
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
        let mut shards = Vec::with_capacity(STATE_SHARDS);
        let memory_snapshots = Arc::new(SnapshotCache::default());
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
                configure_connection(&conn).await?;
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
                exists_on_disk: AtomicBool::new(exists_on_disk),
                outbox_state: AtomicU64::new(u64::from(has_pending_outbox)),
                init_lock: tokio::sync::Mutex::new(()),
                opened: OnceLock::new(),
                writer_lock: Mutex::new(()),
                writer: OnceLock::new(),
                bytes: Arc::new(Semaphore::new(QUEUE_BYTES)),
                commands: Arc::new(Semaphore::new(QUEUE_COMMANDS)),
                epoch: Arc::new(AtomicU64::new(0)),
                metrics: Arc::new(WriterMetrics::default()),
            });
        }
        if !converting && !root.join(COMPLETE).exists() {
            write_file_synced(&root.join(COMPLETE), b"2\n")?;
        }
        Ok(Arc::new(Self {
            shards,
            _lock: lock,
            owner_epoch: AtomicI64::new(owner_epoch),
            leases: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            lease_admissions: Arc::new(Semaphore::new(4096)),
            memory_snapshots,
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

    fn lease_shard_index(namespace: &str, entity: &str) -> usize {
        if let Ok((worker, binding)) = crate::memory::namespace_owner(namespace) {
            Self::shard_index(worker, binding, entity)
        } else {
            Self::shard_index(namespace, "", entity)
        }
    }

    fn get_or_insert_lease_mutex(
        &self,
        namespace: &str,
        entity: &str,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let shard = Self::lease_shard_index(namespace, entity);
        let key = (namespace.to_owned(), entity.to_owned());
        let mut leases = self.leases[shard]
            .lock()
            .expect("memory lease map poisoned");
        if leases.len() >= 4096 / STATE_SHARDS {
            leases.retain(|_, lease| lease.strong_count() > 0);
        }
        if let Some(mutex) = leases.get(&key).and_then(Weak::upgrade) {
            mutex
        } else {
            let mutex = Arc::new(tokio::sync::Mutex::new(()));
            leases.insert(key, Arc::downgrade(&mutex));
            mutex
        }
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
        let mutex = self.get_or_insert_lease_mutex(namespace, entity);
        let Ok(guard) = mutex.try_lock_owned() else {
            return Ok(None);
        };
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
        let mutex = self.get_or_insert_lease_mutex(namespace, entity);
        let guard = mutex.lock_owned().await;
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
                configure_connection(&conn).await?;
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
        if bytes > QUEUE_BYTES {
            return Err(PlatformError::bad_request(format!(
                "state mutation size {bytes} exceeds maximum {QUEUE_BYTES} bytes"
            )));
        }
        let sender = shard.ensure_writer(&self.memory_snapshots).await?;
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
        let (reply, completion) = oneshot::channel();
        let operation = Arc::new(operation);
        let command = WriteCommand {
            queued_at: shard
                .metrics
                .profile_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now),
            operation: Box::new(move |conn, version| {
                let operation = Arc::clone(&operation);
                Box::pin(async move {
                    operation(conn, version).await.map(|outcome| WriteOutcome {
                        value: Box::new(outcome.value) as WriteReply,
                        snapshot: outcome.snapshot,
                    })
                })
            }),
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
                configure_connection(&conn).await?;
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
                configure_connection(&conn).await?;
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
    while let Some(row) = rows.next().await.map_err(storage_error)? {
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

async fn run_writer(
    shard_index: usize,
    database: Arc<Database>,
    epoch: Arc<AtomicU64>,
    metrics: Arc<WriterMetrics>,
    snapshots: Arc<SnapshotCache>,
    mut receiver: mpsc::Receiver<WriteCommand>,
) {
    let mut conn = None;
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
        let result = commit_group(
            shard_index,
            &database,
            &mut conn,
            &metrics,
            &epoch,
            &snapshots,
            &batch,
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
                        shard_index,
                        &database,
                        &mut conn,
                        &metrics,
                        &epoch,
                        &snapshots,
                        std::slice::from_ref(&command),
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

fn invalidate_memory_snapshots(
    shard_index: usize,
    epoch: &AtomicU64,
    snapshots: &SnapshotCache,
    batch: &[WriteCommand],
) {
    // Advancing before eviction rejects old fills that reach the cache afterward.
    epoch.fetch_add(1, Ordering::AcqRel);
    if !batch
        .iter()
        .any(|command| command.options.invalidate_memory.is_some())
    {
        return;
    }
    let mut removed = Vec::with_capacity(batch.len());
    for key in batch
        .iter()
        .filter_map(|command| command.options.invalidate_memory.as_ref())
    {
        if let Some(snapshot) = snapshots.remove_in_shard(shard_index, key) {
            removed.push(snapshot);
        }
    }
    drop(removed);
}

async fn commit_group(
    shard_index: usize,
    database: &Database,
    slot: &mut Option<Connection>,
    metrics: &WriterMetrics,
    epoch: &AtomicU64,
    snapshots: &SnapshotCache,
    batch: &[WriteCommand],
) -> Result<Vec<WriteOutcome<WriteReply>>> {
    // Each attempt takes the connection and returns it unless its rollback
    // failed, so a retry after a failed rollback starts on a fresh connection.
    let slot = Cell::from_mut(slot);
    let attempts = Cell::new(0_u32);
    let result = retry_busy(
        || async {
            if attempts.replace(attempts.get() + 1) > 0 {
                metrics.busy_retries.fetch_add(1, Ordering::Relaxed);
            }
            let owned = match slot.take() {
                Some(conn) => conn,
                None => {
                    let conn = database.connect().map_err(storage_error)?;
                    configure_connection(&conn).await?;
                    conn
                }
            };
            let conn = &owned;
            let profile = metrics.profile_enabled.load(Ordering::Relaxed);
            let result: std::result::Result<Vec<WriteOutcome<WriteReply>>, WriteError> = async {
                let sql_timing = WritePhaseTiming::new(profile, &metrics.sql_us);
                if profile {
                    metrics.sql_attempts.fetch_add(1, Ordering::Relaxed);
                }
                // The floor is read inside the write lock on every attempt, so a
                // retry numbers its commands after anything committed meanwhile.
                execute_cached(conn, "BEGIN IMMEDIATE", ()).await?;
                let mut rows = query_cached(
                    conn,
                    "SELECT version FROM state_floor WHERE singleton = 1",
                    (),
                )
                .await?;
                let mut version = rows
                    .next()
                    .await?
                    .expect("state version floor")
                    .get::<i64>(0)?;
                drop(rows);
                let mut replies = Vec::with_capacity(batch.len());
                for command in batch {
                    version = version.checked_add(1).ok_or_else(|| {
                        PlatformError::runtime(format!("state version exhausted at {version}"))
                    })?;
                    replies.push((command.operation)(conn, version).await?);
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
                Ok(replies)
            }
            .await;
            if result.is_err() {
                if execute_cached(conn, "ROLLBACK", ()).await.is_err() {
                    // A failed rollback leaves the commit outcome unknown before a retry.
                    invalidate_memory_snapshots(shard_index, epoch, snapshots, batch);
                    metrics
                        .discarded_connections
                        .fetch_add(1, Ordering::Relaxed);
                    return result;
                }
                metrics.rollbacks.fetch_add(1, Ordering::Relaxed);
            }
            slot.set(Some(owned));
            result
        },
        |error| matches!(error, WriteError::Database(error) if is_retryable_turso_error(error)),
    )
    .await;
    let replies = match result {
        Ok(replies) => replies,
        Err(error) => {
            invalidate_memory_snapshots(shard_index, epoch, snapshots, batch);
            return Err(error.into());
        }
    };
    let profile = metrics.profile_enabled.load(Ordering::Relaxed);
    let _publish_timing = WritePhaseTiming::new(profile, &metrics.snapshot_publish_us);
    epoch.fetch_add(1, Ordering::AcqRel);
    let changes = batch
        .iter()
        .zip(&replies)
        .filter_map(|(command, reply)| {
            command
                .options
                .invalidate_memory
                .as_ref()
                .map(|key| (key, reply.snapshot.as_ref()))
        })
        .collect::<Vec<_>>();
    snapshots.publish_committed(shard_index, &changes);
    metrics.committed_groups.fetch_add(1, Ordering::Relaxed);
    metrics
        .committed_commands
        .fetch_add(batch.len() as u64, Ordering::Relaxed);
    Ok(replies)
}

pub(crate) async fn configure_connection(conn: &Connection) -> Result<()> {
    configure_turso_connection(conn, storage_error)?;
    conn.execute("PRAGMA synchronous = FULL", ())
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
    _guard: tokio::sync::OwnedMutexGuard<()>,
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
}
