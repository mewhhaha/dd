use common::{PlatformError, Result};
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLockWriteGuard};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;
use turso::{Connection, IntoParams, Row, Rows};

const BUSY_TIMEOUT: Duration = Duration::from_millis(5_000);
/// Each attempt already waits up to `BUSY_TIMEOUT` inside Turso, so this bounds
/// how long one unit of work can stall before the store reports itself
/// unavailable.
const MAX_BUSY_ATTEMPTS: u32 = 8;
const BUSY_BACKOFF_STEP: Duration = Duration::from_millis(5);
const MAX_INLINE_IO_STEPS: usize = 32;
static STORAGE_RETRY_COUNT: AtomicU64 = AtomicU64::new(0);

/// Number of in-memory lock stripes for caches, entity leases, and counters,
/// decoupled from on-disk SQLite shard count (`STATE_SHARDS`).
pub(crate) const CACHE_SHARDS: usize = 32;

/// Cache-line-padded atomic counter used for read-mostly per-shard invalidation
/// epochs so concurrent readers across cores keep the line in MESI Shared state.
#[repr(align(64))]
pub(crate) struct AlignedAtomicU64(AtomicU64);

impl AlignedAtomicU64 {
    pub(crate) const fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }

    #[inline]
    pub(crate) fn load(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }

    #[inline]
    pub(crate) fn bump_release(&self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}

impl Default for AlignedAtomicU64 {
    fn default() -> Self {
        Self::new(1)
    }
}

/// Write guard that atomically increments a shard's invalidation epoch with
/// `Release` ordering while still holding the exclusive `RwLockWriteGuard`.
/// Any reader that observes `epoch` while holding the matching `RwLockReadGuard`
/// and later validates `shard_epoch.load(Acquire) == epoch` is strictly
/// linearizable with every shard mutation.
pub(crate) struct EpochWriteGuard<'a, T> {
    guard: RwLockWriteGuard<'a, T>,
    epoch: &'a AlignedAtomicU64,
}

impl<'a, T> EpochWriteGuard<'a, T> {
    #[inline]
    pub(crate) fn new(guard: RwLockWriteGuard<'a, T>, epoch: &'a AlignedAtomicU64) -> Self {
        Self { guard, epoch }
    }
}

impl<T> Deref for EpochWriteGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<T> DerefMut for EpochWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl<T> Drop for EpochWriteGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        // Runs before field `guard` is dropped, so the epoch increment happens
        // under the exclusive shard write lock.
        self.epoch.bump_release();
    }
}

/// Fast non-cryptographic FNV-1a hash for in-memory shard striping.
#[inline]
pub(crate) fn cache_shard_2(a: &str, b: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [a.as_bytes(), b.as_bytes()] {
        for &byte in part {
            h ^= u64::from(byte);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    ((h ^ (h >> 32)) as usize) & (CACHE_SHARDS - 1)
}

#[inline]
pub(crate) fn cache_shard_3(a: &str, b: &str, c: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for part in [a.as_bytes(), b.as_bytes(), c.as_bytes()] {
        for &byte in part {
            h ^= u64::from(byte);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    ((h ^ (h >> 32)) as usize) & (CACHE_SHARDS - 1)
}

struct LocalWake {
    woken: AtomicBool,
    in_poll: AtomicBool,
    parent: Mutex<Waker>,
}

impl Wake for LocalWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::SeqCst);
        if !self.in_poll.load(Ordering::SeqCst) {
            self.parent
                .lock()
                .expect("local wake parent lock poisoned")
                .wake_by_ref();
        }
    }
}

struct DriveLocal<F> {
    fut: F,
    wake: Option<Arc<LocalWake>>,
}

impl<F: Future> Future for DriveLocal<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `fut` is structurally pinned, `wake` is Unpin.
        let this = unsafe { self.get_unchecked_mut() };
        let wake = this.wake.get_or_insert_with(|| {
            Arc::new(LocalWake {
                woken: AtomicBool::new(false),
                in_poll: AtomicBool::new(false),
                parent: Mutex::new(cx.waker().clone()),
            })
        });
        {
            let mut parent = wake.parent.lock().expect("local wake parent lock poisoned");
            if !parent.will_wake(cx.waker()) {
                *parent = cx.waker().clone();
            }
        }
        let sub_waker = Waker::from(Arc::clone(wake));
        let mut sub_cx = Context::from_waker(&sub_waker);
        let mut fut = unsafe { Pin::new_unchecked(&mut this.fut) };

        for _ in 0..MAX_INLINE_IO_STEPS {
            wake.woken.store(false, Ordering::SeqCst);
            wake.in_poll.store(true, Ordering::SeqCst);
            let poll = fut.as_mut().poll(&mut sub_cx);
            wake.in_poll.store(false, Ordering::SeqCst);
            match poll {
                Poll::Ready(output) => return Poll::Ready(output),
                Poll::Pending => {
                    if !wake.woken.swap(false, Ordering::SeqCst) {
                        return Poll::Pending;
                    }
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Drive a local Turso future inline across synchronous `UnixIO` `Poll::Pending`
/// yields (up to `MAX_INLINE_IO_STEPS` steps per outer poll), avoiding repeated
/// Tokio / `dd_v8` event-loop bounces for page-cached local SQLite operations.
pub(crate) fn drive_local<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    DriveLocal { fut, wake: None }
}

/// Wrapper around [`turso::Rows`] whose [`next`](Self::next) drives synchronous
/// local I/O steps inline instead of bouncing `Poll::Pending` per B-tree page.
pub(crate) struct FastRows {
    rows: Rows,
    wake: Option<Arc<LocalWake>>,
}

impl FastRows {
    pub(crate) fn new(rows: Rows) -> Self {
        Self { rows, wake: None }
    }

    pub(crate) async fn next(&mut self) -> turso::Result<Option<Row>> {
        let wake = self.wake.take();
        let mut driver = DriveLocal {
            fut: self.rows.next(),
            wake,
        };
        let out = std::future::poll_fn(|cx| {
            // SAFETY: `driver` is stack-local and never moved after pinning.
            unsafe { Pin::new_unchecked(&mut driver) }.poll(cx)
        })
        .await;
        self.wake = driver.wake;
        out
    }
}

pub(crate) fn configure_turso_connection(
    conn: &Connection,
    map_error: impl FnOnce(turso::Error) -> PlatformError,
) -> Result<()> {
    conn.busy_timeout(BUSY_TIMEOUT).map_err(map_error)?;
    Ok(())
}

/// Query using Turso's per-connection prepared-statement cache.
///
/// Requiring a static SQL string keeps generated selectors and variable-sized
/// `IN` queries from growing the cache without bound.
pub(crate) async fn query_cached(
    conn: &Connection,
    sql: &'static str,
    params: impl IntoParams,
) -> turso::Result<FastRows> {
    let mut statement = drive_local(conn.prepare_cached(sql)).await?;
    let rows = drive_local(statement.query(params)).await?;
    Ok(FastRows::new(rows))
}

/// Execute using Turso's per-connection prepared-statement cache.
///
/// See [`query_cached`] for why this accepts only static SQL.
pub(crate) async fn execute_cached(
    conn: &Connection,
    sql: &'static str,
    params: impl IntoParams,
) -> turso::Result<u64> {
    let mut statement = drive_local(conn.prepare_cached(sql)).await?;
    drive_local(statement.execute(params)).await
}

pub(crate) async fn ensure_storage_migration_table(conn: &Connection) -> turso::Result<()> {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS dd_storage_schema_migrations (
           component TEXT NOT NULL,
           version INTEGER NOT NULL,
           applied_at_ms INTEGER NOT NULL,
           PRIMARY KEY (component, version)
         )",
        (),
    )
    .await?;
    Ok(())
}

pub(crate) async fn storage_schema_version(
    conn: &Connection,
    component: &str,
) -> turso::Result<i64> {
    let mut rows = query_cached(
        conn,
        "SELECT COALESCE(MAX(version), 0)
         FROM dd_storage_schema_migrations
         WHERE component = ?1",
        (component,),
    )
    .await?;
    let version = rows
        .next()
        .await?
        .map(|row| row.get::<i64>(0))
        .transpose()?
        .unwrap_or(0);
    Ok(version)
}

pub(crate) async fn record_storage_schema_version(
    conn: &Connection,
    component: &str,
    version: i64,
    applied_at_ms: i64,
) -> turso::Result<()> {
    execute_cached(
        conn,
        "INSERT INTO dd_storage_schema_migrations (component, version, applied_at_ms)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(component, version) DO NOTHING",
        (component, version, applied_at_ms),
    )
    .await?;
    Ok(())
}

/// Runs `attempt` until it succeeds, fails with an error `is_busy` rejects, or
/// has run `MAX_BUSY_ATTEMPTS` times, sleeping a little longer before each
/// retry.
///
/// Each call of `attempt` is the whole unit of work. A transaction begins,
/// reads, writes and commits inside it, and rolls back before returning an
/// error, so a retry re-reads everything the commit depends on, such as a
/// version floor.
pub(crate) async fn retry_busy<T, E, Fut>(
    mut attempt: impl FnMut() -> Fut,
    is_busy: impl Fn(&E) -> bool,
) -> std::result::Result<T, E>
where
    Fut: Future<Output = std::result::Result<T, E>>,
{
    let mut retries = 0;
    loop {
        match attempt().await {
            Err(error) if is_busy(&error) && retries + 1 < MAX_BUSY_ATTEMPTS => {
                retries += 1;
                STORAGE_RETRY_COUNT.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(BUSY_BACKOFF_STEP * retries).await;
            }
            result => return result,
        }
    }
}

pub fn storage_retry_count() -> u64 {
    STORAGE_RETRY_COUNT.load(Ordering::Relaxed)
}

pub(crate) async fn checkpoint_database(database: &turso::Database) -> turso::Result<()> {
    let conn = database.connect()?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
    while let Some(row) = rows.next().await? {
        let busy = row.get::<i64>(0)?;
        if busy != 0 {
            return Err(turso::Error::Busy(
                "database checkpoint could not acquire every writer lock".to_string(),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn health_check_database(database: &turso::Database) -> turso::Result<()> {
    let conn = database.connect()?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    let mut rows = conn.query("SELECT 1", ()).await?;
    let Some(row) = rows.next().await? else {
        return Err(turso::Error::Error(
            "database health query returned no rows".to_string(),
        ));
    };
    let _: i64 = row.get(0)?;
    Ok(())
}

pub(crate) fn is_retryable_turso_error(error: &turso::Error) -> bool {
    matches!(error, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_structured_busy_errors_are_retryable() {
        assert!(is_retryable_turso_error(&turso::Error::Busy(
            "database is locked".to_string()
        )));
        assert!(is_retryable_turso_error(&turso::Error::BusySnapshot(
            "snapshot conflict".to_string()
        )));
        assert!(!is_retryable_turso_error(&turso::Error::Error(
            "worker reported a busy conflict".to_string()
        )));
        assert!(!is_retryable_turso_error(&turso::Error::Constraint(
            "conflict".to_string()
        )));
    }

    #[tokio::test]
    async fn busy_retries_rerun_the_whole_attempt_within_the_limit() {
        let attempts = std::cell::Cell::new(0);
        let recovered = retry_busy(
            || async {
                attempts.set(attempts.get() + 1);
                if attempts.get() < 3 {
                    return Err(turso::Error::Busy("database is locked".to_string()));
                }
                Ok(attempts.get())
            },
            is_retryable_turso_error,
        )
        .await;
        assert_eq!(recovered.unwrap(), 3);

        attempts.set(0);
        let exhausted: turso::Result<()> = retry_busy(
            || async {
                attempts.set(attempts.get() + 1);
                Err(turso::Error::Busy("database is locked".to_string()))
            },
            is_retryable_turso_error,
        )
        .await;
        assert!(matches!(exhausted, Err(turso::Error::Busy(_))));
        assert_eq!(attempts.get(), MAX_BUSY_ATTEMPTS);

        attempts.set(0);
        let rejected: turso::Result<()> = retry_busy(
            || async {
                attempts.set(attempts.get() + 1);
                Err(turso::Error::Constraint("conflict".to_string()))
            },
            is_retryable_turso_error,
        )
        .await;
        assert!(matches!(rejected, Err(turso::Error::Constraint(_))));
        assert_eq!(attempts.get(), 1);
    }

    #[test]
    fn drive_local_completes_self_waking_steps_in_one_outer_poll() {
        struct SelfWaking {
            remaining: usize,
        }
        impl Future for SelfWaking {
            type Output = usize;
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
                if self.remaining == 0 {
                    return Poll::Ready(42);
                }
                self.remaining -= 1;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
        let mut fut = std::pin::pin!(drive_local(SelfWaking { remaining: 8 }));
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(42));
    }

    #[test]
    fn drive_local_yields_when_step_budget_is_exceeded() {
        struct AlwaysSelfWaking;
        impl Future for AlwaysSelfWaking {
            type Output = ();
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
        let mut fut = std::pin::pin!(drive_local(AlwaysSelfWaking));
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
    }
}
