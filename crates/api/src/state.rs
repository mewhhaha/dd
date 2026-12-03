use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, Semaphore};

use crate::deploy_tokens::DeployTokenStore;
use runtime::RuntimeService;

#[derive(Clone, Debug)]
pub struct WebSocketSession {
    pub id: String,
    pub worker_name: String,
    pub started_at: Instant,
}

const ACTIVE_REQUEST_SHARDS: usize = 32;

#[repr(align(64))]
#[derive(Default)]
struct CachePaddedAtomicUsize(AtomicUsize);

fn current_active_request_shard() -> usize {
    static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) & (ACTIVE_REQUEST_SHARDS - 1);
    }
    SHARD.with(|shard| *shard)
}

#[derive(Clone, Default)]
pub struct OperationalState {
    inner: Arc<OperationalStateInner>,
}

struct OperationalStateInner {
    draining: AtomicBool,
    shutting_down: AtomicBool,
    active_control_operations: AtomicUsize,
    drained: Notify,
    active_request_shards: [CachePaddedAtomicUsize; ACTIVE_REQUEST_SHARDS],
}

impl Default for OperationalStateInner {
    fn default() -> Self {
        Self {
            draining: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            active_control_operations: AtomicUsize::new(0),
            drained: Notify::new(),
            active_request_shards: std::array::from_fn(|_| CachePaddedAtomicUsize::default()),
        }
    }
}

impl OperationalStateInner {
    #[inline]
    fn is_draining_or_shutting_down(&self) -> bool {
        self.draining.load(Ordering::Acquire) || self.shutting_down.load(Ordering::Acquire)
    }

    fn sum_active_requests(&self) -> usize {
        self.active_request_shards
            .iter()
            .map(|shard| shard.0.load(Ordering::SeqCst))
            .sum()
    }

    #[inline]
    fn finish_request_shard(&self, shard: usize) {
        self.active_request_shards[shard]
            .0
            .fetch_sub(1, Ordering::SeqCst);
        if self.draining.load(Ordering::SeqCst) && self.sum_active_requests() == 0 {
            self.drained.notify_waiters();
        }
    }
}

pub struct ActiveRequestGuard {
    inner: Arc<OperationalStateInner>,
    shard: usize,
    active: bool,
}

pub struct ScopedActiveRequestGuard<'a> {
    inner: &'a OperationalStateInner,
    shard: usize,
    active: bool,
}

pub(crate) struct ActiveControlOperationGuard(Arc<OperationalStateInner>);

impl Drop for ActiveControlOperationGuard {
    fn drop(&mut self) {
        if self
            .0
            .active_control_operations
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.0.drained.notify_waiters();
        }
    }
}

impl OperationalState {
    pub fn is_ready(&self) -> bool {
        !self.inner.draining.load(Ordering::Acquire)
            && !self.inner.shutting_down.load(Ordering::Acquire)
    }

    pub fn is_draining(&self) -> bool {
        self.inner.draining.load(Ordering::Acquire)
    }

    pub fn is_shutting_down(&self) -> bool {
        self.inner.shutting_down.load(Ordering::Acquire)
    }

    pub fn active_requests(&self) -> usize {
        self.inner.sum_active_requests()
    }

    pub fn active_control_operations(&self) -> usize {
        self.inner.active_control_operations.load(Ordering::Acquire)
    }

    /// Called while the parent HTTP request is still counted. The resulting
    /// work guard stays with accepted control work after a client disconnects.
    pub(crate) fn retain_control_operation(&self) -> ActiveControlOperationGuard {
        self.inner
            .active_control_operations
            .fetch_add(1, Ordering::AcqRel);
        ActiveControlOperationGuard(Arc::clone(&self.inner))
    }

    pub fn try_begin_request(&self) -> Option<ActiveRequestGuard> {
        if self.inner.is_draining_or_shutting_down() {
            return None;
        }

        let shard = current_active_request_shard();
        self.inner.active_request_shards[shard]
            .0
            .fetch_add(1, Ordering::SeqCst);
        if self.inner.draining.load(Ordering::SeqCst)
            || self.inner.shutting_down.load(Ordering::SeqCst)
        {
            self.inner.finish_request_shard(shard);
            return None;
        }

        Some(ActiveRequestGuard {
            inner: Arc::clone(&self.inner),
            shard,
            active: true,
        })
    }

    /// Borrowed fast-path request guard that avoids `Arc::clone`/`Arc::drop`
    /// atomic refcount traffic on keep-alive connections.
    #[inline]
    pub fn try_begin_request_scoped(&self) -> Option<ScopedActiveRequestGuard<'_>> {
        if self.inner.is_draining_or_shutting_down() {
            return None;
        }

        let shard = current_active_request_shard();
        self.inner.active_request_shards[shard]
            .0
            .fetch_add(1, Ordering::SeqCst);
        if self.inner.draining.load(Ordering::SeqCst)
            || self.inner.shutting_down.load(Ordering::SeqCst)
        {
            self.inner.finish_request_shard(shard);
            return None;
        }

        Some(ScopedActiveRequestGuard {
            inner: &self.inner,
            shard,
            active: true,
        })
    }

    /// Keep an already-admitted upgraded connection in the drain count until
    /// its session task exits.
    pub fn try_begin_session(&self) -> Option<ActiveRequestGuard> {
        self.try_begin_request()
    }

    pub fn begin_drain(&self) {
        self.inner.draining.store(true, Ordering::SeqCst);
        if self.active_requests() == 0 {
            self.inner.drained.notify_waiters();
        }
    }

    pub fn begin_shutdown(&self) {
        self.inner.shutting_down.store(true, Ordering::SeqCst);
        self.begin_drain();
    }

    pub fn resume(&self) -> bool {
        if self.is_shutting_down() {
            return false;
        }
        self.inner.draining.store(false, Ordering::SeqCst);
        true
    }

    pub async fn wait_for_drain(&self, timeout: Duration) -> bool {
        let wait = async {
            loop {
                if self.active_requests() == 0 && self.active_control_operations() == 0 {
                    return;
                }
                let notified = self.inner.drained.notified();
                if self.active_requests() == 0 && self.active_control_operations() == 0 {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.is_ok()
    }
}

impl ActiveRequestGuard {
    pub fn finish(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        self.inner.finish_request_shard(self.shard);
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.finish();
    }
}

impl ScopedActiveRequestGuard<'_> {
    #[inline]
    pub fn finish(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        self.inner.finish_request_shard(self.shard);
    }
}

impl Drop for ScopedActiveRequestGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.finish();
    }
}

#[derive(Clone)]
pub struct ControlBodyAdmission {
    pub byte_budget: Arc<Semaphore>,
    pub max_buffered_bytes: usize,
    pub timeout: Duration,
}

impl ControlBodyAdmission {
    pub fn new(max_buffered_bytes: usize, timeout: Duration) -> common::Result<Self> {
        if max_buffered_bytes == 0 || max_buffered_bytes > u32::MAX as usize || timeout.is_zero() {
            return Err(common::PlatformError::bad_request(
                "control body byte budget and timeout must be positive; byte budget must fit u32",
            ));
        }
        Ok(Self {
            byte_budget: Arc::new(Semaphore::new(max_buffered_bytes)),
            max_buffered_bytes,
            timeout,
        })
    }
}

impl Default for ControlBodyAdmission {
    fn default() -> Self {
        let limits = crate::ServerLimits::default();
        Self::new(
            limits.max_buffered_control_body_bytes,
            limits.control_body_timeout,
        )
        .expect("valid control body limits")
    }
}

#[derive(Clone)]
pub struct AppState(Arc<AppStateInner>);

#[derive(Clone)]
#[doc(hidden)]
pub struct AppStateInner {
    pub runtime: RuntimeService,
    pub deploy_tokens: DeployTokenStore,
    pub front_cache_revalidations: Arc<Mutex<HashSet<String>>>,
    pub invoke_max_body_bytes: usize,
    pub control_body_admission: ControlBodyAdmission,
    pub public_base_domain: String,
    pub private_bearer_token: Option<String>,
    pub websocket_sessions: Arc<Mutex<HashMap<String, WebSocketSession>>>,
    pub operations: OperationalState,
}

impl AppState {
    pub fn new(
        runtime: RuntimeService,
        deploy_tokens: DeployTokenStore,
        invoke_max_body_bytes: usize,
        public_base_domain: String,
        private_bearer_token: Option<String>,
    ) -> Self {
        Self(Arc::new(AppStateInner {
            runtime,
            deploy_tokens,
            front_cache_revalidations: Arc::new(Mutex::new(HashSet::new())),
            invoke_max_body_bytes,
            control_body_admission: ControlBodyAdmission::default(),
            public_base_domain: public_base_domain.trim().to_ascii_lowercase(),
            private_bearer_token,
            websocket_sessions: Arc::new(Mutex::new(HashMap::new())),
            operations: OperationalState::default(),
        }))
    }
}

impl std::ops::Deref for AppState {
    type Target = AppStateInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for AppState {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::OperationalState;
    use std::time::Duration;

    #[tokio::test]
    async fn drain_rejects_new_requests_and_waits_for_existing_request() {
        let state = OperationalState::default();
        let guard = state.try_begin_request().expect("request should start");
        state.begin_drain();
        assert!(!state.is_ready());
        assert!(state.try_begin_request().is_none());
        assert!(!state.wait_for_drain(Duration::from_millis(1)).await);
        drop(guard);
        assert!(state.wait_for_drain(Duration::from_secs(1)).await);
        assert!(state.resume());
        assert!(state.is_ready());
    }

    #[tokio::test]
    async fn upgraded_session_remains_part_of_bounded_drain() {
        let state = OperationalState::default();
        let session = state.try_begin_session().expect("session should start");
        state.begin_drain();
        assert!(!state.wait_for_drain(Duration::from_millis(1)).await);
        drop(session);
        assert!(state.wait_for_drain(Duration::from_secs(1)).await);
    }

    #[tokio::test]
    async fn detached_control_work_remains_in_drain_after_request_disconnects() {
        let state = OperationalState::default();
        let request = state.try_begin_request().unwrap();
        let work = state.retain_control_operation();
        drop(request);
        state.begin_drain();
        assert_eq!(state.active_requests(), 0);
        assert_eq!(state.active_control_operations(), 1);
        assert!(!state.wait_for_drain(Duration::from_millis(1)).await);
        drop(work);
        assert!(state.wait_for_drain(Duration::from_secs(1)).await);
    }

    #[test]
    fn shutdown_cannot_be_resumed() {
        let state = OperationalState::default();
        state.begin_shutdown();
        assert!(!state.resume());
        assert!(state.is_shutting_down());
        assert!(!state.is_ready());
    }
}
