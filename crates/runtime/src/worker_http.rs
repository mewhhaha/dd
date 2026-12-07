//! Per-runtime HTTP/1 connection lanes across multi-isolate worker executors.
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

const MAX_CONNECTIONS_PER_LANE: usize = 64;
const LANE_PROBE_INTERVAL: Duration = Duration::from_millis(10);
const LANE_PROBE_TIMEOUT: Duration = Duration::from_millis(12);
const LANE_PROBE_MISSES_BEFORE_UNHEALTHY: u8 = 3;

/// Collects current request headers, reusing a parked worker's strings when available.
pub fn take_request_strings() -> (String, String, String) {
    crate::service::local_execution::take_request_strings()
}

pub fn collect_request_headers<'a, E>(
    headers: impl Iterator<Item = std::result::Result<(&'a str, &'a str), E>>,
) -> std::result::Result<Vec<(String, String)>, E> {
    let mut result = crate::service::local_execution::take_request_header_buffer()
        .unwrap_or_else(|| Vec::with_capacity(headers.size_hint().0));
    let mut used = 0;
    for pair in headers {
        let (name, value) = pair?;
        if let Some((name_buffer, value_buffer)) = result.get_mut(used) {
            name_buffer.push_str(name);
            value_buffer.push_str(value);
        } else {
            result.push((name.to_owned(), value.to_owned()));
        }
        used += 1;
    }
    result.truncate(used);
    Ok(result)
}

/// Collects current request headers, lowercasing ASCII header names in place
/// while reusing a parked worker's string buffers when available.
pub fn collect_request_headers_lowercase<'a>(
    headers: impl Iterator<Item = (&'a str, &'a str)>,
) -> Vec<(String, String)> {
    let mut result = crate::service::local_execution::take_request_header_buffer()
        .unwrap_or_else(|| Vec::with_capacity(headers.size_hint().0));
    let mut used = 0;
    for (name, value) in headers {
        if let Some((name_buffer, value_buffer)) = result.get_mut(used) {
            name_buffer.push_str(name);
            name_buffer.make_ascii_lowercase();
            value_buffer.push_str(value);
        } else {
            result.push((name.to_ascii_lowercase(), value.to_owned()));
        }
        used += 1;
    }
    result.truncate(used);
    result
}

pub struct WorkerRetirement(Pin<Box<dyn Future<Output = ()> + Send>>);

impl WorkerRetirement {
    pub(crate) fn new(mut shutdown: watch::Receiver<()>) -> Self {
        Self(Box::pin(async move {
            let _ = shutdown.changed().await;
        }))
    }

    pub fn poll(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

pub fn poll_connection(
    conn_id: u64,
    cx: &mut std::task::Context<'_>,
    poll: impl FnMut(&mut std::task::Context<'_>) -> std::task::Poll<()>,
    retire: impl FnOnce(WorkerRetirement),
) -> std::task::Poll<()> {
    crate::service::local_execution::poll_connection(conn_id, cx, poll, retire)
}

struct WorkerLaneEntry {
    lanes: Vec<Weak<WorkerLane>>,
    rr_cursor: usize,
    pending_rebalances: usize,
    topology: watch::Sender<usize>,
}

struct ExecutorProbe {
    runtime_id: tokio::runtime::Id,
    registry: Arc<Mutex<WorkerHttpLanesState>>,
    handle: Handle,
    active_connections: AtomicUsize,
    progress: Arc<AtomicU64>,
    retired: AtomicBool,
    probe_active: AtomicBool,
    stalled: AtomicBool,
    unhealthy_tx: watch::Sender<u64>,
}

impl ExecutorProbe {
    fn new(
        runtime_id: tokio::runtime::Id,
        registry: Arc<Mutex<WorkerHttpLanesState>>,
        handle: Handle,
    ) -> Arc<Self> {
        let (unhealthy_tx, _) = watch::channel(0u64);
        Arc::new(Self {
            runtime_id,
            registry,
            handle,
            active_connections: AtomicUsize::new(0),
            progress: Arc::new(AtomicU64::new(0)),
            retired: AtomicBool::new(false),
            probe_active: AtomicBool::new(false),
            stalled: AtomicBool::new(false),
            unhealthy_tx,
        })
    }

    fn ensure_probe(self: &Arc<Self>, home_executor: &Handle) {
        if self.probe_active.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(self);
        home_executor.spawn(async move {
            let mut consecutive_misses = 0u8;
            let mut last_progress = weak
                .upgrade()
                .map_or(0, |probe| probe.progress.load(Ordering::Acquire));
            loop {
                tokio::time::sleep(LANE_PROBE_INTERVAL).await;
                let Some(probe_state) = weak.upgrade() else {
                    return;
                };
                if probe_state.retired.load(Ordering::Acquire) {
                    probe_state.probe_active.store(false, Ordering::Release);
                    return;
                }
                if probe_state.active_connections.load(Ordering::Acquire) == 0
                    && !probe_state.stalled.load(Ordering::Acquire)
                {
                    probe_state.probe_active.store(false, Ordering::Release);
                    if (probe_state.active_connections.load(Ordering::Acquire) == 0
                        && !probe_state.stalled.load(Ordering::Acquire))
                        || probe_state.probe_active.swap(true, Ordering::AcqRel)
                    {
                        return;
                    }
                }
                let current_progress = probe_state.progress.load(Ordering::Acquire);
                let healthy = if current_progress != last_progress {
                    last_progress = current_progress;
                    true
                } else {
                    let probe = probe_state.handle.spawn(async {});
                    let abort_handle = probe.abort_handle();
                    let ok = matches!(
                        tokio::time::timeout(LANE_PROBE_TIMEOUT, probe).await,
                        Ok(Ok(()))
                    );
                    if !ok {
                        abort_handle.abort();
                    }
                    ok
                };
                if healthy {
                    consecutive_misses = 0;
                    if probe_state.stalled.swap(false, Ordering::AcqRel) {
                        // A previously stalled executor recovered; wake topology watchers
                        // so connections can rebalance back onto it.
                        if let Ok(state) = probe_state.registry.lock() {
                            state
                                .shared_topology
                                .send_modify(|n| *n = n.wrapping_add(0));
                            for entry in state.by_worker.values() {
                                if entry.lanes.iter().any(|w| {
                                    w.upgrade()
                                        .is_some_and(|l| l.runtime_id == probe_state.runtime_id)
                                }) {
                                    entry.topology.send_modify(|n| *n = n.wrapping_add(0));
                                }
                            }
                        }
                    }
                } else {
                    consecutive_misses = consecutive_misses.saturating_add(1);
                    if consecutive_misses >= LANE_PROBE_MISSES_BEFORE_UNHEALTHY {
                        probe_state.stalled.store(true, Ordering::Release);
                        probe_state.unhealthy_tx.send_modify(|seq| {
                            *seq = seq.wrapping_add(1);
                        });
                    }
                }
            }
        });
    }
}

struct SharedExecutorLane {
    lane: Arc<WorkerLane>,
    probe: Arc<ExecutorProbe>,
    live_workers: usize,
}

struct WorkerHttpLanesState {
    by_worker: HashMap<Arc<str>, WorkerLaneEntry>,
    shared_by_runtime: HashMap<tokio::runtime::Id, SharedExecutorLane>,
    shared_rr_cursor: usize,
    shared_pending_rebalances: usize,
    shared_topology: watch::Sender<usize>,
}

impl Default for WorkerHttpLanesState {
    fn default() -> Self {
        Self {
            by_worker: HashMap::new(),
            shared_by_runtime: HashMap::new(),
            shared_rr_cursor: 0,
            shared_pending_rebalances: 0,
            shared_topology: watch::channel(0usize).0,
        }
    }
}

/// Scoped per `RuntimeService` so independent runtime instances never share
/// or collide on worker lane leases.
#[derive(Clone, Default)]
pub(crate) struct WorkerHttpLanes {
    inner: Arc<Mutex<WorkerHttpLanesState>>,
}

pub(crate) struct WorkerLane {
    worker: Arc<str>,
    is_shared: bool,
    runtime_id: tokio::runtime::Id,
    registry: Arc<Mutex<WorkerHttpLanesState>>,
    handle: Handle,
    probe: Arc<ExecutorProbe>,
    slot: Arc<Semaphore>,
    active_connections: AtomicUsize,
    retired: AtomicBool,
    retired_tx: watch::Sender<bool>,
}

impl WorkerLane {
    fn retire(self: &Arc<Self>) {
        if self.retired.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.retired_tx.send(true);
        let mut stale = Vec::new();
        let mut retired_shared: Option<(Arc<WorkerLane>, Arc<ExecutorProbe>)> = None;
        if !self.is_shared
            && let Ok(mut state) = self.registry.lock()
        {
            if let Some(entry) = state.by_worker.get_mut(&self.worker) {
                entry.lanes.retain(|weak| match weak.upgrade() {
                    Some(lane) => {
                        let keep = !Arc::ptr_eq(&lane, self) && !*lane.retired_tx.borrow();
                        stale.push(lane);
                        keep
                    }
                    None => false,
                });
                let len = entry.lanes.len();
                entry.topology.send_replace(len);
                if len == 0 {
                    state.by_worker.remove(&self.worker);
                }
            }
            let remove_shared =
                if let Some(shared) = state.shared_by_runtime.get_mut(&self.runtime_id) {
                    shared.live_workers = shared.live_workers.saturating_sub(1);
                    shared.live_workers == 0
                } else {
                    false
                };
            if remove_shared
                && let Some(shared) = state.shared_by_runtime.remove(&self.runtime_id)
            {
                let len = state.shared_by_runtime.len();
                state.shared_topology.send_replace(len);
                retired_shared = Some((shared.lane, shared.probe));
            }
        }
        drop(stale);
        if let Some((shared, probe)) = retired_shared {
            probe.retired.store(true, Ordering::Release);
            shared.retired.store(true, Ordering::Release);
            let _ = shared.retired_tx.send(true);
        }
    }
}

/// RAII owner handle held by the isolate thread. Dropping it immediately
/// retires the lane and wakes all active [`WorkerLaneLease`]s even while
/// connections still hold strong references to the underlying [`WorkerLane`].
pub(crate) struct WorkerLaneGuard {
    lane: Arc<WorkerLane>,
}

impl Drop for WorkerLaneGuard {
    fn drop(&mut self) {
        self.lane.retire();
    }
}

impl Drop for WorkerLane {
    fn drop(&mut self) {
        let _ = self.retired_tx.send(true);
        if self.is_shared {
            return;
        }
        if let Ok(mut state) = self.registry.lock()
            && let Some(entry) = state.by_worker.get_mut(&self.worker)
        {
            entry.lanes.retain(|lane| lane.strong_count() > 0);
            let len = entry.lanes.len();
            entry.topology.send_replace(len);
            if len == 0 {
                state.by_worker.remove(&self.worker);
            }
        }
    }
}

/// Active connection lease onto one specific isolate's HTTP executor lane.
pub struct WorkerLaneLease {
    lane: Arc<WorkerLane>,
    _permit: OwnedSemaphorePermit,
    retired_rx: watch::Receiver<bool>,
    unhealthy_rx: watch::Receiver<u64>,
    topology_rx: watch::Receiver<usize>,
    counted: bool,
}

/// Control signal observed by a connection leased onto a worker isolate lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerLaneEvent {
    Retired,
    Rebalance,
    Unhealthy,
}

impl WorkerLaneLease {
    #[inline]
    pub fn handle(&self) -> &Handle {
        &self.lane.handle
    }

    /// Starts the shared per-executor liveness probe on `home_executor` if not
    /// already running for this executor thread.
    pub fn ensure_probe(&self, home_executor: &Handle) {
        self.lane.probe.ensure_probe(home_executor);
    }

    /// Returns the shared per-executor progress counter bumped whenever an
    /// HTTP connection poll makes forward progress on this executor thread.
    #[inline]
    pub fn progress_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.lane.probe.progress)
    }

    /// Waits for retirement, scale-up rebalancing, or a liveness stall on this
    /// lane.
    pub async fn wait_event(&mut self) -> WorkerLaneEvent {
        loop {
            if *self.retired_rx.borrow() {
                return WorkerLaneEvent::Retired;
            }
            tokio::select! {
                res = self.retired_rx.changed() => {
                    if res.is_err() || *self.retired_rx.borrow() {
                        return WorkerLaneEvent::Retired;
                    }
                }
                res = self.unhealthy_rx.changed() => {
                    if res.is_ok() {
                        return WorkerLaneEvent::Unhealthy;
                    }
                }
                res = self.topology_rx.changed() => {
                    if res.is_ok() && self.try_claim_rebalance() {
                        return WorkerLaneEvent::Rebalance;
                    }
                }
            }
        }
    }

    fn try_claim_rebalance(&mut self) -> bool {
        if !self.counted {
            return false;
        }
        let Ok(mut state) = self.lane.registry.lock() else {
            return false;
        };
        if self.lane.is_shared {
            let mut live_count = 0usize;
            let mut total_active = 0usize;
            for shared in state.shared_by_runtime.values() {
                if !*shared.lane.retired_tx.borrow()
                    && !shared.probe.stalled.load(Ordering::Acquire)
                {
                    live_count += 1;
                    total_active += shared.lane.active_connections.load(Ordering::Acquire);
                }
            }
            if live_count <= 1 {
                return false;
            }
            let mine = self.lane.active_connections.load(Ordering::Acquire);
            let fair_target = total_active
                .saturating_add(state.shared_pending_rebalances)
                .div_ceil(live_count);
            if mine > fair_target {
                self.counted = false;
                self.lane.active_connections.fetch_sub(1, Ordering::AcqRel);
                self.lane
                    .probe
                    .active_connections
                    .fetch_sub(1, Ordering::AcqRel);
                state.shared_pending_rebalances = state.shared_pending_rebalances.saturating_add(1);
                return true;
            }
            return false;
        }
        let Some(entry) = state.by_worker.get_mut(&self.lane.worker) else {
            return false;
        };
        entry.lanes.retain(|lane| lane.strong_count() > 0);
        let mut live_count = 0usize;
        let mut total_active = 0usize;
        for weak in &entry.lanes {
            if let Some(lane) = weak.upgrade()
                && !lane.probe.stalled.load(Ordering::Acquire)
            {
                let active = lane.active_connections.load(Ordering::Acquire);
                live_count += 1;
                total_active += active;
            }
        }
        if live_count <= 1 {
            return false;
        }
        let mine = self.lane.active_connections.load(Ordering::Acquire);
        let fair_target = total_active
            .saturating_add(entry.pending_rebalances)
            .div_ceil(live_count);
        if mine > fair_target {
            self.counted = false;
            self.lane.active_connections.fetch_sub(1, Ordering::AcqRel);
            self.lane
                .probe
                .active_connections
                .fetch_sub(1, Ordering::AcqRel);
            entry.pending_rebalances = entry.pending_rebalances.saturating_add(1);
            return true;
        }
        false
    }
}

impl Drop for WorkerLaneLease {
    fn drop(&mut self) {
        if self.counted {
            self.counted = false;
            self.lane.active_connections.fetch_sub(1, Ordering::AcqRel);
            self.lane
                .probe
                .active_connections
                .fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl WorkerHttpLanes {
    pub(crate) fn ready(&self, worker: &str) -> WorkerLaneGuard {
        let worker_arc: Arc<str> = Arc::from(worker);
        let handle = Handle::current();
        let runtime_id = handle.id();
        let (retired_tx, _) = watch::channel(false);
        let mut state = self.inner.lock().expect("HTTP lane mutex poisoned");
        let mut added_shared = false;
        let probe = {
            let shared = state
                .shared_by_runtime
                .entry(runtime_id)
                .and_modify(|shared| {
                    shared.live_workers = shared.live_workers.saturating_add(1);
                })
                .or_insert_with(|| {
                    added_shared = true;
                    let probe =
                        ExecutorProbe::new(runtime_id, Arc::clone(&self.inner), handle.clone());
                    let (shared_retired_tx, _) = watch::channel(false);
                    SharedExecutorLane {
                        lane: Arc::new(WorkerLane {
                            worker: Arc::from("__shared__"),
                            is_shared: true,
                            runtime_id,
                            registry: Arc::clone(&self.inner),
                            handle: handle.clone(),
                            probe: Arc::clone(&probe),
                            slot: Arc::new(Semaphore::new(MAX_CONNECTIONS_PER_LANE)),
                            active_connections: AtomicUsize::new(0),
                            retired: AtomicBool::new(false),
                            retired_tx: shared_retired_tx,
                        }),
                        probe,
                        live_workers: 1,
                    }
                });
            Arc::clone(&shared.probe)
        };
        if added_shared {
            let shared_len = state.shared_by_runtime.len();
            if shared_len <= 1 {
                state.shared_pending_rebalances = 0;
            }
            state.shared_topology.send_replace(shared_len);
        }
        let lane = Arc::new(WorkerLane {
            worker: Arc::clone(&worker_arc),
            is_shared: false,
            runtime_id,
            registry: Arc::clone(&self.inner),
            handle,
            probe,
            slot: Arc::new(Semaphore::new(MAX_CONNECTIONS_PER_LANE)),
            active_connections: AtomicUsize::new(0),
            retired: AtomicBool::new(false),
            retired_tx,
        });
        let entry = state
            .by_worker
            .entry(worker_arc)
            .or_insert_with(|| WorkerLaneEntry {
                lanes: Vec::with_capacity(4),
                rr_cursor: 0,
                pending_rebalances: 0,
                topology: watch::channel(0usize).0,
            });
        entry.lanes.retain(|existing| existing.strong_count() > 0);
        entry.lanes.push(Arc::downgrade(&lane));
        let len = entry.lanes.len();
        if len <= 1 {
            entry.pending_rebalances = 0;
        }
        entry.topology.send_replace(len);
        WorkerLaneGuard { lane }
    }

    pub(crate) fn active_connections(&self, worker: &str) -> usize {
        let Ok(state) = self.inner.lock() else {
            return 0;
        };
        let Some(entry) = state.by_worker.get(worker) else {
            return 0;
        };
        let mut total = 0usize;
        for weak in &entry.lanes {
            if let Some(lane) = weak.upgrade()
                && !*lane.retired_tx.borrow()
                && !lane.probe.stalled.load(Ordering::Acquire)
            {
                total = total.saturating_add(lane.active_connections.load(Ordering::Acquire));
            }
        }
        total
    }

    pub(crate) fn lease(&self, worker: &str) -> Option<WorkerLaneLease> {
        // Release the registry lock before any upgraded `Arc<WorkerLane>` can
        // drop, because `WorkerLane::drop` reacquires `self.inner` if the
        // worker concurrently dropped its owner Arc.
        let (candidates, topology_rx) = {
            let mut state = self.inner.lock().ok()?;
            let entry = state.by_worker.get_mut(worker)?;
            entry.lanes.retain(|existing| existing.strong_count() > 0);
            if entry.lanes.is_empty() {
                return None;
            }
            let len = entry.lanes.len();
            let start = entry.rr_cursor % len;
            entry.rr_cursor = entry.rr_cursor.wrapping_add(1);
            entry.pending_rebalances = entry.pending_rebalances.saturating_sub(1);
            let mut upgraded = Vec::with_capacity(len);
            for offset in 0..len {
                let idx = (start + offset) % len;
                if let Some(lane) = entry.lanes[idx].upgrade() {
                    let load = lane.active_connections.load(Ordering::Acquire);
                    upgraded.push((load, lane));
                }
            }
            (upgraded, entry.topology.subscribe())
        };
        Self::select_lease(candidates, topology_rx)
    }

    /// Leases a shared per-executor HTTP lane for multi-host keep-alive
    /// connections so requests targeting any co-located worker execute inline
    /// with zero cross-thread hops.
    pub(crate) fn lease_any(&self) -> Option<WorkerLaneLease> {
        let (candidates, topology_rx) = {
            let mut state = self.inner.lock().ok()?;
            if state.shared_by_runtime.is_empty() {
                return None;
            }
            let all: Vec<Arc<WorkerLane>> = state
                .shared_by_runtime
                .values()
                .map(|shared| Arc::clone(&shared.lane))
                .collect();
            let len = all.len();
            let start = state.shared_rr_cursor % len;
            state.shared_rr_cursor = state.shared_rr_cursor.wrapping_add(1);
            state.shared_pending_rebalances = state.shared_pending_rebalances.saturating_sub(1);
            let mut upgraded = Vec::with_capacity(len);
            for offset in 0..len {
                let lane = Arc::clone(&all[(start + offset) % len]);
                let load = lane.active_connections.load(Ordering::Acquire);
                upgraded.push((load, lane));
            }
            (upgraded, state.shared_topology.subscribe())
        };
        Self::select_lease(candidates, topology_rx)
    }

    fn select_lease(
        mut candidates: Vec<(usize, Arc<WorkerLane>)>,
        topology_rx: watch::Receiver<usize>,
    ) -> Option<WorkerLaneLease> {
        if candidates.is_empty() {
            return None;
        }
        // Sort by least active connections (preserving round-robin tie-break order).
        candidates.sort_by_key(|(load, _)| *load);
        for (_, lane) in candidates {
            if *lane.retired_tx.borrow() || lane.probe.stalled.load(Ordering::Acquire) {
                continue;
            }
            if let Ok(permit) = lane.slot.clone().try_acquire_owned() {
                let retired_rx = lane.retired_tx.subscribe();
                let unhealthy_rx = lane.probe.unhealthy_tx.subscribe();
                lane.active_connections.fetch_add(1, Ordering::AcqRel);
                lane.probe
                    .active_connections
                    .fetch_add(1, Ordering::AcqRel);
                return Some(WorkerLaneLease {
                    lane,
                    _permit: permit,
                    retired_rx,
                    unhealthy_rx,
                    topology_rx,
                    counted: true,
                });
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lease_release_race_does_not_deadlock_registry() {
        let lanes = WorkerHttpLanes::default();
        for _ in 0..200 {
            let lane = lanes.ready("race-worker");
            let lease_lanes = lanes.clone();
            let dropper = tokio::spawn(async move {
                drop(lane);
            });
            let _ = lease_lanes.lease("race-worker");
            dropper.await.expect("dropper task");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_isolate_leases_balance_evenly_and_rebalance_on_scale_up() {
        let lanes = WorkerHttpLanes::default();
        let lane1 = lanes.ready("multi-worker");

        // 4 connections land on lane 1 initially.
        let mut leases = (0..4)
            .map(|_| lanes.lease("multi-worker").expect("lease on lane 1"))
            .collect::<Vec<_>>();
        assert_eq!(lane1.lane.active_connections.load(Ordering::Acquire), 4);

        // Second isolate lane joins; exactly 2 connections should claim rebalance.
        let lane2 = lanes.ready("multi-worker");
        let mut rebalanced = 0usize;
        for lease in &mut leases {
            if lease.try_claim_rebalance() {
                rebalanced += 1;
            }
        }
        assert_eq!(rebalanced, 2);
        assert_eq!(lane1.lane.active_connections.load(Ordering::Acquire), 2);

        // Two new leases should both go straight to empty lane 2.
        let mut l5 = lanes.lease("multi-worker").expect("lease 5");
        let l6 = lanes.lease("multi-worker").expect("lease 6");
        assert!(Arc::ptr_eq(&l5.lane, &lane2.lane));
        assert!(Arc::ptr_eq(&l6.lane, &lane2.lane));
        assert_eq!(lane2.lane.active_connections.load(Ordering::Acquire), 2);

        // Dropping the isolate guard retires the lane immediately even while
        // leases are still held, waking waiters and preventing new leases.
        drop(lane2);
        assert_eq!(l5.wait_event().await, WorkerLaneEvent::Retired);

        drop(l5);
        drop(l6);
        drop(leases);
        assert_eq!(lane1.lane.active_connections.load(Ordering::Acquire), 0);
    }
}
