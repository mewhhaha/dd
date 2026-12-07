//! Bounded N:M isolate executor pool.
//!
//! Instead of spawning a dedicated 16 MiB-stack OS thread and Tokio runtime for
//! every isolate, isolates run as `!Send` `LocalSet` tasks multiplexed across
//! up to `available_parallelism().max(2)` persistent executor threads (spawned
//! lazily on demand).
//!
//! Placement spreads isolates belonging to the same worker across distinct
//! executor threads first (preserving shared-nothing linear scaling for a
//! single hot worker), then packs additional workers onto the least-loaded
//! executor thread so dozens or hundreds of warm workers share a bounded core
//! thread pool with zero thread-churn overhead.

use common::{PlatformError, Result};
use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::thread;
use tokio::runtime::Builder;
use tokio::sync::mpsc;

thread_local! {
    static EXECUTOR_ACTIVE_REQUESTS: Cell<usize> = const { Cell::new(0) };
    static EXECUTOR_LAST_ACTIVITY_MS: Cell<u64> = const { Cell::new(0) };
}

#[inline]
pub(in crate::service) fn executor_is_busy() -> bool {
    EXECUTOR_ACTIVE_REQUESTS.get() > 0
}

#[inline]
pub(in crate::service) fn executor_recently_busy(within_ms: u64) -> bool {
    if EXECUTOR_ACTIVE_REQUESTS.get() > 0 {
        return true;
    }
    let last = EXECUTOR_LAST_ACTIVITY_MS.get();
    if last == 0 {
        return false;
    }
    crate::ops::process_mono_ms(std::time::Instant::now()).saturating_sub(last) < within_ms
}

pub(in crate::service) struct ExecutorRequestGuard;

impl ExecutorRequestGuard {
    #[inline]
    pub(in crate::service) fn enter() -> Self {
        EXECUTOR_ACTIVE_REQUESTS.set(EXECUTOR_ACTIVE_REQUESTS.get().saturating_add(1));
        Self
    }
}

impl Drop for ExecutorRequestGuard {
    #[inline]
    fn drop(&mut self) {
        let next = EXECUTOR_ACTIVE_REQUESTS.get().saturating_sub(1);
        EXECUTOR_ACTIVE_REQUESTS.set(next);
        if next == 0 {
            EXECUTOR_LAST_ACTIVITY_MS.set(crate::ops::process_mono_ms(std::time::Instant::now()));
        }
    }
}

type LocalSpawnFn = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>> + Send + 'static>;

struct ExecutorSlot {
    sender: Option<mpsc::UnboundedSender<LocalSpawnFn>>,
    thread: Option<thread::JoinHandle<()>>,
    active_isolates: usize,
    worker_counts: HashMap<Arc<str>, usize>,
    js_worker_counts: HashMap<Arc<str>, usize>,
}

impl ExecutorSlot {
    fn empty() -> Self {
        Self {
            sender: None,
            thread: None,
            active_isolates: 0,
            worker_counts: HashMap::new(),
            js_worker_counts: HashMap::new(),
        }
    }
}

struct ExecutorPoolState {
    slots: Vec<ExecutorSlot>,
    /// Reverse JS service-binding peer counts: `callee -> (caller -> live_caller_isolates)`.
    /// Maintained across per-worker `WorkerManager` tasks so a callee spawning on
    /// its own scheduler still discovers its JS callers and co-locates onto their
    /// exact executor slots.
    js_reverse_peers: HashMap<Arc<str>, HashMap<Arc<str>, usize>>,
    rr_cursor: usize,
    shutting_down: bool,
}

#[derive(Clone)]
pub(super) struct IsolateExecutorPool {
    state: Arc<Mutex<ExecutorPoolState>>,
}

pub(super) struct IsolateExecutorGuard {
    pool: IsolateExecutorPool,
    slot_idx: usize,
    worker: Arc<str>,
    is_js: bool,
    reverse_peer_keys: Vec<Arc<str>>,
}

impl Drop for IsolateExecutorGuard {
    fn drop(&mut self) {
        let mut state = self
            .pool
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(slot) = state.slots.get_mut(self.slot_idx) {
            slot.active_isolates = slot.active_isolates.saturating_sub(1);
            if let Some(count) = slot.worker_counts.get_mut(&self.worker) {
                if *count <= 1 {
                    slot.worker_counts.remove(&self.worker);
                } else {
                    *count -= 1;
                }
            }
            if self.is_js
                && let Some(count) = slot.js_worker_counts.get_mut(&self.worker)
            {
                if *count <= 1 {
                    slot.js_worker_counts.remove(&self.worker);
                } else {
                    *count -= 1;
                }
            }
        }
        for peer in &self.reverse_peer_keys {
            let remove_peer = if let Some(callers) = state.js_reverse_peers.get_mut(peer) {
                if let Some(count) = callers.get_mut(&self.worker) {
                    if *count <= 1 {
                        callers.remove(&self.worker);
                    } else {
                        *count -= 1;
                    }
                }
                callers.is_empty()
            } else {
                false
            };
            if remove_peer {
                state.js_reverse_peers.remove(peer);
            }
        }
    }
}

impl IsolateExecutorPool {
    pub(super) fn new(max_threads: usize) -> Self {
        let capacity = max_threads.max(1);
        let slots = (0..capacity).map(|_| ExecutorSlot::empty()).collect();
        Self {
            state: Arc::new(Mutex::new(ExecutorPoolState {
                slots,
                js_reverse_peers: HashMap::new(),
                rr_cursor: 0,
                shutting_down: false,
            })),
        }
    }

    pub(super) fn default_for_host() -> Self {
        let cpus = thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(2)
            .max(2);
        Self::new(cpus)
    }

    /// Spawns a `!Send` isolate task on the best executor thread for `worker`.
    ///
    /// `build_future` runs on the target executor thread inside its `LocalSet`,
    /// returning the isolate's async main loop. The returned `IsolateExecutorGuard`
    /// is passed to `build_future` so slot accounting stays accurate until the
    /// isolate task exits.
    pub(super) fn spawn_isolate<F, Fut>(&self, worker: &str, build_future: F) -> Result<()>
    where
        F: FnOnce(IsolateExecutorGuard) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        self.spawn_isolate_inner(worker, false, &[], build_future)
    }

    pub(super) fn spawn_js_isolate<F, Fut>(
        &self,
        worker: &str,
        co_locate_with: &[Arc<str>],
        build_future: F,
    ) -> Result<()>
    where
        F: FnOnce(IsolateExecutorGuard) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        self.spawn_isolate_inner(worker, true, co_locate_with, build_future)
    }

    fn spawn_isolate_inner<F, Fut>(
        &self,
        worker: &str,
        is_js: bool,
        co_locate_with: &[Arc<str>],
        build_future: F,
    ) -> Result<()>
    where
        F: FnOnce(IsolateExecutorGuard) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let worker_arc: Arc<str> = Arc::from(worker);
        let reverse_peer_keys: Vec<Arc<str>> = if is_js {
            co_locate_with.to_vec()
        } else {
            Vec::new()
        };
        let (slot_idx, sender) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if state.shutting_down {
                return Err(PlatformError::internal(
                    "isolate executor pool is shutting down",
                ));
            }
            let slot_idx = select_slot(&mut state, &worker_arc, is_js, co_locate_with);
            if state.slots[slot_idx].sender.is_none() {
                let (tx, handle) = spawn_executor_thread(slot_idx)?;
                state.slots[slot_idx].sender = Some(tx);
                state.slots[slot_idx].thread = Some(handle);
            }
            let slot = &mut state.slots[slot_idx];
            slot.active_isolates = slot.active_isolates.saturating_add(1);
            *slot
                .worker_counts
                .entry(Arc::clone(&worker_arc))
                .or_insert(0) += 1;
            if is_js {
                *slot
                    .js_worker_counts
                    .entry(Arc::clone(&worker_arc))
                    .or_insert(0) += 1;
            }
            let sender = slot
                .sender
                .clone()
                .expect("executor slot sender must exist");
            for peer in &reverse_peer_keys {
                *state
                    .js_reverse_peers
                    .entry(Arc::clone(peer))
                    .or_default()
                    .entry(Arc::clone(&worker_arc))
                    .or_insert(0) += 1;
            }
            (slot_idx, sender)
        };

        let guard = IsolateExecutorGuard {
            pool: self.clone(),
            slot_idx,
            worker: worker_arc,
            is_js,
            reverse_peer_keys,
        };
        let task: LocalSpawnFn = Box::new(move || Box::pin(build_future(guard)));
        if sender.send(task).is_err() {
            return Err(PlatformError::internal("isolate executor thread exited"));
        }
        Ok(())
    }

    /// Number of executor threads currently hosting at least one live isolate.
    pub(super) fn occupied_slot_count(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state
            .slots
            .iter()
            .filter(|slot| slot.active_isolates > 0)
            .count()
    }

    /// Number of distinct workers currently hosting at least one live isolate
    /// across all executor threads.
    pub(super) fn distinct_live_workers(&self) -> usize {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let mut names = std::collections::HashSet::new();
        for slot in &state.slots {
            for worker in slot.worker_counts.keys() {
                names.insert(worker.as_ref());
            }
        }
        names.len()
    }

    /// Returns `true` if any active executor thread hosts a JS isolate of a
    /// service-binding caller targeting `worker` without also hosting `worker`.
    pub(super) fn has_any_unpaired_js_caller(&self, worker: &str) -> bool {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let Some(callers) = state.js_reverse_peers.get(worker) else {
            return false;
        };
        state.slots.iter().any(|slot| {
            slot.sender.is_some()
                && !slot.worker_counts.contains_key(worker)
                && callers
                    .keys()
                    .any(|caller| slot.js_worker_counts.get(caller).copied().unwrap_or(0) > 0)
        })
    }

    /// Closes all executor queues and joins every spawned OS executor thread.
    /// Call only after all isolate tasks have finished shutting down.
    pub(super) fn shutdown(&self) {
        let handles: Vec<thread::JoinHandle<()>> = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.shutting_down = true;
            let mut handles = Vec::new();
            for slot in &mut state.slots {
                slot.sender.take();
                if let Some(handle) = slot.thread.take() {
                    handles.push(handle);
                }
            }
            handles
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

fn select_slot(
    state: &mut ExecutorPoolState,
    worker: &Arc<str>,
    is_js: bool,
    co_locate_with: &[Arc<str>],
) -> usize {
    let len = state.slots.len();
    let start = state.rr_cursor % len;
    state.rr_cursor = state.rr_cursor.wrapping_add(1);

    // 0. For JS workers with JS service-binding peers (either outbound targets
    //    in `co_locate_with` or inbound callers tracked in `js_reverse_peers`),
    //    prefer pairing onto an executor slot that already hosts a peer JS
    //    isolate and does not yet host this worker. This lets caller#k and
    //    callee#k share a core for zero-hop local dispatch while scaling
    //    linearly across cores under concurrency. Pure-Wasm workers never
    //    register in `js_worker_counts` and never co-locate.
    let reverse_callers = is_js.then(|| state.js_reverse_peers.get(worker)).flatten();
    if is_js && (!co_locate_with.is_empty() || reverse_callers.is_some()) {
        let mut best_peer: Option<(usize, usize)> = None;
        for offset in 0..len {
            let idx = (start + offset) % len;
            let slot = &state.slots[idx];
            if slot.sender.is_none() || slot.worker_counts.contains_key(worker) {
                continue;
            }
            let has_forward_peer = co_locate_with
                .iter()
                .any(|peer| slot.js_worker_counts.get(peer).copied().unwrap_or(0) > 0);
            let has_reverse_peer = reverse_callers.is_some_and(|callers| {
                callers
                    .keys()
                    .any(|caller| slot.js_worker_counts.get(caller).copied().unwrap_or(0) > 0)
            });
            if has_forward_peer || has_reverse_peer {
                let load = slot.active_isolates;
                if best_peer.is_none_or(|(_, best_load)| load < best_load) {
                    best_peer = Some((idx, load));
                }
            }
        }
        if let Some((idx, _)) = best_peer {
            return idx;
        }
    }

    // 1. Prefer an already-spawned completely empty slot (avoids spawning extra OS
    //    threads when a single worker scales down and back up).
    for offset in 0..len {
        let idx = (start + offset) % len;
        let slot = &state.slots[idx];
        if slot.sender.is_some() && slot.active_isolates == 0 {
            return idx;
        }
    }

    // 2. Next, if any unspawned slot remains, spawn a new OS executor thread so
    //    concurrent isolates fan out 1:1 across available CPU cores.
    for offset in 0..len {
        let idx = (start + offset) % len;
        if state.slots[idx].sender.is_none() {
            return idx;
        }
    }

    // 3. All K executor threads are active. Minimize (same_worker_count, total_active)
    //    so a single hot worker spreads across distinct cores while distinct workers
    //    balance evenly across the pool.
    let mut best_idx = start;
    let mut best_key = (usize::MAX, usize::MAX);
    for offset in 0..len {
        let idx = (start + offset) % len;
        let slot = &state.slots[idx];
        let same_worker = slot.worker_counts.get(worker).copied().unwrap_or(0);
        let key = (same_worker, slot.active_isolates);
        if key < best_key {
            best_key = key;
            best_idx = idx;
        }
    }
    best_idx
}

fn spawn_executor_thread(
    slot_idx: usize,
) -> Result<(mpsc::UnboundedSender<LocalSpawnFn>, thread::JoinHandle<()>)> {
    let (tx, mut rx) = mpsc::unbounded_channel::<LocalSpawnFn>();
    let handle = thread::Builder::new()
        .name(format!("dd-isolate-exec-{slot_idx}"))
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let runtime = Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("isolate executor runtime should build");
            let local_set = tokio::task::LocalSet::new();
            runtime.block_on(async move {
                local_set
                    .run_until(async move {
                        while let Some(build_future) = rx.recv().await {
                            let fut = build_future();
                            tokio::task::spawn_local(fut);
                        }
                    })
                    .await;
                local_set.await;
            });
        })
        .map_err(|error| PlatformError::internal(format!("spawning isolate executor: {error}")))?;
    Ok((tx, handle))
}
