use crate::engine::{load_worker_source, new_runtime_from_snapshot_with_heap_limit};
use crate::module_registry::ModuleRegistry;
use crate::ops::WorkerSource;
use common::{PlatformError, Result};
use dd_v8::RuntimeHandle;
use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const VALIDATOR_STACK_SIZE: usize = 16 * 1024 * 1024;
const VALIDATOR_THREAD_IDLE_TIMEOUT: Duration = Duration::from_millis(200);

pub(super) struct DeploymentValidator {
    pub(super) snapshot: &'static [u8],
    pub(super) max_heap_bytes: usize,
    pub(super) timeout: Duration,
    pub(super) policy: crate::engine::IsolatePolicy,
    pub(super) slots: Arc<Semaphore>,
    pub(super) max_slots: usize,
    pool: Arc<ValidatorPool>,
}

struct ValidatorPool {
    state: Mutex<ValidatorPoolState>,
    available: Condvar,
}

#[derive(Default)]
struct ValidatorPoolState {
    jobs: VecDeque<ValidatorJob>,
    live_threads: usize,
    idle_threads: usize,
    closed: bool,
}

struct ValidatorJob {
    permit: OwnedSemaphorePermit,
    work: ValidatorWork,
}

enum ValidatorWork {
    Wasm {
        bytes: Arc<[u8]>,
        reply: oneshot::Sender<Result<()>>,
    },
    Js {
        snapshot: &'static [u8],
        max_heap_bytes: usize,
        policy: crate::engine::IsolatePolicy,
        timeout: Duration,
        source: WorkerSource,
        modules: ModuleRegistry,
        state: Arc<Mutex<ValidationState>>,
        reply: oneshot::Sender<Result<()>>,
    },
}

struct ValidatorThreadGuard {
    pool: Arc<ValidatorPool>,
    active: bool,
}

impl Drop for ValidatorThreadGuard {
    fn drop(&mut self) {
        if self.active {
            let mut state = self
                .pool
                .state
                .lock()
                .expect("validator pool mutex poisoned");
            state.live_threads = state.live_threads.saturating_sub(1);
        }
    }
}

impl DeploymentValidator {
    pub(super) fn new(
        snapshot: &'static [u8],
        max_heap_bytes: usize,
        timeout: Duration,
        policy: crate::engine::IsolatePolicy,
        max_slots: usize,
    ) -> Self {
        Self {
            snapshot,
            max_heap_bytes,
            timeout,
            policy,
            slots: Arc::new(Semaphore::new(max_slots)),
            max_slots,
            pool: Arc::new(ValidatorPool {
                state: Mutex::new(ValidatorPoolState::default()),
                available: Condvar::new(),
            }),
        }
    }

    #[cfg(test)]
    pub(super) fn is_active(&self) -> bool {
        self.slots.available_permits() < self.max_slots
    }

    pub(super) fn all_idle(&self) -> bool {
        self.slots.available_permits() == self.max_slots
    }

    pub(super) fn close_idle(&self) {
        let mut state = self
            .pool
            .state
            .lock()
            .expect("validator pool mutex poisoned");
        state.closed = true;
        self.pool.available.notify_all();
    }

    fn enqueue(&self, job: ValidatorJob) -> Result<()> {
        let should_spawn = {
            let mut state = self
                .pool
                .state
                .lock()
                .expect("validator pool mutex poisoned");
            state.jobs.push_back(job);
            if state.idle_threads == 0 && state.live_threads < self.max_slots {
                state.live_threads += 1;
                true
            } else {
                false
            }
        };
        if should_spawn {
            let pool = Arc::clone(&self.pool);
            if let Err(error) = std::thread::Builder::new()
                .name("dd-deployment-validation".to_string())
                .stack_size(VALIDATOR_STACK_SIZE)
                .spawn(move || run_validator_worker(pool))
            {
                let mut state = self
                    .pool
                    .state
                    .lock()
                    .expect("validator pool mutex poisoned");
                state.live_threads = state.live_threads.saturating_sub(1);
                state.jobs.pop_back();
                return Err(PlatformError::internal(format!(
                    "starting deployment validator: {error}"
                )));
            }
        }
        self.pool.available.notify_one();
        Ok(())
    }
}

impl Drop for DeploymentValidator {
    fn drop(&mut self) {
        self.close_idle();
    }
}

fn run_validator_worker(pool: Arc<ValidatorPool>) {
    let mut guard = ValidatorThreadGuard {
        pool: Arc::clone(&pool),
        active: true,
    };
    let mut executor: Option<tokio::runtime::Runtime> = None;

    loop {
        let job = {
            let mut state = pool.state.lock().expect("validator pool mutex poisoned");
            if let Some(job) = state.jobs.pop_front() {
                job
            } else if state.closed {
                state.live_threads = state.live_threads.saturating_sub(1);
                guard.active = false;
                break;
            } else {
                state.idle_threads += 1;
                let (mut state, wait_result) = pool
                    .available
                    .wait_timeout(state, VALIDATOR_THREAD_IDLE_TIMEOUT)
                    .expect("validator pool mutex poisoned");
                state.idle_threads = state.idle_threads.saturating_sub(1);
                if let Some(job) = state.jobs.pop_front() {
                    job
                } else if wait_result.timed_out() || state.closed {
                    state.live_threads = state.live_threads.saturating_sub(1);
                    guard.active = false;
                    break;
                } else {
                    continue;
                }
            }
        };

        let ValidatorJob { permit, work } = job;
        match work {
            ValidatorWork::Wasm { bytes, reply } => {
                let result = dd_v8::PureWasmModule::compile(&bytes)
                    .map(|_| ())
                    .map_err(|error| PlatformError::bad_request(error.to_string()));
                let _ = reply.send(result);
            }
            ValidatorWork::Js {
                snapshot,
                max_heap_bytes,
                policy,
                timeout,
                source,
                modules,
                state,
                reply,
            } => {
                let result = (|| {
                    if state
                        .lock()
                        .expect("validation state mutex poisoned")
                        .cancelled
                    {
                        return Err(PlatformError::runtime("deployment validation cancelled"));
                    }
                    let rt = match executor.as_ref() {
                        Some(rt) => rt,
                        None => {
                            let built = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .map_err(|error| {
                                    PlatformError::internal(format!("validation executor: {error}"))
                                })?;
                            executor.insert(built)
                        }
                    };
                    rt.block_on(async {
                        let mut runtime = new_runtime_from_snapshot_with_heap_limit(
                            snapshot,
                            policy,
                            max_heap_bytes,
                            modules,
                        )?;
                        {
                            let mut state = state.lock().expect("validation state mutex poisoned");
                            if state.cancelled {
                                return Err(PlatformError::runtime(
                                    "deployment validation cancelled",
                                ));
                            }
                            state.isolate = Some(runtime.handle());
                        }
                        tokio::time::timeout(timeout, load_worker_source(&mut runtime, &source))
                            .await
                            .map_err(|_| {
                                PlatformError::runtime(format!(
                                    "deployment startup exceeded {} ms",
                                    timeout.as_millis()
                                ))
                            })?
                    })
                })();
                let _ = reply.send(result);
            }
        }
        // Release slot only after V8 / Wasm validation state has been dropped.
        drop(permit);
    }

    drop(executor);
    dd_v8::reclaim_process_allocator_pages();
    dd_v8::reclaim_cold_file_backed_pages();
}

#[derive(Default)]
struct ValidationState {
    isolate: Option<RuntimeHandle>,
    cancelled: bool,
}

struct ValidationCancellation(Arc<Mutex<ValidationState>>);

impl Drop for ValidationCancellation {
    fn drop(&mut self) {
        let mut state = self.0.lock().expect("validation state mutex poisoned");
        state.cancelled = true;
        if let Some(isolate) = &state.isolate {
            isolate.terminate_execution();
        }
    }
}

impl DeploymentValidator {
    pub(super) async fn validate(
        &self,
        source: WorkerSource,
        modules: ModuleRegistry,
    ) -> Result<()> {
        let permit = Arc::clone(&self.slots)
            .acquire_owned()
            .await
            .map_err(|_| PlatformError::internal("deployment validator is closed"))?;
        if let WorkerSource::Wasm(bytes) = source {
            let timeout = self.timeout;
            let (reply, receive) = oneshot::channel();
            self.enqueue(ValidatorJob {
                permit,
                work: ValidatorWork::Wasm { bytes, reply },
            })?;
            return tokio::time::timeout(timeout, receive)
                .await
                .map_err(|_| {
                    PlatformError::runtime(format!(
                        "deployment startup exceeded {} ms",
                        timeout.as_millis()
                    ))
                })?
                .map_err(|_| {
                    PlatformError::internal("wasm deployment validator exited without a result")
                })?;
        }
        let timeout = self.timeout;
        let state = Arc::new(Mutex::new(ValidationState::default()));
        let cancellation = ValidationCancellation(Arc::clone(&state));
        let (reply, receive) = oneshot::channel();
        self.enqueue(ValidatorJob {
            permit,
            work: ValidatorWork::Js {
                snapshot: self.snapshot,
                max_heap_bytes: self.max_heap_bytes,
                policy: self.policy,
                timeout,
                source,
                modules,
                state,
                reply,
            },
        })?;
        let result = tokio::time::timeout(timeout, receive)
            .await
            .map_err(|_| {
                PlatformError::runtime(format!(
                    "deployment startup exceeded {} ms",
                    timeout.as_millis()
                ))
            })?
            .map_err(|_| {
                PlatformError::internal("deployment validation thread exited without a result")
            })?;
        drop(cancellation);
        result
    }
}
