use crate::engine::{load_worker_source, new_runtime_from_snapshot_with_heap_limit};
use crate::module_registry::ModuleRegistry;
use crate::ops::WorkerSource;
use common::{PlatformError, Result};
use dd_v8::RuntimeHandle;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};

pub(super) struct DeploymentValidator {
    pub(super) snapshot: &'static [u8],
    pub(super) max_heap_bytes: usize,
    pub(super) timeout: Duration,
    pub(super) policy: crate::engine::IsolatePolicy,
    pub(super) slots: Arc<Semaphore>,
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
            std::thread::Builder::new()
                .name("dd-wasm-deployment-validation".to_string())
                .stack_size(16 * 1024 * 1024)
                .spawn(move || {
                    let _permit = permit;
                    let result = dd_v8::PureWasmModule::compile(&bytes)
                        .map(|_| ())
                        .map_err(|error| PlatformError::bad_request(error.to_string()));
                    let _ = reply.send(result);
                    dd_v8::reclaim_process_allocator_pages();
                    dd_v8::reclaim_cold_file_backed_pages();
                })
                .map_err(|error| {
                    PlatformError::internal(format!("starting wasm deployment validator: {error}"))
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
        let snapshot = self.snapshot;
        let max_heap_bytes = self.max_heap_bytes;
        let policy = self.policy;
        let timeout = self.timeout;
        let state = Arc::new(Mutex::new(ValidationState::default()));
        let cancellation = ValidationCancellation(Arc::clone(&state));
        let (reply, receive) = oneshot::channel();
        std::thread::Builder::new()
            .name("dd-deployment-validation".to_string())
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let _permit = permit;
                let result = (|| {
                    let executor = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| {
                            PlatformError::internal(format!("validation executor: {error}"))
                        })?;
                    executor.block_on(async {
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
                dd_v8::reclaim_process_allocator_pages();
                dd_v8::reclaim_cold_file_backed_pages();
            })
            .map_err(|error| {
                PlatformError::internal(format!("starting deployment validator: {error}"))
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
