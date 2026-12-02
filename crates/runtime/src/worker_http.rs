//! Per-runtime HTTP/1 connection lanes on single-isolate worker executors.
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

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
    cx: &mut std::task::Context<'_>,
    poll: impl FnMut(&mut std::task::Context<'_>) -> std::task::Poll<()>,
    retire: impl FnOnce(WorkerRetirement),
) -> std::task::Poll<()> {
    crate::service::local_execution::poll_connection(cx, poll, retire)
}

struct WorkerLaneEntry {
    lanes: Vec<Weak<WorkerLane>>,
    changes: watch::Sender<()>,
}

/// Scoped per `RuntimeService` so independent runtime instances never share
/// or collide on worker lane leases.
#[derive(Clone, Default)]
pub(crate) struct WorkerHttpLanes {
    inner: Arc<Mutex<HashMap<Arc<str>, WorkerLaneEntry>>>,
}

pub(crate) struct WorkerLane {
    worker: Arc<str>,
    registry: Arc<Mutex<HashMap<Arc<str>, WorkerLaneEntry>>>,
    handle: Handle,
    slot: Arc<Semaphore>,
}

impl Drop for WorkerLane {
    fn drop(&mut self) {
        if let Ok(mut map) = self.registry.lock()
            && let Some(entry) = map.get_mut(&self.worker)
        {
            entry.lanes.retain(|lane| lane.strong_count() > 0);
            entry.changes.send_replace(());
            if entry.lanes.is_empty() {
                map.remove(&self.worker);
            }
        }
    }
}

impl WorkerHttpLanes {
    pub(crate) fn ready(&self, worker: &str) -> Arc<WorkerLane> {
        let worker_arc: Arc<str> = Arc::from(worker);
        let lane = Arc::new(WorkerLane {
            worker: Arc::clone(&worker_arc),
            registry: Arc::clone(&self.inner),
            handle: Handle::current(),
            slot: Arc::new(Semaphore::new(1)),
        });
        let mut map = self.inner.lock().expect("HTTP lane mutex poisoned");
        let entry = map.entry(worker_arc).or_insert_with(|| WorkerLaneEntry {
            lanes: Vec::with_capacity(1),
            changes: watch::channel(()).0,
        });
        entry.lanes.retain(|existing| existing.strong_count() > 0);
        entry.lanes.push(Arc::downgrade(&lane));
        entry.changes.send_replace(());
        lane
    }

    pub(crate) fn lease(
        &self,
        worker: &str,
    ) -> Option<(Handle, OwnedSemaphorePermit, watch::Receiver<()>)> {
        // Release the registry lock before `lane` can drop (either on failed
        // permit acquisition or function return), because `WorkerLane::drop`
        // reacquires `self.inner` if the worker concurrently dropped its owner Arc.
        let (lane, changes) = {
            let mut map = self.inner.lock().ok()?;
            let entry = map.get_mut(worker)?;
            entry.lanes.retain(|existing| existing.strong_count() > 0);
            let [single] = entry.lanes.as_slice() else {
                return None;
            };
            (single.upgrade()?, entry.changes.subscribe())
        };
        let permit = lane.slot.clone().try_acquire_owned().ok()?;
        Some((lane.handle.clone(), permit, changes))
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
}
