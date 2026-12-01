//! Optional HTTP/1 polling on one explicitly selected live worker's executor.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

static NAME: LazyLock<Option<String>> = LazyLock::new(|| {
    std::env::var("DD_HTTP_PIN_WORKER")
        .ok()
        .filter(|s| !s.is_empty())
});
static LIVE: Mutex<Vec<Weak<WorkerLane>>> = Mutex::new(Vec::new());
static CHANGES: LazyLock<watch::Sender<()>> = LazyLock::new(|| watch::channel(()).0);

pub fn worker_name() -> Option<&'static str> {
    NAME.as_deref()
}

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

pub(crate) struct WorkerLane {
    handle: Handle,
    slot: Arc<Semaphore>,
}
impl Drop for WorkerLane {
    fn drop(&mut self) {
        CHANGES.send_replace(());
    }
}
pub(crate) fn ready(worker: &str) -> Option<Arc<WorkerLane>> {
    if Some(worker) != worker_name() {
        return None;
    }
    let lane = Arc::new(WorkerLane {
        handle: Handle::current(),
        slot: Arc::new(Semaphore::new(1)),
    });
    let mut live = LIVE.lock().expect("HTTP lane mutex poisoned");
    live.retain(|entry| entry.strong_count() > 0);
    live.push(Arc::downgrade(&lane));
    CHANGES.send_replace(());
    Some(lane)
}

pub fn lease() -> Option<(Handle, OwnedSemaphorePermit, watch::Receiver<()>)> {
    let changes = CHANGES.subscribe();
    let mut live = LIVE.lock().ok()?;
    live.retain(|entry| entry.strong_count() > 0);
    let [single] = live.as_slice() else {
        return None;
    };
    let lane = single.upgrade()?;
    Some((
        lane.handle.clone(),
        lane.slot.clone().try_acquire_owned().ok()?,
        changes,
    ))
}
