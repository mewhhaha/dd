//! A Send HTTP connection always has an independent network executor. After a
//! matching worker response the connection may borrow the owning Store thread.
//! The pinned connection future stays owned by the independent task, including
//! when the worker spins, retires, or its entire Tokio executor shuts down.
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::runtime::Handle;

const HOME: u8 = 0;
const OFFER: u8 = 1;
const LOCAL: u8 = 2;
const RECLAIMED: u8 = 3;

pub(super) struct Affinity {
    host: String,
    phase: AtomicU8,
    changed: tokio::sync::Notify,
}
impl Affinity {
    pub(super) fn configure(domain: &str) -> Option<Arc<Self>> {
        let name = runtime::worker_http::worker_name()?;
        Some(Arc::new(Self {
            host: format!("{name}.{domain}"),
            phase: AtomicU8::new(HOME),
            changed: Default::default(),
        }))
    }

    pub(super) fn observe<T>(&self, request: &http::Request<T>) {
        let Some(host) = request
            .headers()
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
        else {
            self.reclaim();
            return;
        };
        if request.version() != http::Version::HTTP_11
            || !matches!(*request.method(), http::Method::GET | http::Method::HEAD)
            || !host.eq_ignore_ascii_case(&self.host)
            || request.headers().contains_key(http::header::UPGRADE)
            || request
                .headers()
                .contains_key(http::header::TRANSFER_ENCODING)
            || request
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .is_some_and(|v| v.as_bytes() != b"0")
        {
            self.reclaim();
        }
    }

    pub(super) fn responded(&self) {
        if self
            .phase
            .compare_exchange(HOME, OFFER, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.changed.notify_one();
        }
    }
    fn reclaim(&self) {
        if self.phase.swap(RECLAIMED, Ordering::AcqRel) != RECLAIMED {
            self.changed.notify_one();
        }
    }
}

struct Driver<F> {
    future: Mutex<Option<Pin<Box<F>>>>,
    home: Handle,
}

// If the network supervisor is cancelled, it still drops its own TCP connection and
// permit even if the worker has stopped polling and has not observed the abort.
struct ConnectionOwner<F>(Arc<Driver<F>>);
impl<F> Drop for ConnectionOwner<F> {
    fn drop(&mut self) {
        self.0
            .future
            .lock()
            .expect("connection mutex poisoned")
            .take();
    }
}
struct StopLocal(tokio::task::AbortHandle);
impl Drop for StopLocal {
    fn drop(&mut self) {
        self.0.abort();
    }
}
impl<F: Future<Output = ()>> Driver<F> {
    fn poll(&self, cx: &mut Context<'_>, phase: &AtomicU8, local: bool) -> Poll<()> {
        let mut slot = self.future.lock().expect("connection mutex poisoned");
        if local && phase.load(Ordering::Acquire) != LOCAL {
            return Poll::Ready(());
        }
        let Some(future) = slot.as_mut() else {
            return Poll::Ready(());
        };
        // Preserve the executor used for nested requests, timers and upgrades.
        let _entered = self.home.enter();
        if future.as_mut().poll(cx).is_ready() {
            slot.take();
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}
pub(super) async fn serve<F: Future<Output = ()> + Send + 'static>(
    affinity: Arc<Affinity>,
    future: F,
) {
    let driver = Arc::new(Driver {
        home: Handle::current(),
        future: Mutex::new(Some(Box::pin(future))),
    });
    let _owner = ConnectionOwner(driver.clone());
    let home = || poll_fn(|cx| driver.poll(cx, &affinity.phase, false));
    loop {
        tokio::select! {
            ()=home()=>return,
            ()=affinity.changed.notified()=>{}
        }
        if affinity.phase.load(Ordering::Acquire) == RECLAIMED {
            home().await;
            return;
        }
        let Some((handle, _lease, mut topology)) = runtime::worker_http::lease() else {
            let _ =
                affinity
                    .phase
                    .compare_exchange(OFFER, HOME, Ordering::AcqRel, Ordering::Acquire);
            continue;
        };
        if affinity
            .phase
            .compare_exchange(OFFER, LOCAL, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            home().await;
            return;
        }
        let d = driver.clone();
        let a = affinity.clone();
        let mut local = handle.spawn(async move {tracing::debug!(target:"dd_connection_affinity",thread=?std::thread::current().name(),"polling HTTP on worker"); poll_fn(|cx| d.poll(cx, &a.phase, true)).await });
        let _stop = StopLocal(local.abort_handle());
        tracing::debug!(target:"dd_connection_affinity","connection acquired worker executor");
        loop {
            tokio::select! {
                _=&mut local=>break,
                _=topology.changed()=>break,
                ()=affinity.changed.notified()=>{if affinity.phase.load(Ordering::Acquire)!=LOCAL{break}},
                ()=tokio::time::sleep(Duration::from_millis(5))=>{
                    // A long-running guest must never pin the external I/O or cancellation.
                    if !matches!(tokio::time::timeout(Duration::from_millis(1),handle.spawn(async{})).await,Ok(Ok(()))){break}
                }
            }
        }
        affinity.reclaim();
        local.abort();
        drop(_lease);
        tracing::debug!(target:"dd_connection_affinity","connection returned to independent executor");
        home().await;
        return;
    }
}
