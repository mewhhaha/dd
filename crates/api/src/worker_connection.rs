//! A Send HTTP connection always has an independent network executor. After a
//! matching worker response the connection may borrow the owning Store thread.
//! The pinned connection future stays owned by the independent task, including
//! when the worker spins, retires, or its entire Tokio executor shuts down.
use std::future::{Future, poll_fn};
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::runtime::Handle;

const HOME: u8 = 0;
const OFFER: u8 = 1;
const LOCAL: u8 = 2;
const RECLAIMED: u8 = 3;

const WORKER_PROBE_INTERVAL: Duration = Duration::from_millis(5);
const WORKER_PROBE_TIMEOUT: Duration = Duration::from_millis(4);
const SMALL_WRITE_CAPACITY: usize = 256;

static LOCAL_REACTOR: LazyLock<bool> =
    LazyLock::new(|| std::env::var("DD_HTTP_LOCAL_REACTOR").as_deref() == Ok("1"));
static SINGLE_REACTOR: LazyLock<bool> = LazyLock::new(|| {
    cfg!(target_os = "linux") && std::env::var("DD_HTTP_SINGLE_REACTOR").as_deref() == Ok("1")
});
static COALESCE_SMALL_WRITES: LazyLock<bool> = LazyLock::new(|| {
    cfg!(target_os = "linux")
        && std::env::var("DD_HTTP_COALESCE_SMALL_WRITES").as_deref() == Ok("1")
});

pub(super) struct Affinity {
    host: String,
    phase: AtomicU8,
    changed: tokio::sync::Notify,
    worker_reactor: Mutex<Option<Handle>>,
}
impl Affinity {
    pub(super) fn configure(domain: &str) -> Option<Arc<Self>> {
        let name = runtime::worker_http::worker_name()?;
        Some(Arc::new(Self {
            host: format!("{name}.{domain}"),
            phase: AtomicU8::new(HOME),
            changed: Default::default(),
            worker_reactor: Mutex::new(None),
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
            || (request.headers().len() > 1
                && (request.headers().contains_key(http::header::UPGRADE)
                    || request
                        .headers()
                        .contains_key(http::header::TRANSFER_ENCODING)
                    || request
                        .headers()
                        .get(http::header::CONTENT_LENGTH)
                        .is_some_and(|v| v.as_bytes() != b"0")))
        {
            self.reclaim();
        }
    }

    pub(super) fn needs_response_notification(&self) -> bool {
        matches!(self.phase.load(Ordering::Acquire), HOME | OFFER)
    }

    pub(super) fn responded(&self) {
        if self.phase.load(Ordering::Relaxed) == HOME
            && self
                .phase
                .compare_exchange(HOME, OFFER, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            self.changed.notify_one();
        }
    }
    fn reclaim(&self) {
        if self.phase.swap(RECLAIMED, Ordering::AcqRel) != RECLAIMED {
            if *LOCAL_REACTOR {
                self.worker_reactor
                    .lock()
                    .expect("worker reactor mutex poisoned")
                    .take();
            }
            self.changed.notify_one();
        }
    }
}

// The connection driver serializes polls during reactor handoff. A parked
// home socket keeps its descriptor available for independent reclaim.
pub(super) struct LaneTcpStream {
    home: HomeSocket,
    local: Option<LocalSocket>,
    coalesce_small_writes: bool,
}

enum HomeSocket {
    Registered(TcpStream),
    Parked(Option<std::net::TcpStream>),
}

impl HomeSocket {
    fn park(&mut self) {
        let Self::Registered(stream) = std::mem::replace(self, Self::Parked(None)) else {
            unreachable!("only a registered home socket can be parked")
        };
        *self = Self::Parked(stream.into_std().ok());
    }

    fn resume(&mut self, local: &TcpStream) -> io::Result<()> {
        let Self::Parked(stream) = self else {
            return Ok(());
        };
        // Driver::poll enters the independent network executor before polling
        // the connection, even during a final poll on the Store thread.
        let socket = match stream.take().map(TcpStream::from_std) {
            Some(Ok(socket)) => socket,
            _ => clone_into(local, &Handle::current())?,
        };
        *self = Self::Registered(socket);
        Ok(())
    }
}

struct LocalSocket {
    affinity: Arc<Affinity>,
    stream: Option<TcpStream>,
    attempted: bool,
}

impl LaneTcpStream {
    pub(super) fn new(home: TcpStream, affinity: Option<&Arc<Affinity>>) -> Self {
        let local = affinity
            .filter(|_| *LOCAL_REACTOR)
            .map(|affinity| LocalSocket {
                affinity: affinity.clone(),
                stream: None,
                attempted: false,
            });
        Self {
            home: HomeSocket::Registered(home),
            coalesce_small_writes: local.is_some() && *COALESCE_SMALL_WRITES,
            local,
        }
    }

    fn active(&mut self) -> io::Result<&mut TcpStream> {
        if let Some(local) = self.local.as_mut() {
            match local.affinity.phase.load(Ordering::Acquire) {
                LOCAL => {
                    if !local.attempted {
                        local.attempted = true;
                        let reactor = local
                            .affinity
                            .worker_reactor
                            .lock()
                            .expect("worker reactor mutex poisoned")
                            .clone();
                        if let (Some(reactor), HomeSocket::Registered(home)) = (reactor, &self.home)
                        {
                            match clone_into(home, &reactor) {
                                Ok(socket) => {
                                    if *SINGLE_REACTOR {
                                        self.home.park();
                                    }
                                    tracing::debug!(target:"dd_connection_affinity", "registered socket on worker reactor");
                                    local.stream = Some(socket);
                                }
                                Err(error) => {
                                    tracing::debug!(target:"dd_connection_affinity", %error, "using original socket registration");
                                }
                            }
                        }
                    }
                    if let Some(socket) = local.stream.as_mut() {
                        return Ok(socket);
                    }
                }
                RECLAIMED => {
                    if let Some(socket) = local.stream.as_ref() {
                        self.home.resume(socket)?;
                        local.stream.take();
                    }
                }
                _ => {}
            }
        }
        let HomeSocket::Registered(home) = &mut self.home else {
            unreachable!("parked home socket requires an active local socket")
        };
        Ok(home)
    }
}

fn clone_into(stream: &TcpStream, reactor: &Handle) -> io::Result<TcpStream> {
    #[cfg(unix)]
    let duplicate = {
        use std::os::fd::AsFd;
        stream.as_fd().try_clone_to_owned()?
    };
    #[cfg(windows)]
    let duplicate = {
        use std::os::windows::io::AsSocket;
        stream.as_socket().try_clone_to_owned()?
    };
    let _entered = reactor.enter();
    TcpStream::from_std(duplicate.into())
}

impl AsyncRead for LaneTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(self.active()?).poll_read(cx, buf)
    }
}

impl AsyncWrite for LaneTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.active()?).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let coalesce = self.coalesce_small_writes;
        let socket = Pin::new(self.active()?);
        if coalesce
            && let [first, second] = bufs
            && let Some(len) = first.len().checked_add(second.len())
            && len <= SMALL_WRITE_CAPACITY
        {
            // A short write still consumes the same prefix of the caller's slices.
            let mut buffer = [0; SMALL_WRITE_CAPACITY];
            buffer[..first.len()].copy_from_slice(first);
            buffer[first.len()..len].copy_from_slice(second);
            return socket.poll_write(cx, &buffer[..len]);
        }
        socket.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // TCP writes go straight to the kernel.
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.active()?).poll_shutdown(cx)
    }
}

struct Driver<F> {
    state: Mutex<ConnectionState<F>>,
    home: Handle,
}

struct ConnectionState<F> {
    future: Option<Pin<Box<F>>>,
    retirement: Option<runtime::worker_http::WorkerRetirement>,
}

// If the network supervisor is cancelled, it still drops its own TCP connection and
// permit even if the worker has stopped polling and has not observed the abort.
struct ConnectionOwner<F>(Arc<Driver<F>>);
impl<F> Drop for ConnectionOwner<F> {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .expect("connection mutex poisoned")
            .future
            .take();
    }
}
struct StopLocal(tokio::task::AbortHandle);
impl Drop for StopLocal {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn worker_probe(handle: &Handle) -> bool {
    tokio::time::sleep(WORKER_PROBE_INTERVAL).await;
    let task = handle.spawn(async {});
    let _stop = StopLocal(task.abort_handle());
    // A short scheduling pause should not permanently move a healthy connection.
    // A stalled worker still yields the socket to the independent executor.
    matches!(
        tokio::time::timeout(WORKER_PROBE_TIMEOUT, task).await,
        Ok(Ok(()))
    )
}

impl<F: Future<Output = ()>> Driver<F> {
    fn wait_for_retirement(&self, retirement: runtime::worker_http::WorkerRetirement) {
        self.state
            .lock()
            .expect("connection mutex poisoned")
            .retirement = Some(retirement);
    }

    fn poll(&self, cx: &mut Context<'_>, phase: &AtomicU8, local: bool) -> Poll<()> {
        let mut state = self.state.lock().expect("connection mutex poisoned");
        if local && phase.load(Ordering::Acquire) != LOCAL {
            return Poll::Ready(());
        }
        if let Some(retirement) = &mut state.retirement {
            if retirement.poll(cx).is_pending() {
                return Poll::Pending;
            }
            state.retirement = None;
        }
        let Some(future) = state.future.as_mut() else {
            return Poll::Ready(());
        };
        // Preserve the executor used for nested requests, timers and upgrades.
        let _entered = self.home.enter();
        if future.as_mut().poll(cx).is_ready() {
            state.future.take();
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
        state: Mutex::new(ConnectionState {
            future: Some(Box::pin(future)),
            retirement: None,
        }),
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
        if *LOCAL_REACTOR {
            *affinity
                .worker_reactor
                .lock()
                .expect("worker reactor mutex poisoned") = Some(handle.clone());
        }
        if affinity
            .phase
            .compare_exchange(OFFER, LOCAL, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            if *LOCAL_REACTOR {
                affinity
                    .worker_reactor
                    .lock()
                    .expect("worker reactor mutex poisoned")
                    .take();
            }
            home().await;
            return;
        }
        let d = driver.clone();
        let a = affinity.clone();
        let mut local = handle.spawn(async move {
            tracing::debug!(target:"dd_connection_affinity",thread=?std::thread::current().name(),"polling HTTP on worker");
            poll_fn(|cx| runtime::worker_http::poll_connection(
                cx,
                |cx| d.poll(cx, &a.phase, true),
                |retirement| d.wait_for_retirement(retirement),
            )).await
        });
        let _stop = StopLocal(local.abort_handle());
        tracing::debug!(target:"dd_connection_affinity","connection acquired worker executor");
        loop {
            tokio::select! {
                _=&mut local=>break,
                _=topology.changed()=>break,
                ()=affinity.changed.notified()=>{if affinity.phase.load(Ordering::Acquire)!=LOCAL{break}},
                healthy = worker_probe(&handle) => { if !healthy { break } }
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
