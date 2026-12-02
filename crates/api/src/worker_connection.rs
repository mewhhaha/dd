//! A Send HTTP connection always has an independent network executor. After a
//! matching worker response the connection may borrow the owning Store thread.
//! The pinned connection future stays owned by the independent task, including
//! when the worker spins, retires, or its entire Tokio executor shuts down.
use crate::handlers::invocation::parse_worker_from_host_cow;
use crate::handlers::util::public_route_is_reserved;
use std::future::{Future, poll_fn};
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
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

pub(super) struct Affinity {
    base_domain: Arc<str>,
    target: OnceLock<(String, String)>,
    phase: AtomicU8,
    changed: tokio::sync::Notify,
    worker_reactor: Mutex<Option<Handle>>,
}

impl Affinity {
    pub(super) fn new(base_domain: Arc<str>) -> Arc<Self> {
        Arc::new(Self {
            base_domain,
            target: OnceLock::new(),
            phase: AtomicU8::new(HOME),
            changed: Default::default(),
            worker_reactor: Mutex::new(None),
        })
    }

    pub(super) fn observe<T>(&self, request: &http::Request<T>) {
        let phase = self.phase.load(Ordering::Acquire);
        if phase == RECLAIMED {
            return;
        }
        let path = request.uri().path();
        if matches!(path, "/healthz" | "/readyz" | "/v1/deploy") || public_route_is_reserved(path) {
            if phase != HOME {
                self.reclaim();
            }
            return;
        }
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
            return;
        }
        if let Some((bound_host, _)) = self.target.get() {
            if !host.eq_ignore_ascii_case(bound_host) {
                self.reclaim();
            }
            return;
        }
        match parse_worker_from_host_cow(host, &self.base_domain) {
            Ok(worker) => {
                let _ = self.target.set((host.to_string(), worker.into_owned()));
            }
            Err(_) => {
                self.reclaim();
            }
        }
    }

    pub(super) fn observe_fast(&self, host: &str, worker: &str) {
        let phase = self.phase.load(Ordering::Acquire);
        if phase == RECLAIMED {
            return;
        }
        if let Some((bound_host, _)) = self.target.get() {
            if !host.eq_ignore_ascii_case(bound_host) {
                self.reclaim();
            }
            return;
        }
        let _ = self.target.set((host.to_string(), worker.to_string()));
    }

    pub(super) fn observe_non_worker_route(&self) {
        let phase = self.phase.load(Ordering::Acquire);
        if phase != HOME && phase != RECLAIMED {
            self.reclaim();
        }
    }

    pub(super) fn reclaim_if_local(&self) {
        if self.phase.load(Ordering::Acquire) == LOCAL {
            self.reclaim();
        }
    }

    pub(super) fn needs_response_notification(&self) -> bool {
        self.phase.load(Ordering::Acquire) == HOME && self.target.get().is_some()
    }

    pub(super) fn responded(&self) {
        if self.phase.load(Ordering::Relaxed) == HOME
            && self.target.get().is_some()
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
            self.worker_reactor
                .lock()
                .expect("worker reactor mutex poisoned")
                .take();
            self.changed.notify_one();
        }
    }
}

// The connection driver serializes polls during reactor handoff. A parked
// home socket keeps its descriptor available for independent reclaim.
pub(super) struct LaneTcpStream {
    home: HomeSocket,
    local: Option<LocalSocket>,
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
        let local = affinity.map(|affinity| LocalSocket {
            affinity: affinity.clone(),
            stream: None,
            attempted: false,
        });
        Self {
            home: HomeSocket::Registered(home),
            local,
        }
    }

    fn active(&mut self) -> io::Result<&mut TcpStream> {
        let phase = self
            .local
            .as_ref()
            .map(|local| local.affinity.phase.load(Ordering::Acquire));
        match phase {
            Some(LOCAL) => {
                let local = self.local.as_mut().expect("checked local socket");
                if !local.attempted {
                    local.attempted = true;
                    let reactor = local
                        .affinity
                        .worker_reactor
                        .lock()
                        .expect("worker reactor mutex poisoned")
                        .clone();
                    if let (Some(reactor), HomeSocket::Registered(home)) = (reactor, &self.home) {
                        match clone_into(home, &reactor) {
                            Ok(socket) => {
                                if cfg!(target_os = "linux") {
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
            Some(RECLAIMED) => {
                if let Some(local) = self.local.take()
                    && let Some(socket) = local.stream.as_ref()
                {
                    self.home.resume(socket)?;
                }
            }
            _ => {}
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
        let socket = Pin::new(self.active()?);
        if let [first, second] = bufs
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

    fn take_future(&self) -> Option<Pin<Box<F>>> {
        self.state
            .lock()
            .expect("connection mutex poisoned")
            .future
            .take()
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
    runtime: runtime::RuntimeService,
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
    tokio::select! {
        () = home() => return,
        () = affinity.changed.notified() => {}
    }
    if affinity.phase.load(Ordering::Acquire) == RECLAIMED {
        if let Some(future) = driver.take_future() {
            future.await;
        }
        return;
    }
    let Some((_, worker)) = affinity.target.get() else {
        affinity.reclaim();
        if let Some(future) = driver.take_future() {
            future.await;
        }
        return;
    };
    let Some((handle, _lease, mut topology)) = runtime.lease_worker_http_lane(worker) else {
        // The worker lane is either occupied by another connection, scaled
        // beyond one isolate, or pure Wasm. Stay on the independent
        // executor directly without retrying on every request.
        affinity.reclaim();
        if let Some(future) = driver.take_future() {
            future.await;
        }
        return;
    };
    *affinity
        .worker_reactor
        .lock()
        .expect("worker reactor mutex poisoned") = Some(handle.clone());
    if affinity
        .phase
        .compare_exchange(OFFER, LOCAL, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        affinity
            .worker_reactor
            .lock()
            .expect("worker reactor mutex poisoned")
            .take();
        if let Some(future) = driver.take_future() {
            future.await;
        }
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
    tracing::debug!(target:"dd_connection_affinity", worker = %worker, "connection acquired worker executor");
    loop {
        tokio::select! {
            _ = &mut local => break,
            _ = topology.changed() => break,
            () = affinity.changed.notified() => {
                if affinity.phase.load(Ordering::Acquire) != LOCAL {
                    break;
                }
            }
            healthy = worker_probe(&handle) => {
                if !healthy {
                    break;
                }
            }
        }
    }
    affinity.reclaim();
    local.abort();
    drop(_lease);
    tracing::debug!(target:"dd_connection_affinity", worker = %worker, "connection returned to independent executor");
    home().await;
}

#[cfg(test)]
mod tests {
    use crate::ServerLimits;
    use crate::deploy_tokens::DeployTokenStore;
    use crate::state::AppState;
    use common::DeployConfig;
    use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
    use serial_test::serial;
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::time::timeout;
    use uuid::Uuid;

    struct TestServer {
        public_addr: SocketAddr,
        state: AppState,
        shutdown_tx: Option<oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<()>>,
        store_dir: PathBuf,
    }

    impl TestServer {
        async fn start(runtime_config: RuntimeConfig) -> Self {
            let store_dir = PathBuf::from(format!("./target/test-store-conn-{}", Uuid::new_v4()));
            let storage = RuntimeStorageConfig {
                store_dir: store_dir.clone(),
                worker_store_enabled: false,
                ..RuntimeStorageConfig::default()
            };
            let runtime = RuntimeService::start(RuntimeServiceConfig {
                runtime: runtime_config,
                storage,
            })
            .await
            .expect("runtime start");
            let deploy_tokens = DeployTokenStore::from_control_store(runtime.control_store());
            let state = AppState::new(
                runtime,
                deploy_tokens,
                1024 * 1024,
                "example.com".to_string(),
                Some("test-token".to_string()),
            );
            let public_addr = free_addr().await;
            let private_addr = free_addr().await;
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let server_state = state.clone();
            let task = tokio::spawn(async move {
                let _ = crate::serve_until(
                    public_addr,
                    private_addr,
                    server_state,
                    ServerLimits::default(),
                    async move {
                        let _ = shutdown_rx.await;
                    },
                )
                .await;
            });
            wait_for_port(public_addr).await;
            Self {
                public_addr,
                state,
                shutdown_tx: Some(shutdown_tx),
                task: Some(task),
                store_dir,
            }
        }

        async fn deploy_public(&self, name: &str, source: &str) {
            self.state
                .runtime
                .deploy_with_config(
                    name.to_string(),
                    source.to_string(),
                    DeployConfig {
                        public: true,
                        ..DeployConfig::default()
                    },
                )
                .await
                .expect("deploy public worker");
        }

        async fn shutdown(mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
            if let Some(task) = self.task.take() {
                let _ = timeout(Duration::from_secs(5), task).await;
            }
            self.state
                .runtime
                .shutdown()
                .await
                .expect("runtime shutdown");
            let _ = tokio::fs::remove_dir_all(self.store_dir).await;
        }
    }

    async fn free_addr() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        listener.local_addr().expect("addr")
    }

    async fn wait_for_port(addr: SocketAddr) {
        for _ in 0..100 {
            if TcpStream::connect(addr).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("server did not bind {addr}");
    }

    struct KeepAliveClient {
        stream: TcpStream,
        buf: Vec<u8>,
    }

    impl KeepAliveClient {
        async fn connect(addr: SocketAddr) -> Self {
            let stream = TcpStream::connect(addr).await.expect("connect");
            stream.set_nodelay(true).expect("nodelay");
            Self {
                stream,
                buf: Vec::with_capacity(4096),
            }
        }

        async fn request(
            &mut self,
            method: &str,
            path: &str,
            host: &str,
            body: &[u8],
        ) -> (u16, Vec<u8>) {
            let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\n");
            if !body.is_empty() {
                raw.push_str(&format!("Content-Length: {}\r\n", body.len()));
            }
            raw.push_str("\r\n");
            timeout(
                Duration::from_secs(5),
                self.stream.write_all(raw.as_bytes()),
            )
            .await
            .expect("write headers timeout")
            .expect("write headers");
            if !body.is_empty() {
                timeout(Duration::from_secs(5), self.stream.write_all(body))
                    .await
                    .expect("write body timeout")
                    .expect("write body");
            }
            let header_end = loop {
                if let Some(pos) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                let mut tmp = [0u8; 4096];
                let n = timeout(Duration::from_secs(5), self.stream.read(&mut tmp))
                    .await
                    .expect("read headers timeout")
                    .expect("read headers");
                assert!(n > 0, "unexpected EOF waiting for HTTP response headers");
                self.buf.extend_from_slice(&tmp[..n]);
            };
            let head = std::str::from_utf8(&self.buf[..header_end - 4]).expect("utf8 head");
            let mut lines = head.split("\r\n");
            let status: u16 = lines
                .next()
                .expect("status line")
                .split_whitespace()
                .nth(1)
                .expect("status code")
                .parse()
                .expect("status u16");
            let mut content_length = None;
            let mut chunked = false;
            for line in lines {
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("content-length") {
                        content_length =
                            Some(value.trim().parse::<usize>().expect("content-length"));
                    } else if name.trim().eq_ignore_ascii_case("transfer-encoding")
                        && value.to_ascii_lowercase().contains("chunked")
                    {
                        chunked = true;
                    }
                }
            }
            self.buf.drain(..header_end);
            if chunked {
                let mut body_out = Vec::new();
                loop {
                    let size_end = loop {
                        if let Some(pos) = self.buf.windows(2).position(|w| w == b"\r\n") {
                            break pos;
                        }
                        let mut tmp = [0u8; 4096];
                        let n = timeout(Duration::from_secs(5), self.stream.read(&mut tmp))
                            .await
                            .expect("read chunk size timeout")
                            .expect("read chunk size");
                        assert!(n > 0, "unexpected EOF waiting for chunk size");
                        self.buf.extend_from_slice(&tmp[..n]);
                    };
                    let size_hex = std::str::from_utf8(&self.buf[..size_end])
                        .expect("utf8 chunk size")
                        .split(';')
                        .next()
                        .unwrap()
                        .trim();
                    let size = usize::from_str_radix(size_hex, 16).expect("hex chunk size");
                    self.buf.drain(..size_end + 2);
                    while self.buf.len() < size + 2 {
                        let mut tmp = [0u8; 4096];
                        let n = timeout(Duration::from_secs(5), self.stream.read(&mut tmp))
                            .await
                            .expect("read chunk body timeout")
                            .expect("read chunk body");
                        assert!(n > 0, "unexpected EOF waiting for chunk body");
                        self.buf.extend_from_slice(&tmp[..n]);
                    }
                    body_out.extend_from_slice(&self.buf[..size]);
                    self.buf.drain(..size + 2);
                    if size == 0 {
                        break;
                    }
                }
                return (status, body_out);
            }
            let content_length = content_length.unwrap_or(0);
            while self.buf.len() < content_length {
                let mut tmp = [0u8; 4096];
                let n = timeout(Duration::from_secs(5), self.stream.read(&mut tmp))
                    .await
                    .expect("read body timeout")
                    .expect("read body");
                assert!(n > 0, "unexpected EOF waiting for HTTP response body");
                self.buf.extend_from_slice(&tmp[..n]);
            }
            let body_out = self.buf[..content_length].to_vec();
            self.buf.drain(..content_length);
            (status, body_out)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn keep_alive_affinity_handles_host_switch_post_and_rollover() {
        let server = TestServer::start(RuntimeConfig::default()).await;
        server
            .deploy_public(
                "alpha",
                r#"
export default {
  async fetch(request) {
    if (request.method === "POST") {
      return new Response("post:" + (await request.text()));
    }
    if (new URL(request.url).pathname === "/json") {
      return Response.json({ worker: "alpha", v: 1 });
    }
    return new Response("alpha-v1");
  }
};
"#,
            )
            .await;
        server
            .deploy_public(
                "beta",
                "export default { fetch() { return new Response('beta-v1'); } };",
            )
            .await;

        // 1. Keep-alive GETs lease alpha's lane, then switching Host reclaims cleanly.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..8 {
            let (status, body) = conn.request("GET", "/text", "alpha.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"alpha-v1".as_slice()));
            let (status, body) = conn.request("GET", "/json", "alpha.example.com", b"").await;
            assert_eq!(
                (status, body.as_slice()),
                (200, br#"{"worker":"alpha","v":1}"#.as_slice())
            );
        }
        let (status, body) = conn.request("GET", "/text", "beta.example.com", b"").await;
        assert_eq!((status, body.as_slice()), (200, b"beta-v1".as_slice()));
        drop(conn);

        // 2. Keep-alive GETs lease alpha's lane, then POST with body reclaims cleanly.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..5 {
            let (status, body) = conn.request("GET", "/text", "alpha.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"alpha-v1".as_slice()));
        }
        let (status, body) = conn
            .request("POST", "/echo", "alpha.example.com", b"payload-123")
            .await;
        assert_eq!(
            (status, body.as_slice()),
            (200, b"post:payload-123".as_slice())
        );
        drop(conn);

        // 3. Redeploying alpha while a keep-alive connection holds its lane reclaims and serves v2.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..5 {
            let (status, body) = conn.request("GET", "/text", "alpha.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"alpha-v1".as_slice()));
        }
        server
            .deploy_public(
                "alpha",
                "export default { fetch() { return new Response('alpha-v2'); } };",
            )
            .await;
        let (status, body) = conn.request("GET", "/text", "alpha.example.com", b"").await;
        assert_eq!((status, body.as_slice()), (200, b"alpha-v2".as_slice()));
        drop(conn);

        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn keep_alive_affinity_handles_concurrent_single_and_multi_worker_clients() {
        let server = TestServer::start(RuntimeConfig::default()).await;
        for i in 0..4 {
            server
                .deploy_public(
                    &format!("w{i}"),
                    &format!(
                        "export default {{ fetch() {{ return new Response('worker-{i}'); }} }};"
                    ),
                )
                .await;
        }

        // 4 concurrent clients hitting 1 shared worker (1 leased lane + 3 direct dispatch).
        let shared = (0..4).map(|_| {
            let addr = server.public_addr;
            tokio::spawn(async move {
                let mut conn = KeepAliveClient::connect(addr).await;
                for _ in 0..50 {
                    let (status, body) = conn.request("GET", "/text", "w0.example.com", b"").await;
                    assert_eq!((status, body.as_slice()), (200, b"worker-0".as_slice()));
                }
            })
        });
        for handle in shared {
            handle.await.expect("shared client task");
        }

        // 4 concurrent clients hitting 4 distinct workers (each leasing its own lane).
        let distinct = (0..4).map(|i| {
            let addr = server.public_addr;
            tokio::spawn(async move {
                let mut conn = KeepAliveClient::connect(addr).await;
                let host = format!("w{i}.example.com");
                let expected = format!("worker-{i}");
                for _ in 0..50 {
                    let (status, body) = conn.request("GET", "/text", &host, b"").await;
                    assert_eq!((status, body.as_slice()), (200, expected.as_bytes()));
                }
            })
        });
        for handle in distinct {
            handle.await.expect("distinct client task");
        }

        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn keep_alive_affinity_reclaims_on_idle_scale_down_and_stalled_worker() {
        let server = TestServer::start(RuntimeConfig {
            idle_ttl: Duration::from_millis(120),
            scale_tick: Duration::from_millis(20),
            request_wall_timeout: Duration::from_millis(250),
            ..RuntimeConfig::default()
        })
        .await;
        server
            .deploy_public(
                "spin",
                r#"
export default {
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/busy") {
      // Pure JS CPU work exceeding the 9ms worker_probe reclaim threshold without
      // relying on Date.now() (which is frozen during synchronous execution).
      let acc = 0;
      for (let i = 0; i < 4000000; i++) acc = (acc + i) | 0;
      return new Response("busy:" + acc);
    }
    if (path === "/hang") {
      while (true) {}
    }
    return new Response("ok");
  }
};
"#,
            )
            .await;

        // 1. Lease lane, let isolate scale down from idle_ttl, then reuse same TCP socket.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..4 {
            let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        }
        tokio::time::sleep(Duration::from_millis(260)).await;
        let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
        assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        drop(conn);

        // 2. Lease lane, run synchronous CPU work longer than worker_probe timeout so
        // the connection reclaims while run_pending() is in flight, and verify the
        // LocalReplySlot wakes the reclaimed home() task cleanly.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..4 {
            let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        }
        let (status, body) = conn.request("GET", "/busy", "spin.example.com", b"").await;
        assert_eq!(status, 200);
        assert!(body.starts_with(b"busy:"));
        let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
        assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        drop(conn);

        // 3. Lease lane, hit an infinite loop terminated by request_wall_timeout,
        // and verify the connection recovers onto a fresh isolate.
        let mut conn = KeepAliveClient::connect(server.public_addr).await;
        for _ in 0..4 {
            let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
            assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        }
        let (status, body) = conn.request("GET", "/hang", "spin.example.com", b"").await;
        assert_eq!(status, 400);
        assert!(
            String::from_utf8_lossy(&body).contains("wall-time limit"),
            "unexpected timeout body: {}",
            String::from_utf8_lossy(&body)
        );
        let (status, body) = conn.request("GET", "/ok", "spin.example.com", b"").await;
        assert_eq!((status, body.as_slice()), (200, b"ok".as_slice()));
        drop(conn);

        server.shutdown().await;
    }
}
