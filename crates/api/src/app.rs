#[path = "fast_http1.rs"]
mod fast_http1;
#[path = "worker_connection.rs"]
mod worker_connection;
use crate::handlers::invocation::handle_dev_worker_request;
use crate::handlers::{
    PublicRequestStart, ResponseBody, build_tracked_worker_stream_response, handle_private_request,
    respond, start_public_request, track_response,
};
use crate::state::{ActiveRequestGuard, AppState};
use crate::{DEFAULT_INVOKE_MAX_BODY_BYTES, ServerLimits};
use common::{PlatformError, Result};
use http::{HeaderMap, Request, Response};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tokio::sync::Semaphore;
use tracing::{error, info, warn};

/// Flat, compact future for public HTTP requests so Hyper's connection state
/// machine never embeds nested invocation async frames or copies them on poll.
enum PublicServiceFuture {
    Ready(Option<Response<ResponseBody>>),
    DirectStream {
        stream: runtime::PendingDirectStream,
        response_headers: HeaderMap,
        active_request: Option<ActiveRequestGuard>,
    },
    Slow(Pin<Box<dyn Future<Output = Response<ResponseBody>> + Send>>),
}

impl Future for PublicServiceFuture {
    type Output = std::result::Result<Response<ResponseBody>, Infallible>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.as_mut().get_mut() {
            Self::Ready(response) => {
                Poll::Ready(Ok(response.take().expect("ready response polled twice")))
            }
            Self::DirectStream {
                stream,
                response_headers,
                active_request,
            } => match Pin::new(stream).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(result) => {
                    let active_request = active_request
                        .take()
                        .expect("direct stream future polled twice");
                    let recycled_headers = std::mem::take(response_headers);
                    let response = match result {
                        Ok(output) => respond(build_tracked_worker_stream_response(
                            output,
                            recycled_headers,
                            active_request,
                        )),
                        Err(error) => track_response(respond(Err(error.into())), active_request),
                    };
                    Poll::Ready(Ok(response))
                }
            },
            Self::Slow(future) => match future.as_mut().poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(response) => Poll::Ready(Ok(response)),
            },
        }
    }
}

pub async fn serve(
    public_addr: SocketAddr,
    private_addr: SocketAddr,
    state: AppState,
    limits: ServerLimits,
) -> Result<()> {
    serve_listeners(public_addr, private_addr, state, limits).await
}

pub async fn serve_until<F>(
    public_addr: SocketAddr,
    private_addr: SocketAddr,
    state: AppState,
    limits: ServerLimits,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    let listeners = serve_listeners(public_addr, private_addr, state.clone(), limits);
    tokio::pin!(listeners);
    tokio::pin!(shutdown);

    tokio::select! {
        result = &mut listeners => result,
        () = &mut shutdown => {
            state.operations.begin_shutdown();
            state.runtime.close_deployment_admission();
            info!(active_requests = state.operations.active_requests(), "shutdown signal received; listeners stopped");
            Ok(())
        }
    }
}

async fn serve_listeners(
    public_addr: SocketAddr,
    private_addr: SocketAddr,
    state: AppState,
    limits: ServerLimits,
) -> Result<()> {
    let public_listener = tokio::net::TcpListener::bind(public_addr)
        .await
        .map_err(|error| PlatformError::internal(error.to_string()))?;
    let private_listener = tokio::net::TcpListener::bind(private_addr)
        .await
        .map_err(|error| PlatformError::internal(error.to_string()))?;

    info!("public tcp listener on http://{}", public_addr);
    info!("private tcp listener on http://{}", private_addr);

    tokio::select! {
        result = serve_public_listener(public_listener, state.clone(), limits.clone()) => result,
        result = serve_private_listener(private_listener, state, limits) => result,
    }
}

async fn serve_public_listener(
    listener: tokio::net::TcpListener,
    state: AppState,
    limits: ServerLimits,
) -> Result<()> {
    let max_connections = limits.max_public_connections;
    serve_listener(
        listener,
        state,
        ListenerKind::Public,
        limits,
        max_connections,
    )
    .await
}

async fn serve_private_listener(
    listener: tokio::net::TcpListener,
    state: AppState,
    limits: ServerLimits,
) -> Result<()> {
    let max_connections = limits.max_private_connections;
    serve_listener(
        listener,
        state,
        ListenerKind::Private,
        limits,
        max_connections,
    )
    .await
}

pub async fn serve_worker_listener(
    listener: tokio::net::TcpListener,
    runtime: runtime::RuntimeService,
    worker_name: String,
) -> Result<()> {
    let deploy_tokens =
        crate::deploy_tokens::DeployTokenStore::from_control_store(runtime.control_store());
    let state = AppState::new(
        runtime,
        deploy_tokens,
        DEFAULT_INVOKE_MAX_BODY_BYTES,
        String::new(),
        None,
    );
    let limits = ServerLimits::default();
    let max_connections = limits.max_public_connections;
    serve_listener(
        listener,
        state,
        ListenerKind::Worker(worker_name),
        limits,
        max_connections,
    )
    .await
}

#[derive(Clone)]
enum ListenerKind {
    Public,
    Private,
    Worker(String),
}

impl ListenerKind {
    fn label(&self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
            Self::Worker(_) => "worker",
        }
    }
}

async fn serve_listener(
    listener: tokio::net::TcpListener,
    state: AppState,
    kind: ListenerKind,
    limits: ServerLimits,
    max_connections: usize,
) -> Result<()> {
    if max_connections == 0 {
        return Err(PlatformError::internal(
            "listener max connections must be greater than zero",
        ));
    }
    let admission = Arc::new(Semaphore::new(max_connections));
    let active_connections = Arc::new(AtomicUsize::new(0));
    let reclaimed_catalog_version = Arc::new(AtomicU64::new(0));
    loop {
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .map_err(|_| PlatformError::internal("listener admission semaphore closed"))?;
        let (stream, remote_addr) = listener
            .accept()
            .await
            .map_err(|error| PlatformError::internal(error.to_string()))?;
        if let Err(error) = stream.set_nodelay(true) {
            warn!(
                %remote_addr,
                listener = kind.label(),
                error = %error,
                "failed to enable TCP_NODELAY on accepted connection"
            );
        }
        let state = state.clone();
        let kind = kind.clone();
        let limits = limits.clone();
        match kind {
            ListenerKind::Public => {
                struct ActiveConnectionGuard(Option<Arc<AtomicUsize>>);
                impl ActiveConnectionGuard {
                    fn new(counter: Arc<AtomicUsize>) -> Self {
                        counter.fetch_add(1, Ordering::AcqRel);
                        Self(Some(counter))
                    }
                    fn finish(mut self) -> usize {
                        self.0
                            .take()
                            .expect("active connection guard finished once")
                            .fetch_sub(1, Ordering::AcqRel)
                            - 1
                    }
                }
                impl Drop for ActiveConnectionGuard {
                    fn drop(&mut self) {
                        if let Some(counter) = self.0.take() {
                            counter.fetch_sub(1, Ordering::AcqRel);
                        }
                    }
                }

                let affinity = worker_connection::Affinity::new();
                let lane_stream = worker_connection::LaneTcpStream::new(stream, Some(&affinity));
                let runtime = state.runtime.clone();
                let connection_affinity = affinity.clone();
                let active_guard = ActiveConnectionGuard::new(Arc::clone(&active_connections));
                let idle_connections = Arc::clone(&active_connections);
                let reclaimed_version = Arc::clone(&reclaimed_catalog_version);
                let connection = async move {
                    fast_http1::serve_public_connection(
                        lane_stream,
                        state.clone(),
                        connection_affinity,
                        limits,
                        remote_addr,
                    )
                    .await;
                    drop(permit);
                    // Once all public connections drain after a deploy, reclaim cold
                    // Hyper/control-plane `.text` once so idle PSS stays minimal without
                    // faulting hot serving `.text` on the first post-deploy request.
                    let remaining = active_guard.finish();
                    let catalog_version = state.runtime.route_catalog_version();
                    if remaining == 0
                        && catalog_version > 0
                        && state.operations.active_requests() == 0
                    {
                        static LAST_IDLE_TRIM_MS: AtomicU64 = AtomicU64::new(0);
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        let catalog_changed = reclaimed_version
                            .swap(catalog_version, Ordering::AcqRel)
                            != catalog_version;
                        let prev_trim = LAST_IDLE_TRIM_MS.load(Ordering::Relaxed);
                        let trim_due = catalog_changed
                            || (now_ms.saturating_sub(prev_trim) >= 250
                                && LAST_IDLE_TRIM_MS
                                    .compare_exchange(
                                        prev_trim,
                                        now_ms,
                                        Ordering::AcqRel,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok());
                        if catalog_changed {
                            LAST_IDLE_TRIM_MS.store(now_ms, Ordering::Release);
                        }
                        if trim_due {
                            runtime::reclaim_idle_bootstrap_snapshots(Some(
                                std::time::Duration::from_millis(150),
                            ));
                            runtime::reclaim_process_allocator_pages();
                            if catalog_changed {
                                runtime::reclaim_cold_host_text_pages();
                            }
                            // If a burst of cold starts happened within the last 150 ms, schedule a
                            // single deferred idle sweep so resting PSS still drops once the burst ends.
                            let state = state.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(std::time::Duration::from_millis(160)).await;
                                if idle_connections.load(Ordering::Acquire) == 0
                                    && state.operations.active_requests() == 0
                                {
                                    let _ = runtime::reclaim_idle_bootstrap_snapshots(Some(
                                        std::time::Duration::from_millis(150),
                                    ));
                                    runtime::reclaim_process_allocator_pages();
                                }
                            });
                        }
                    }
                };
                tokio::spawn(worker_connection::serve(runtime, affinity, connection));
            }
            ListenerKind::Private => {
                let io = TokioIo::new(worker_connection::LaneTcpStream::new(stream, None));
                tokio::spawn(async move {
                    let _permit = permit;
                    let service = service_fn(move |request: Request<Incoming>| {
                        let state = state.clone();
                        async move { Ok::<_, Infallible>(handle_private_request(state, request).await) }
                    });
                    serve_http_connection(io, service, &limits, remote_addr).await;
                    // Reclaim cold allocator pages after the control-plane connection closes
                    // without unmapping serving `.text` that deploy prewarming just faulted in.
                    runtime::reclaim_process_allocator_pages();
                });
            }
            ListenerKind::Worker(name) => {
                let io = TokioIo::new(worker_connection::LaneTcpStream::new(stream, None));
                tokio::spawn(async move {
                    let _permit = permit;
                    let service = service_fn(move |request: Request<Incoming>| {
                        let state = state.clone();
                        let name = name.clone();
                        async move {
                            Ok::<_, Infallible>(
                                handle_dev_worker_request(state, request, name).await,
                            )
                        }
                    });
                    serve_http_connection(io, service, &limits, remote_addr).await;
                });
            }
        }
    }
}

async fn serve_public_hyper_fallback(
    stream: fast_http1::PrefixedLaneStream,
    state: AppState,
    mut limits: ServerLimits,
    remaining_header_timeout: std::time::Duration,
    remote_addr: SocketAddr,
) {
    // Carry the remaining header budget from the fast lane into Hyper so a
    // slow header cannot double its timeout across the handoff.
    limits.header_read_timeout = limits.header_read_timeout.min(remaining_header_timeout);
    let io = TokioIo::new(stream);
    let service = service_fn(move |request: Request<Incoming>| {
        // Fallback is terminal for worker-lane affinity; never re-acquire after handoff.
        match start_public_request(&state, request) {
            PublicRequestStart::Ready(response) => PublicServiceFuture::Ready(Some(response)),
            PublicRequestStart::DirectStream {
                stream,
                response_headers,
                active_request,
            } => PublicServiceFuture::DirectStream {
                stream,
                response_headers,
                active_request: Some(active_request),
            },
            PublicRequestStart::Slow(future) => PublicServiceFuture::Slow(future),
        }
    });
    serve_http_connection(io, service, &limits, remote_addr).await;
}

async fn serve_http_connection<I, S>(
    io: TokioIo<I>,
    service: S,
    limits: &ServerLimits,
    remote_addr: SocketAddr,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    S: hyper::service::Service<
            Request<Incoming>,
            Response = http::Response<crate::handlers::ResponseBody>,
            Error = Infallible,
        >,
    S::Future: Future<Output = std::result::Result<S::Response, S::Error>> + Send + 'static,
{
    let mut builder = AutoBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_read_timeout)
        .max_headers(limits.max_headers);
    builder
        .http2()
        .timer(TokioTimer::new())
        .keep_alive_interval(limits.http2_keep_alive_interval)
        .keep_alive_timeout(limits.http2_keep_alive_timeout);
    if let Err(error) = builder.serve_connection_with_upgrades(io, service).await {
        error!(%remote_addr, error = %error, "http connection failed");
    }
}
