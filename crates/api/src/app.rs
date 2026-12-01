#[path = "worker_connection.rs"]
mod worker_connection;
use crate::handlers::invocation::handle_dev_worker_request;
use crate::handlers::{
    PublicRequestStart, execute_prepared_invocation, handle_private_request, respond,
    start_public_request, track_response,
};
use crate::state::AppState;
use crate::{DEFAULT_INVOKE_MAX_BODY_BYTES, ServerLimits};
use common::{PlatformError, Result};
use http::Request;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing::{error, info, warn};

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
                let affinity = worker_connection::Affinity::configure(&state.public_base_domain);
                let io = TokioIo::new(worker_connection::LaneTcpStream::new(
                    stream,
                    affinity.as_ref(),
                ));
                let observation = affinity.clone();
                let connection = async move {
                    let _permit = permit;
                    let service = service_fn(move |request: Request<Incoming>| {
                        let observation = if let Some(obs) = &observation {
                            obs.observe(&request);
                            obs.needs_response_notification().then(|| obs.clone())
                        } else {
                            None
                        };
                        let started = start_public_request(state.clone(), request);
                        async move {
                            let response = match started {
                                PublicRequestStart::Ready(response) => response,
                                PublicRequestStart::Fast {
                                    state,
                                    prepared,
                                    active_request,
                                } => track_response(
                                    respond(execute_prepared_invocation(state, prepared).await),
                                    active_request,
                                ),
                                PublicRequestStart::Slow(fut) => fut.await,
                            };
                            if let Some(obs) = observation
                                && response.status().is_success()
                            {
                                obs.responded();
                            }
                            Ok::<_, Infallible>(response)
                        }
                    });
                    serve_http_connection(io, service, &limits, remote_addr).await;
                };
                if let Some(affinity) = affinity {
                    tokio::spawn(worker_connection::serve(affinity, connection));
                } else {
                    tokio::spawn(connection);
                }
            }
            ListenerKind::Private => {
                let io = TokioIo::new(worker_connection::LaneTcpStream::new(stream, None));
                tokio::spawn(async move {
                    let _permit = permit;
                    let service = service_fn(move |request: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            Ok::<_, Infallible>(handle_private_request(state, request).await)
                        }
                    });
                    serve_http_connection(io, service, &limits, remote_addr).await;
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

async fn serve_http_connection<S>(
    io: TokioIo<worker_connection::LaneTcpStream>,
    service: S,
    limits: &ServerLimits,
    remote_addr: SocketAddr,
) where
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
