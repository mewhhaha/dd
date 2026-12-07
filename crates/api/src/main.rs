use clap::Parser;
use common::{
    DEFAULT_PRIVATE_BIND_ADDR, DEFAULT_PUBLIC_BIND_ADDR, PlatformError, Result,
    first_non_empty_trimmed,
};
use dd_server::ServerConfig;
#[cfg(feature = "otel")]
use opentelemetry::trace::TracerProvider as _;
#[cfg(feature = "otel")]
use opentelemetry::{KeyValue, global};
#[cfg(feature = "otel")]
use opentelemetry_otlp::{Protocol, WithExportConfig};
#[cfg(feature = "otel")]
use opentelemetry_sdk::Resource;
#[cfg(feature = "otel")]
use opentelemetry_sdk::propagation::TraceContextPropagator;
#[cfg(feature = "otel")]
use opentelemetry_sdk::trace::SdkTracerProvider as OTelTracerProvider;
#[cfg(feature = "otel")]
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
#[cfg(feature = "otel")]
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[derive(Parser, Debug)]
#[command(name = "dd_server")]
#[command(about = "Single-node dd worker runtime server")]
#[command(
    after_help = "Config defaults come from env or built-in defaults.\n\nKey env vars:\n  BIND_PUBLIC_ADDR\n  BIND_PRIVATE_ADDR\n  PUBLIC_BASE_DOMAIN\n  DD_ASSETS_DIR\n  DD_PRIVATE_TOKEN\n  PRIVATE_BEARER_TOKEN\n  DD_ALLOW_INSECURE_PRIVATE_LOOPBACK\n  ALLOW_INSECURE_PRIVATE_LOOPBACK\n  OTEL_EXPORTER_OTLP_ENDPOINT\n  DD_OTEL_ENDPOINT\n  DD_OTEL_COLLECTOR_VERIFIED\n  DD_RUNTIME_MAX_GLOBAL_ISOLATES\n  DD_RUNTIME_MAX_ISOLATES_PER_WORKER\n  DD_RUNTIME_MAX_INFLIGHT_PER_ISOLATE\n  DD_RUNTIME_MIN_ISOLATES_PER_WORKER\n  DD_RUNTIME_MAX_CALL_STACK_DEPTH\n  WTIME_MAX_BLOCKS_PER_FN\n  WTIME_MAX_IR_VALS_PER_FN\n  WTIME_MAX_VAL_POOL_PER_FN\n  DD_MEMORY_OUTBOX_MAX_CONCURRENT_SHARDS\n  DD_MEMORY_SNAPSHOT_CACHE_MAX_ENTRIES\n  DD_MEMORY_SNAPSHOT_CACHE_MAX_BYTES"
)]
struct Cli {
    /// Directory containing the companion runtime assets for this server build.
    #[arg(long, env = "DD_ASSETS_DIR", value_name = "PATH")]
    assets_dir: Option<PathBuf>,

    #[arg(long, env = "BIND_PUBLIC_ADDR", default_value = DEFAULT_PUBLIC_BIND_ADDR)]
    bind_public_addr: String,

    #[arg(long, env = "BIND_PRIVATE_ADDR", default_value = DEFAULT_PRIVATE_BIND_ADDR)]
    bind_private_addr: String,

    #[arg(long, env = "PUBLIC_BASE_DOMAIN", default_value = "example.com")]
    public_base_domain: String,

    #[arg(long, env = "DD_PRIVATE_TOKEN")]
    private_token: Option<String>,

    #[arg(long, env = "PRIVATE_BEARER_TOKEN")]
    private_bearer_token: Option<String>,

    #[arg(
        long,
        env = "DD_ALLOW_INSECURE_PRIVATE_LOOPBACK",
        default_value_t = false
    )]
    dd_allow_insecure_private_loopback: bool,

    #[arg(long, env = "ALLOW_INSECURE_PRIVATE_LOOPBACK", default_value_t = false)]
    allow_insecure_private_loopback: bool,

    #[arg(
        long = "runtime-max-global-isolates",
        env = "DD_RUNTIME_MAX_GLOBAL_ISOLATES"
    )]
    runtime_max_global_isolates: Option<usize>,

    #[arg(
        long = "runtime-max-isolates-per-worker",
        env = "DD_RUNTIME_MAX_ISOLATES_PER_WORKER"
    )]
    runtime_max_isolates_per_worker: Option<usize>,

    #[arg(
        long = "runtime-max-inflight-per-isolate",
        env = "DD_RUNTIME_MAX_INFLIGHT_PER_ISOLATE"
    )]
    runtime_max_inflight_per_isolate: Option<usize>,

    #[arg(
        long = "runtime-max-buffered-response-bytes",
        env = "DD_RUNTIME_MAX_BUFFERED_RESPONSE_BYTES"
    )]
    runtime_max_buffered_response_bytes: Option<usize>,

    #[arg(
        long = "runtime-max-buffered-request-bytes",
        env = "DD_RUNTIME_MAX_BUFFERED_REQUEST_BYTES"
    )]
    runtime_max_buffered_request_bytes: Option<usize>,

    #[arg(long, env = "DD_RUNTIME_MAX_BUFFERED_WEBSOCKET_BYTES")]
    runtime_max_buffered_websocket_bytes: Option<usize>,

    #[arg(long, env = "DD_RUNTIME_MAX_BUFFERED_WEBSOCKET_BYTES_PER_SESSION")]
    runtime_max_buffered_websocket_bytes_per_session: Option<usize>,

    #[arg(long, env = "DD_CONTROL_MAX_BUFFERED_BODY_BYTES")]
    control_max_buffered_body_bytes: Option<usize>,

    #[arg(long, env = "DD_CONTROL_BODY_TIMEOUT_SECONDS")]
    control_body_timeout_seconds: Option<u64>,

    #[arg(
        long = "runtime-min-isolates-per-worker",
        env = "DD_RUNTIME_MIN_ISOLATES_PER_WORKER"
    )]
    runtime_min_isolates_per_worker: Option<usize>,

    /// Comma-separated worker names to start during deployment when capacity is available.
    #[arg(long, env = "DD_RUNTIME_PREWARM_WORKERS", value_delimiter = ',')]
    runtime_prewarm_workers: Vec<String>,

    /// Stage and keep the first validated isolate during deployment when capacity is available.
    #[arg(long, env = "DD_RUNTIME_PREWARM_ON_DEPLOY")]
    runtime_prewarm_on_deploy: Option<bool>,

    #[arg(
        long = "memory-outbox-max-concurrent-shards",
        env = "DD_MEMORY_OUTBOX_MAX_CONCURRENT_SHARDS"
    )]
    memory_outbox_max_concurrent_shards: Option<usize>,

    #[arg(long, env = "DD_MEMORY_OUTBOX_MAX_CLAIMED_BYTES")]
    memory_outbox_max_claimed_bytes: Option<usize>,

    #[arg(
        long = "memory-snapshot-cache-max-entries",
        env = "DD_MEMORY_SNAPSHOT_CACHE_MAX_ENTRIES"
    )]
    memory_snapshot_cache_max_entries: Option<usize>,

    #[arg(
        long = "memory-snapshot-cache-max-bytes",
        env = "DD_MEMORY_SNAPSHOT_CACHE_MAX_BYTES"
    )]
    memory_snapshot_cache_max_bytes: Option<usize>,

    #[arg(
        long = "runtime-io-hibernate-after-ms",
        env = "DD_RUNTIME_IO_HIBERNATE_AFTER_MS"
    )]
    runtime_io_hibernate_after_ms: Option<u64>,

    #[arg(
        long = "runtime-idle-hibernate-after-ms",
        env = "DD_RUNTIME_IDLE_HIBERNATE_AFTER_MS"
    )]
    runtime_idle_hibernate_after_ms: Option<u64>,

    #[arg(
        long = "runtime-io-hibernate-storage",
        env = "DD_RUNTIME_IO_HIBERNATE_STORAGE"
    )]
    runtime_io_hibernate_storage: Option<String>,

    /// Maximum nested JS source-body call depth per isolate (1..=16384, default 1024).
    #[arg(
        long = "runtime-max-call-stack-depth",
        env = "DD_RUNTIME_MAX_CALL_STACK_DEPTH"
    )]
    runtime_max_call_stack_depth: Option<u32>,

    /// Per-function x86-64 AOT basic-block cap for wtime (default 262144).
    #[arg(long = "wtime-max-blocks-per-fn", env = "WTIME_MAX_BLOCKS_PER_FN")]
    wtime_max_blocks_per_fn: Option<usize>,

    /// Per-function x86-64 AOT SSA IR value cap for wtime (default 1048576).
    #[arg(long = "wtime-max-ir-vals-per-fn", env = "WTIME_MAX_IR_VALS_PER_FN")]
    wtime_max_ir_vals_per_fn: Option<usize>,

    /// Per-function x86-64 AOT SSA value-pool cap for wtime (default 2097152).
    #[arg(long = "wtime-max-val-pool-per-fn", env = "WTIME_MAX_VAL_POOL_PER_FN")]
    wtime_max_val_pool_per_fn: Option<usize>,
}

fn main() -> Result<()> {
    runtime::configure_process_allocator();
    let default_tokio_workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(2)
        .div_ceil(2)
        .clamp(2, 4);
    let tokio_workers = std::env::var("DD_TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&count| count > 0)
        .unwrap_or(default_tokio_workers);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(tokio_workers)
        .thread_keep_alive(std::time::Duration::from_millis(250))
        .enable_all()
        .build()
        .map_err(|error| PlatformError::internal(format!("tokio runtime init failed: {error}")))?;
    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    let cli = Cli::parse();
    if let Some(dir) = cli.assets_dir {
        runtime::configure_external_assets_dir(&dir)?;
    }
    let otel_provider = init_tracing()?;

    let public_addr: SocketAddr = cli
        .bind_public_addr
        .parse()
        .map_err(|error| PlatformError::internal(format!("invalid BIND_PUBLIC_ADDR: {error}")))?;
    let private_addr: SocketAddr = cli
        .bind_private_addr
        .parse()
        .map_err(|error| PlatformError::internal(format!("invalid BIND_PRIVATE_ADDR: {error}")))?;
    let private_bearer_token = first_non_empty_trimmed([
        cli.private_token.unwrap_or_default(),
        cli.private_bearer_token.unwrap_or_default(),
    ]);
    let allow_insecure_private_loopback =
        cli.dd_allow_insecure_private_loopback || cli.allow_insecure_private_loopback;
    let mut server_config = ServerConfig {
        bind_public_addr: public_addr,
        bind_private_addr: private_addr,
        public_base_domain: cli.public_base_domain,
        private_bearer_token,
        allow_insecure_private_loopback,
        ..ServerConfig::default()
    };
    if let Some(value) = cli.runtime_max_global_isolates {
        server_config.runtime.runtime.max_global_isolates = value;
    }
    if let Some(value) = cli.runtime_max_isolates_per_worker {
        server_config.runtime.runtime.max_isolates_per_worker = value;
    }
    if let Some(value) = cli.runtime_max_inflight_per_isolate {
        server_config.runtime.runtime.max_inflight_per_isolate = value;
    }
    if let Some(value) = cli.runtime_max_buffered_response_bytes {
        server_config.runtime.runtime.max_buffered_response_bytes = value;
    }
    if let Some(value) = cli.runtime_max_buffered_request_bytes {
        server_config.runtime.runtime.max_buffered_request_bytes = value;
    }
    if let Some(value) = cli.runtime_max_buffered_websocket_bytes {
        server_config.runtime.runtime.max_buffered_websocket_bytes = value;
    }
    if let Some(value) = cli.runtime_max_buffered_websocket_bytes_per_session {
        server_config
            .runtime
            .runtime
            .max_buffered_websocket_bytes_per_session = value;
    }
    if let Some(value) = cli.control_max_buffered_body_bytes {
        server_config.limits.max_buffered_control_body_bytes = value;
    }
    if let Some(value) = cli.control_body_timeout_seconds {
        server_config.limits.control_body_timeout = std::time::Duration::from_secs(value);
    }
    if let Some(value) = cli.runtime_min_isolates_per_worker {
        server_config.runtime.runtime.min_isolates = value;
    }
    server_config.runtime.runtime.prewarm_workers = cli
        .runtime_prewarm_workers
        .into_iter()
        .map(|worker| worker.trim().to_owned())
        .filter(|worker| !worker.is_empty())
        .collect();
    if let Some(value) = cli.runtime_prewarm_on_deploy {
        server_config.runtime.runtime.prewarm_on_deploy = value;
    }
    if let Some(value) = cli.memory_outbox_max_concurrent_shards {
        server_config
            .runtime
            .storage
            .memory_outbox_max_concurrent_shards = value;
    }
    if let Some(value) = cli.memory_outbox_max_claimed_bytes {
        server_config
            .runtime
            .storage
            .memory_outbox_max_claimed_bytes = value;
    }
    if let Some(value) = cli.memory_snapshot_cache_max_entries {
        server_config
            .runtime
            .storage
            .memory_snapshot_cache_max_entries = value;
    }
    if let Some(value) = cli.memory_snapshot_cache_max_bytes {
        server_config
            .runtime
            .storage
            .memory_snapshot_cache_max_bytes = value;
    }
    if let Some(ms) = cli.runtime_io_hibernate_after_ms {
        server_config.runtime.runtime.io_hibernate_after = if ms == 0 {
            None
        } else {
            Some(std::time::Duration::from_millis(ms))
        };
    }
    if let Some(ms) = cli.runtime_idle_hibernate_after_ms {
        server_config.runtime.runtime.idle_hibernate_after = if ms == 0 {
            None
        } else {
            Some(std::time::Duration::from_millis(ms))
        };
    }
    if let Some(storage) = cli.runtime_io_hibernate_storage.as_deref() {
        server_config.runtime.runtime.io_hibernate_storage = match storage
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "memory" => runtime::IoHibernationStorage::Memory,
            "disk" => runtime::IoHibernationStorage::Disk,
            other => {
                return Err(PlatformError::bad_request(format!(
                    "invalid DD_RUNTIME_IO_HIBERNATE_STORAGE {other:?}; expected \"memory\" or \"disk\""
                )));
            }
        };
    }
    if let Some(depth) = cli.runtime_max_call_stack_depth {
        server_config.runtime.runtime.max_call_stack_depth = depth;
    }
    if let Some(limit) = cli.wtime_max_blocks_per_fn {
        server_config.runtime.runtime.wtime_max_blocks_per_fn = Some(limit);
    }
    if let Some(limit) = cli.wtime_max_ir_vals_per_fn {
        server_config.runtime.runtime.wtime_max_ir_vals_per_fn = Some(limit);
    }
    if let Some(limit) = cli.wtime_max_val_pool_per_fn {
        server_config.runtime.runtime.wtime_max_val_pool_per_fn = Some(limit);
    }

    let result = dd_server::run(server_config).await;

    shutdown_tracing(otel_provider);
    result
}

fn init_local_logging() {
    if let Ok(env_filter) = EnvFilter::try_from_default_env() {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer())
            .init();
        return;
    }

    // The local formatter is the only consumer of spans in this mode.
    // Apply this before the subscriber allocates an invocation span.
    let default_filter = filter_fn(|metadata| {
        !metadata.is_span()
            || metadata.name() != "http.invoke"
            || metadata.target() != "dd_server::handlers::invocation"
    });
    tracing_subscriber::registry()
        .with(EnvFilter::new("info"))
        .with(default_filter)
        .with(tracing_subscriber::fmt::layer())
        .init();
}

#[cfg(feature = "otel")]
fn init_tracing() -> Result<Option<OTelTracerProvider>> {
    let endpoint = configured_otlp_http_traces_endpoint();
    let endpoint_configured = endpoint.is_some();
    let exporter_enabled = endpoint_configured && otlp_collector_is_operator_verified();
    dd_server::configure_trace_exporter(endpoint_configured, exporter_enabled);
    if endpoint_configured && !exporter_enabled {
        eprintln!(
            "OTLP endpoint configured but exporter disabled; set DD_OTEL_COLLECTOR_VERIFIED=true after verifying the collector"
        );
    }
    if !exporter_enabled {
        init_local_logging();
        return Ok(None);
    }

    let endpoint = endpoint.expect("enabled exporter must have an endpoint");
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .with_protocol(Protocol::HttpBinary)
        .build()
        .map_err(|error| PlatformError::internal(format!("otlp exporter init failed: {error}")))?;
    let resource = Resource::builder_empty()
        .with_attributes([
            KeyValue::new("service.name", "dd-server"),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
        ])
        .build();
    let provider = OTelTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(HealthTrackingExporter(exporter))
        .build();
    let tracer = provider.tracer("dd");
    global::set_text_map_propagator(TraceContextPropagator::new());
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with(tracing_subscriber::fmt::layer())
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .init();
    global::set_tracer_provider(provider.clone());
    Ok(Some(provider))
}

#[cfg(not(feature = "otel"))]
fn init_tracing() -> Result<Option<()>> {
    init_local_logging();
    Ok(None)
}

#[cfg(feature = "otel")]
fn shutdown_tracing(provider: Option<OTelTracerProvider>) {
    if let Some(provider) = provider {
        let _ = provider.shutdown();
    }
}

#[cfg(not(feature = "otel"))]
fn shutdown_tracing(_provider: Option<()>) {}

#[cfg(feature = "otel")]
fn configured_otlp_http_traces_endpoint() -> Option<String> {
    env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.trim().to_string())
        .or_else(|| {
            env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .map(|value| otlp_http_traces_endpoint(&value))
        })
        .or_else(|| {
            env::var("DD_OTEL_ENDPOINT")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .map(|value| otlp_http_traces_endpoint(&value))
        })
}

#[cfg(feature = "otel")]
fn otlp_collector_is_operator_verified() -> bool {
    env::var("DD_OTEL_COLLECTOR_VERIFIED").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

#[cfg(feature = "otel")]
#[derive(Debug)]
struct HealthTrackingExporter<E>(E);

#[cfg(feature = "otel")]
impl<E: SpanExporter> SpanExporter for HealthTrackingExporter<E> {
    async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
        let result = self.0.export(batch).await;
        dd_server::record_trace_export(result.is_ok());
        result
    }

    fn shutdown_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.0.set_resource(resource);
    }
}

#[cfg(feature = "otel")]
fn otlp_http_traces_endpoint(endpoint: &str) -> String {
    let trimmed = endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/traces") {
        return trimmed.to_string();
    }

    format!("{trimmed}/v1/traces")
}

#[cfg(test)]
mod tests {
    use super::Cli;
    #[cfg(feature = "otel")]
    use super::otlp_http_traces_endpoint;
    use clap::Parser;
    use common::first_non_empty_trimmed;

    #[test]
    fn token_selection_uses_first_non_empty_token() {
        let token = first_non_empty_trimmed(["  primary  ", "fallback"]);
        assert_eq!(token.as_deref(), Some("primary"));
    }

    #[test]
    fn token_selection_skips_empty_preferred_token() {
        let token = first_non_empty_trimmed(["  ", "fallback"]);
        assert_eq!(token.as_deref(), Some("fallback"));
    }

    #[test]
    fn token_selection_returns_none_when_all_tokens_are_empty() {
        let token = first_non_empty_trimmed(["", " "]);
        assert!(token.is_none());
    }

    #[test]
    fn assets_dir_flag_parses() {
        let cli = Cli::try_parse_from(["dd_server", "--assets-dir", "/app/assets"])
            .expect("assets directory flag should parse");
        assert_eq!(
            cli.assets_dir.as_deref(),
            Some(std::path::Path::new("/app/assets"))
        );
    }

    #[test]
    fn runtime_tuning_flags_parse() {
        let cli = Cli::try_parse_from([
            "dd_server",
            "--runtime-max-global-isolates",
            "12",
            "--runtime-max-isolates-per-worker",
            "6",
            "--runtime-max-inflight-per-isolate",
            "3",
            "--runtime-min-isolates-per-worker",
            "1",
            "--memory-outbox-max-concurrent-shards",
            "4",
            "--memory-snapshot-cache-max-entries",
            "2048",
            "--memory-snapshot-cache-max-bytes",
            "33554432",
            "--runtime-io-hibernate-after-ms",
            "150",
            "--runtime-io-hibernate-storage",
            "disk",
            "--runtime-max-call-stack-depth",
            "2048",
            "--wtime-max-blocks-per-fn",
            "1048576",
            "--wtime-max-ir-vals-per-fn",
            "4194304",
            "--wtime-max-val-pool-per-fn",
            "8388608",
        ])
        .expect("runtime flags should parse");

        assert_eq!(cli.runtime_max_global_isolates, Some(12));
        assert_eq!(cli.runtime_max_isolates_per_worker, Some(6));
        assert_eq!(cli.runtime_max_inflight_per_isolate, Some(3));
        assert_eq!(cli.runtime_min_isolates_per_worker, Some(1));
        assert_eq!(cli.memory_outbox_max_concurrent_shards, Some(4));
        assert_eq!(cli.memory_snapshot_cache_max_entries, Some(2048));
        assert_eq!(cli.memory_snapshot_cache_max_bytes, Some(33_554_432));
        assert_eq!(cli.runtime_io_hibernate_after_ms, Some(150));
        assert_eq!(cli.runtime_io_hibernate_storage.as_deref(), Some("disk"));
        assert_eq!(cli.runtime_max_call_stack_depth, Some(2048));
        assert_eq!(cli.wtime_max_blocks_per_fn, Some(1_048_576));
        assert_eq!(cli.wtime_max_ir_vals_per_fn, Some(4_194_304));
        assert_eq!(cli.wtime_max_val_pool_per_fn, Some(8_388_608));
    }

    #[cfg(feature = "otel")]
    #[test]
    fn otlp_http_endpoint_appends_trace_path_to_base_endpoint() {
        assert_eq!(
            otlp_http_traces_endpoint("http://collector:4318"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            otlp_http_traces_endpoint("http://collector:4318/"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            otlp_http_traces_endpoint("http://collector:4318/otlp"),
            "http://collector:4318/otlp/v1/traces"
        );
    }

    #[cfg(feature = "otel")]
    #[test]
    fn otlp_http_endpoint_keeps_explicit_trace_path() {
        assert_eq!(
            otlp_http_traces_endpoint("http://collector:4318/v1/traces"),
            "http://collector:4318/v1/traces"
        );
    }
}
