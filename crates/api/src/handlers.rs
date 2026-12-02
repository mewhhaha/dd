pub(crate) mod invocation;
mod observability;
mod routing;
pub(crate) mod util;
#[cfg(feature = "websocket")]
mod websocket;
#[cfg(not(feature = "websocket"))]
#[path = "handlers/websocket_disabled.rs"]
mod websocket;

use crate::state::{ActiveRequestGuard, AppState};
use bytes::Bytes;
use common::{
    DeployBinding, DeployInternalConfig, DeployRequest, DeployResponse, DeployTokenDeleteResponse,
    DeployTokenGetResponse, DeployTokenListResponse, DeployTokenMintRequest,
    DeployTokenMintResponse, DeploymentInspectResponse, DeploymentListResponse, ErrorBody,
    ErrorKind, PlatformError, RollbackRequest, RollbackResponse, UndeployResponse,
    WorkerInvocation, WorkerNameRequest, WorkerOutput,
};
use futures_util::StreamExt;
#[cfg(feature = "websocket")]
use futures_util::{SinkExt, stream::SplitSink};
use http::header::{
    AUTHORIZATION, CONTENT_LENGTH, HOST, HeaderName, HeaderValue, TRANSFER_ENCODING,
    WWW_AUTHENTICATE,
};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body::{Body as HttpBody, Frame as BodyFrame, SizeHint};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
#[cfg(feature = "websocket")]
use hyper::upgrade::OnUpgrade;
#[cfg(feature = "websocket")]
use hyper_util::rt::TokioIo;
#[cfg(feature = "otel")]
use opentelemetry::global;
#[cfg(feature = "otel")]
use opentelemetry::propagation::{Extractor, Injector};
#[cfg(feature = "otel")]
use opentelemetry::trace::TraceContextExt;
use runtime::{CacheLookup, CacheRequest, CacheResponse};
use std::collections::HashSet;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc;
#[cfg(feature = "websocket")]
use tokio_tungstenite::WebSocketStream;
#[cfg(feature = "websocket")]
use tokio_tungstenite::tungstenite::handshake::server::create_response as create_ws_response;
#[cfg(feature = "websocket")]
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, Role};
use tracing::{Instrument, Span};
#[cfg(feature = "otel")]
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

pub type ApiResult<T> = std::result::Result<T, ApiError>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub enum ResponseBody {
    Full {
        body: Full<Bytes>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    },
    TrackedFull {
        body: Full<Bytes>,
        request: Option<ActiveRequestGuard>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    },
    Boxed(BoxBody<Bytes, BoxError>),
}

impl std::fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full { .. } => f.write_str("ResponseBody::Full(..)"),
            Self::TrackedFull { .. } => f.write_str("ResponseBody::TrackedFull(..)"),
            Self::Boxed(_) => f.write_str("ResponseBody::Boxed(..)"),
        }
    }
}

impl HttpBody for ResponseBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<BodyFrame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Full { body, permit } => {
                let result = Pin::new(body)
                    .poll_frame(cx)
                    .map(|frame| frame.map(|res| res.map_err(|never| match never {})));
                if matches!(result, Poll::Ready(None)) {
                    permit.take();
                }
                result
            }
            Self::TrackedFull {
                body,
                request,
                permit,
            } => {
                let result = Pin::new(body)
                    .poll_frame(cx)
                    .map(|frame| frame.map(|res| res.map_err(|never| match never {})));
                if matches!(result, Poll::Ready(None)) {
                    permit.take();
                    if let Some(mut guard) = request.take() {
                        guard.finish();
                    }
                }
                result
            }
            Self::Boxed(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Full { body, .. } | Self::TrackedFull { body, .. } => body.is_end_stream(),
            Self::Boxed(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Full { body, .. } | Self::TrackedFull { body, .. } => body.size_hint(),
            Self::Boxed(body) => body.size_hint(),
        }
    }
}

struct TrackedResponseBody {
    inner: BoxBody<Bytes, BoxError>,
    request: Option<ActiveRequestGuard>,
}

impl TrackedResponseBody {
    fn new(inner: BoxBody<Bytes, BoxError>, request: ActiveRequestGuard) -> Self {
        Self {
            inner,
            request: Some(request),
        }
    }

    fn finish(&mut self) {
        if let Some(mut request) = self.request.take() {
            request.finish();
        }
    }
}

impl HttpBody for TrackedResponseBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<BodyFrame<Self::Data>, Self::Error>>> {
        let result = Pin::new(&mut self.inner).poll_frame(cx);
        if matches!(result, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
            self.finish();
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

pub(crate) fn track_response(
    response: Response<ResponseBody>,
    request: ActiveRequestGuard,
) -> Response<ResponseBody> {
    let (parts, body) = response.into_parts();
    let tracked = match body {
        ResponseBody::Full { body, permit } => ResponseBody::TrackedFull {
            body,
            request: Some(request),
            permit,
        },
        ResponseBody::TrackedFull {
            body,
            request: existing,
            permit,
        } => ResponseBody::Boxed(BoxBody::new(TrackedResponseBody::new(
            ResponseBody::TrackedFull {
                body,
                request: existing,
                permit,
            }
            .boxed(),
            request,
        ))),
        ResponseBody::Boxed(inner) => {
            ResponseBody::Boxed(BoxBody::new(TrackedResponseBody::new(inner, request)))
        }
    };
    Response::from_parts(parts, tracked)
}

#[derive(Debug)]
pub struct ApiError(pub PlatformError);

const REQUEST_BODY_STREAM_CAPACITY: usize = 8;
const HEADER_TRACE_ID: &str = "x-dd-trace-id";
#[cfg(feature = "websocket")]
const HEADER_WS_INTERNAL_PREFIX: &str = "x-dd-";
#[cfg(feature = "websocket")]
const HEADER_WS_SESSION: &str = "x-dd-ws-session";
#[cfg(feature = "websocket")]
const HEADER_WS_BINARY: &str = "x-dd-ws-binary";
#[cfg(feature = "websocket")]
const HEADER_WS_CLOSE_CODE: &str = "x-dd-ws-close-code";
#[cfg(feature = "websocket")]
const HEADER_WS_CLOSE_REASON: &str = "x-dd-ws-close-reason";

pub(crate) fn request_method_forbids_body(method: &Method) -> bool {
    *method == Method::GET || *method == Method::HEAD
}

fn request_content_length(headers: &HeaderMap) -> std::result::Result<Option<u64>, PlatformError> {
    headers
        .get(CONTENT_LENGTH)
        .map(|value| {
            value
                .to_str()
                .map_err(|error| {
                    PlatformError::bad_request(format!("invalid content-length header: {error}"))
                })
                .and_then(|value| {
                    value.trim().parse::<u64>().map_err(|error| {
                        PlatformError::bad_request(format!(
                            "invalid content-length header: {error}"
                        ))
                    })
                })
        })
        .transpose()
}

pub(crate) fn validate_request_body_headers(
    method: &Method,
    headers: &HeaderMap,
    max_body_bytes: usize,
) -> std::result::Result<(), PlatformError> {
    let content_length = request_content_length(headers)?;
    if content_length.is_some_and(|value| value > max_body_bytes as u64) {
        return Err(PlatformError::bad_request(format!(
            "request body too large (max {max_body_bytes} bytes)"
        )));
    }
    if request_method_forbids_body(method)
        && (content_length.is_some_and(|value| value > 0)
            || headers
                .get(TRANSFER_ENCODING)
                .is_some_and(|value| !value.as_bytes().is_empty()))
    {
        return Err(request_body_not_supported(method));
    }
    Ok(())
}

pub(crate) fn request_body_not_supported(method: &Method) -> PlatformError {
    PlatformError::bad_request(format!(
        "{} request bodies are not supported",
        method.as_str()
    ))
}

#[cfg(all(test, not(feature = "websocket")))]
use self::invocation::build_public_request_url;
#[cfg(any(feature = "websocket", test))]
use self::invocation::parse_invoke_request_uri;
#[cfg(test)]
use self::invocation::parse_worker_from_host;
#[cfg(feature = "websocket")]
pub(crate) use self::invocation::{
    build_public_request_url, ensure_public_worker, parse_public_worker_name_from_request,
};
pub(crate) use self::invocation::{
    build_tracked_worker_stream_response, execute_prepared_invocation,
};
pub use self::invocation::{invoke_worker_private, invoke_worker_public};
pub use self::routing::handle_private_request;
pub(crate) use self::routing::{PublicRequestStart, start_public_request};
#[cfg(test)]
pub(crate) use self::routing::{deploy_worker, handle_public_request};
#[cfg(feature = "websocket")]
use self::util::empty_body;
use self::util::inject_current_trace_context;
#[cfg(test)]
use self::util::read_json_body;
pub(crate) use self::util::{annotate_response_with_trace_id, full_body, respond};
use self::util::{
    append_safe_worker_headers, bearer_token_from_headers, json_response, private_auth_response,
    private_request_is_authorized, private_route_requires_auth, public_route_is_reserved,
    read_control_json_body, set_span_parent_from_http_headers, validate_deploy_bindings,
    validate_internal_config, validate_worker_name,
};
use self::websocket::{
    PreparedWebSocketUpgrade, invoke_worker_websocket_private, invoke_worker_websocket_public,
    is_websocket_upgrade, prepare_websocket_upgrade,
};
/// Handler unit tests and runtime-backed tests grouped by behavior.
#[cfg(test)]
mod tests {
    mod admin;
    mod assets;
    mod cache;
    mod deployment;
    mod fixtures;
    mod invocation;
    mod routing;
    #[cfg(feature = "otel")]
    mod tracing;
    mod websocket;

    use super::util::{append_safe_worker_headers, private_token_matches, validate_worker_name};
    use super::{
        build_public_request_url, parse_invoke_request_uri, parse_worker_from_host, read_json_body,
        validate_deploy_bindings, validate_internal_config,
    };
    use bytes::Bytes;
    use common::{DeployBinding, DeployInternalConfig, DeployTraceDestination, ErrorKind};
    use futures_util::stream;
    use http::{HeaderMap, Request};
    use http_body_util::StreamBody;
    use hyper::body::Frame;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn read_json_body_rejects_oversized_stream_before_polling_rest() {
        let polled_second_chunk = Arc::new(AtomicBool::new(false));
        let stream_flag = polled_second_chunk.clone();
        let body_stream = stream::unfold(0, move |index| {
            let stream_flag = stream_flag.clone();
            async move {
                match index {
                    0 => Some((
                        Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from_static(
                            br#"{"name":"#,
                        ))),
                        1,
                    )),
                    1 => {
                        stream_flag.store(true, Ordering::SeqCst);
                        Some((
                            Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from_static(
                                br#""oversized"}"#,
                            ))),
                            2,
                        ))
                    }
                    _ => None,
                }
            }
        });
        let error = read_json_body::<serde_json::Value, _>(StreamBody::new(body_stream), 4)
            .await
            .expect_err("oversized body should fail");

        assert_eq!(error.kind(), ErrorKind::BadRequest);
        assert_eq!(error.to_string(), "request body too large (max 4 bytes)");
        assert!(!polled_second_chunk.load(Ordering::SeqCst));
    }

    #[test]
    fn parse_invoke_path_and_query() {
        let uri: http::Uri = "/v1/invoke/hello/api/v1?x=1&y=2".parse().expect("uri");
        let (worker, url) = parse_invoke_request_uri(uri.path(), uri.path_and_query()).expect("ok");
        assert_eq!(worker, "hello");
        assert_eq!(url, "http://worker/api/v1?x=1&y=2");
    }

    #[test]
    fn parse_invoke_root_path() {
        let uri: http::Uri = "/v1/invoke/hello".parse().expect("uri");
        let (worker, url) = parse_invoke_request_uri(uri.path(), uri.path_and_query()).expect("ok");
        assert_eq!(worker, "hello");
        assert_eq!(url, "http://worker/");
    }

    #[test]
    fn build_public_request_url_ignores_spoofed_forwarded_host_and_proto() {
        let uri: http::Uri = "/rooms/test?x=1".parse().expect("uri");
        let request = Request::builder()
            .uri(uri)
            .header("host", "chat.example.com")
            .header("x-forwarded-host", "chat.wdyt.chat")
            .header("x-forwarded-proto", "https")
            .body(())
            .expect("request");
        let url = build_public_request_url(request.headers(), request.uri()).expect("url");
        assert_eq!(url, "https://chat.example.com/rooms/test?x=1");
    }

    #[test]
    fn build_public_request_url_ignores_spoofed_forwarded_proto() {
        let uri: http::Uri = "/ws".parse().expect("uri");
        let request = Request::builder()
            .uri(uri)
            .header("host", "chat.example.com")
            .header("x-forwarded-proto", "wss")
            .body(())
            .expect("request");
        let url = build_public_request_url(request.headers(), request.uri()).expect("url");
        assert_eq!(url, "https://chat.example.com/ws");
    }

    #[test]
    fn duplicate_bindings_are_rejected() {
        let bindings = vec![
            DeployBinding::Kv {
                binding: "MY_KV".to_string(),
            },
            DeployBinding::Kv {
                binding: "MY_KV".to_string(),
            },
        ];
        assert!(validate_deploy_bindings(&bindings).is_err());
    }

    #[test]
    fn unsafe_worker_and_binding_names_are_rejected() {
        assert!(validate_worker_name("valid-worker").is_ok());
        assert!(validate_worker_name("Uppercase").is_err());
        assert!(validate_worker_name("-leading").is_err());
        assert!(validate_worker_name("trailing-").is_err());
        assert!(
            validate_deploy_bindings(&[DeployBinding::Kv {
                binding: "__proto__".to_string(),
            }])
            .is_err()
        );
    }

    #[test]
    fn worker_response_headers_cannot_control_transport_or_internal_metadata() {
        let mut headers = HeaderMap::new();
        append_safe_worker_headers(
            &mut headers,
            vec![
                ("connection".to_string(), "x-remove".to_string()),
                ("x-remove".to_string(), "bad".to_string()),
                ("content-length".to_string(), "999".to_string()),
                ("transfer-encoding".to_string(), "chunked".to_string()),
                ("x-dd-cache".to_string(), "HIT".to_string()),
                ("set-cookie".to_string(), "a=b".to_string()),
            ],
        );
        assert!(!headers.contains_key("connection"));
        assert!(!headers.contains_key("x-remove"));
        assert!(!headers.contains_key("content-length"));
        assert!(!headers.contains_key("transfer-encoding"));
        assert!(!headers.contains_key("x-dd-cache"));
        assert_eq!(headers.get("set-cookie").expect("cookie"), "a=b");
    }

    #[test]
    fn kv_and_memory_binding_name_collision_is_rejected() {
        let bindings = vec![
            DeployBinding::Kv {
                binding: "SHARED".to_string(),
            },
            DeployBinding::Memory {
                binding: "SHARED".to_string(),
            },
        ];
        assert!(validate_deploy_bindings(&bindings).is_err());
    }

    #[test]
    fn empty_memory_binding_name_is_rejected() {
        let bindings = vec![DeployBinding::Memory {
            binding: String::new(),
        }];
        assert!(validate_deploy_bindings(&bindings).is_err());
    }

    #[test]
    fn service_binding_requires_target_and_unique_name() {
        let missing_target = vec![DeployBinding::Service {
            binding: "AUTH".to_string(),
            service: String::new(),
        }];
        assert!(validate_deploy_bindings(&missing_target).is_err());

        let duplicate = vec![
            DeployBinding::Memory {
                binding: "AUTH".to_string(),
            },
            DeployBinding::Service {
                binding: "AUTH".to_string(),
                service: "auth-worker".to_string(),
            },
        ];
        assert!(validate_deploy_bindings(&duplicate).is_err());
    }

    #[test]
    fn accepts_no_trace_config() {
        let config = DeployInternalConfig::default();
        assert!(validate_internal_config(&config).is_ok());
    }

    #[test]
    fn rejects_empty_trace_worker() {
        let config = DeployInternalConfig {
            trace: Some(DeployTraceDestination {
                worker: " ".to_string(),
                path: "/ingest".to_string(),
            }),
        };
        assert!(validate_internal_config(&config).is_err());
    }

    #[test]
    fn rejects_empty_trace_path() {
        let config = DeployInternalConfig {
            trace: Some(DeployTraceDestination {
                worker: "worker".to_string(),
                path: " ".to_string(),
            }),
        };
        assert!(validate_internal_config(&config).is_err());
    }

    #[test]
    fn rejects_trace_path_without_leading_slash() {
        let config = DeployInternalConfig {
            trace: Some(DeployTraceDestination {
                worker: "worker".to_string(),
                path: "ingest".to_string(),
            }),
        };
        assert!(validate_internal_config(&config).is_err());
    }

    #[test]
    fn accepts_valid_trace_config() {
        let config = DeployInternalConfig {
            trace: Some(DeployTraceDestination {
                worker: "worker".to_string(),
                path: "/ingest".to_string(),
            }),
        };
        assert!(validate_internal_config(&config).is_ok());
    }

    #[test]
    fn private_token_matching_rejects_non_exact_tokens() {
        assert!(private_token_matches("secret-token", " secret-token "));
        assert!(!private_token_matches("secret-token", "secret"));
        assert!(!private_token_matches("secret-token", "secret-token-extra"));
        assert!(!private_token_matches("secret-token", "different-token"));
    }

    #[test]
    fn worker_name_is_extracted_from_subdomain_host() {
        let worker = parse_worker_from_host("echo.example.com:443", "example.com").expect("ok");
        assert_eq!(worker, "echo");
    }

    #[test]
    fn worker_name_is_extracted_with_case_insensitive_host() {
        let worker = parse_worker_from_host("Echo.Example.Com", "EXAMPLE.COM").expect("ok");
        assert_eq!(worker, "echo");
    }

    #[test]
    fn apex_host_is_rejected() {
        let error = parse_worker_from_host("example.com", "example.com").expect_err("error");
        assert_eq!(error.kind(), common::ErrorKind::NotFound);
    }

    #[test]
    fn foreign_host_is_rejected() {
        let error = parse_worker_from_host("echo.other.com", "example.com").expect_err("error");
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn nested_subdomain_host_is_rejected() {
        let error =
            parse_worker_from_host("echo.preview.example.com", "example.com").expect_err("error");
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn websocket_upgrade_checks_required_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("connection", "Upgrade".parse().expect("header"));
        headers.insert("upgrade", "websocket".parse().expect("header"));
        assert!(super::is_websocket_upgrade(&headers));

        let mut non_ws = HeaderMap::new();
        non_ws.insert("connection", "keep-alive".parse().expect("header"));
        non_ws.insert("upgrade", "websocket".parse().expect("header"));
        assert!(!super::is_websocket_upgrade(&non_ws));
    }
}
