//! Zero-allocation HTTP/1.1 fast lane for public keep-alive `GET`/`HEAD`
//! requests. Any request outside the strict fast subset (bodies, upgrades,
//! HTTP/2, pipelining, active tracing, assets, front-cache, or non-standard
//! framing) hands its unread buffer and socket untouched to Hyper.

use super::serve_public_hyper_fallback;
use super::worker_connection::{Affinity, LaneTcpStream};
use crate::ServerLimits;
use crate::handlers::invocation::{
    invoke_span_is_disabled, next_request_id_into, parse_worker_from_host_cow,
};
use crate::handlers::util::public_route_is_reserved;
use crate::state::AppState;
use common::{ErrorBody, ErrorKind, PlatformError, WorkerInvocation};
use http::StatusCode;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const INITIAL_READ_BUF_BYTES: usize = 2048;
const INITIAL_WRITE_BUF_BYTES: usize = 1024;
const MAX_RETAINED_BUF_BYTES: usize = 4096;
const MAX_FAST_HEADER_BYTES: usize = 16 * 1024;
const MAX_FAST_BODY_BYTES: usize = 64 * 1024;
const MAX_FAST_HEADER_NAME_BYTES: usize = 128;
const MAX_RESPONSE_HEADERS: usize = 256;
const MAX_RESPONSE_HEADER_TOTAL_BYTES: usize = 64 * 1024;
const INLINE_BODY_WRITE_LIMIT: usize = 8 * 1024;
const MAX_STACK_HEADERS: usize = 16;
const KEEP_ALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_PROGRESS_TIMEOUT: Duration = Duration::from_secs(30);

/// Replays already-read bytes before delegating to the underlying `LaneTcpStream`.
pub(super) struct PrefixedLaneStream {
    prefix: Vec<u8>,
    pos: usize,
    stream: LaneTcpStream,
}

impl PrefixedLaneStream {
    pub(super) fn new(prefix: Vec<u8>, stream: LaneTcpStream) -> Self {
        Self {
            prefix,
            pos: 0,
            stream,
        }
    }
}

impl AsyncRead for PrefixedLaneStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.prefix.len() {
            let remaining = &self.prefix[self.pos..];
            let to_copy = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..to_copy]);
            self.pos += to_copy;
            if self.pos == self.prefix.len() {
                self.prefix = Vec::new();
                self.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedLaneStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FastMethod {
    Get,
    Head,
    Post,
    Put,
    Patch,
    Delete,
    Options,
}

impl FastMethod {
    fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
            Self::Options => "OPTIONS",
        }
    }

    #[inline]
    fn allows_body(self) -> bool {
        !matches!(self, Self::Get | Self::Head)
    }
}

struct ParsedRequest<'a> {
    method: FastMethod,
    target: &'a str,
    path: &'a str,
    host: &'a str,
    content_length: usize,
    close_after: bool,
    headers: ParsedHeaders<'a>,
}

#[allow(clippy::large_enum_variant)]
enum ParsedHeaders<'a> {
    Inline {
        items: [(&'a str, &'a str); MAX_STACK_HEADERS],
        len: usize,
    },
    Heap(Vec<(&'a str, &'a str)>),
}

impl<'a> ParsedHeaders<'a> {
    fn new() -> Self {
        Self::Inline {
            items: [("", ""); MAX_STACK_HEADERS],
            len: 0,
        }
    }

    fn push(&mut self, item: (&'a str, &'a str)) {
        match self {
            Self::Inline { items, len } => {
                if *len < MAX_STACK_HEADERS {
                    items[*len] = item;
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(MAX_STACK_HEADERS * 2);
                    vec.extend_from_slice(&items[..*len]);
                    vec.push(item);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(item),
        }
    }

    fn as_slice(&self) -> &[(&'a str, &'a str)] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

enum HeaderRead {
    Complete(usize),
    Fallback,
    Close,
    Error(io::Error),
}

const MAX_CACHED_ROUTES: usize = 256;

struct ThreadRouteCache {
    catalog_version: u64,
    base_domain: String,
    by_host: HashMap<String, runtime::PublicWorkerRoute>,
}

impl ThreadRouteCache {
    fn new() -> Self {
        Self {
            catalog_version: 0,
            base_domain: String::new(),
            by_host: HashMap::new(),
        }
    }

    fn sync(&mut self, catalog_version: u64, base_domain: &str) {
        if self.catalog_version != catalog_version || self.base_domain != base_domain {
            self.by_host.clear();
            self.catalog_version = catalog_version;
            if self.base_domain != base_domain {
                self.base_domain.clear();
                self.base_domain.push_str(base_domain);
            }
        }
    }

    fn get(
        &mut self,
        host: &str,
        catalog_version: u64,
        base_domain: &str,
    ) -> Option<runtime::PublicWorkerRoute> {
        self.sync(catalog_version, base_domain);
        self.by_host.get(host).cloned()
    }

    fn insert(
        &mut self,
        host: &str,
        catalog_version: u64,
        base_domain: &str,
        route: runtime::PublicWorkerRoute,
    ) {
        self.sync(catalog_version, base_domain);
        if self.by_host.len() >= MAX_CACHED_ROUTES {
            self.by_host.clear();
        }
        self.by_host.entry(host.to_owned()).or_insert(route);
    }
}

thread_local! {
    static THREAD_ROUTE_CACHE: RefCell<ThreadRouteCache> = RefCell::new(ThreadRouteCache::new());
}

struct RouteCache {
    catalog_version: u64,
    last: Option<(String, runtime::PublicWorkerRoute)>,
}

impl RouteCache {
    fn new() -> Self {
        Self {
            catalog_version: 0,
            last: None,
        }
    }

    fn get_last(&mut self, host: &str, catalog_version: u64) -> Option<&runtime::PublicWorkerRoute> {
        if self.catalog_version != catalog_version {
            self.last = None;
            self.catalog_version = catalog_version;
            return None;
        }
        if let Some((ref last_host, ref route)) = self.last
            && last_host == host
        {
            return Some(route);
        }
        None
    }

    fn set_last(
        &mut self,
        host: &str,
        catalog_version: u64,
        route: runtime::PublicWorkerRoute,
    ) -> &runtime::PublicWorkerRoute {
        self.catalog_version = catalog_version;
        match &mut self.last {
            Some((saved_host, saved_route)) => {
                saved_host.clear();
                saved_host.push_str(host);
                *saved_route = route;
            }
            slot => *slot = Some((host.to_owned(), route)),
        }
        &self.last.as_ref().expect("populated last route").1
    }
}

pub(super) async fn serve_public_connection(
    mut stream: LaneTcpStream,
    state: AppState,
    affinity: Arc<Affinity>,
    limits: ServerLimits,
    remote_addr: SocketAddr,
) {
    let mut read_buf: Vec<u8> = Vec::new();
    let mut write_buf: Vec<u8> = Vec::new();
    let mut handled_requests: u64 = 0;
    let mut route_cache = RouteCache::new();
    let mut idle_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
    let mut body_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;

    loop {
        read_buf.clear();
        if read_buf.capacity() > MAX_RETAINED_BUF_BYTES {
            read_buf = Vec::with_capacity(INITIAL_READ_BUF_BYTES);
        } else if read_buf.capacity() == 0 {
            read_buf.reserve(INITIAL_READ_BUF_BYTES);
        }

        // First request must arrive within `header_read_timeout` so idle sockets
        // cannot hold admission permits indefinitely; subsequent keep-alive
        // requests are bounded by `KEEP_ALIVE_IDLE_TIMEOUT`.
        let first_byte_timeout = if handled_requests == 0 {
            limits.header_read_timeout
        } else {
            KEEP_ALIVE_IDLE_TIMEOUT
        };
        let n = match read_capped_with_timeout(
            &mut stream,
            &mut read_buf,
            MAX_FAST_HEADER_BYTES + 1,
            first_byte_timeout,
            &mut idle_sleep,
        )
        .await
        {
            Ok(Some(0)) | Ok(None) => return,
            Ok(Some(n)) => n,
            Err(error) => {
                log_io_error(remote_addr, error);
                return;
            }
        };
        debug_assert!(n > 0);
        let header_read_timeout = limits.header_read_timeout;
        let mut header_deadline: Option<tokio::time::Instant> = None;
        let deadline_for = |slot: &mut Option<tokio::time::Instant>| {
            *slot.get_or_insert_with(|| tokio::time::Instant::now() + header_read_timeout)
        };

        let header_end = match find_header_end(&read_buf, 0) {
            Some(end) if end <= MAX_FAST_HEADER_BYTES => end,
            Some(_) => {
                return handoff_to_hyper(
                    stream,
                    read_buf,
                    state,
                    affinity,
                    limits,
                    deadline_for(&mut header_deadline),
                    remote_addr,
                )
                .await;
            }
            None => {
                if read_buf.len() > MAX_FAST_HEADER_BYTES || !starts_like_fast_method(&read_buf) {
                    return handoff_to_hyper(
                        stream,
                        read_buf,
                        state,
                        affinity,
                        limits,
                        deadline_for(&mut header_deadline),
                        remote_addr,
                    )
                    .await;
                }
                let deadline = deadline_for(&mut header_deadline);
                match read_remaining_headers(&mut stream, &mut read_buf, deadline).await {
                    HeaderRead::Complete(end) => end,
                    HeaderRead::Fallback => {
                        return handoff_to_hyper(
                            stream,
                            read_buf,
                            state,
                            affinity,
                            limits,
                            deadline,
                            remote_addr,
                        )
                        .await;
                    }
                    HeaderRead::Close => return,
                    HeaderRead::Error(error) => {
                        log_io_error(remote_addr, error);
                        return;
                    }
                }
            }
        };

        let head = &read_buf[..header_end - 4];
        let Some(parsed) = parse_fast_request(head, limits.max_headers) else {
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        };

        let Some(total_len) = header_end.checked_add(parsed.content_length) else {
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        };
        // Reject body sizes over the configured invoke limit and any pipelined
        // trailing bytes after the request body by handing off to Hyper.
        if parsed.content_length > state.invoke_max_body_bytes || read_buf.len() > total_len {
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        }

        if parsed.method == FastMethod::Get && parsed.path == "/healthz" {
            affinity.observe_non_worker_route();
            let close_after = parsed.close_after;
            if let Err(error) =
                write_healthz_response(&mut stream, &mut write_buf, close_after).await
            {
                log_io_error(remote_addr, error);
                return;
            }
            handled_requests = handled_requests.saturating_add(1);
            if close_after {
                return;
            }
            continue;
        }

        if matches!(parsed.path, "/healthz" | "/readyz" | "/v1/deploy")
            || public_route_is_reserved(parsed.path)
            || !invoke_span_is_disabled()
        {
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        }

        let Some(mut active_request) = state.operations.try_begin_request_scoped() else {
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        };

        let catalog_version = state.runtime.route_catalog_version();
        let has_last_route = route_cache.get_last(parsed.host, catalog_version).is_some();
        let route = if has_last_route {
            route_cache
                .get_last(parsed.host, catalog_version)
                .expect("cached route checked above")
        } else if let Some(shared_route) = THREAD_ROUTE_CACHE
            .with_borrow_mut(|cache| cache.get(parsed.host, catalog_version, &state.public_base_domain))
        {
            route_cache.set_last(parsed.host, catalog_version, shared_route)
        } else {
            let Ok(worker_name) =
                parse_worker_from_host_cow(parsed.host, &state.public_base_domain)
            else {
                drop(active_request);
                return handoff_to_hyper(
                    stream,
                    read_buf,
                    state,
                    affinity,
                    limits,
                    deadline_for(&mut header_deadline),
                    remote_addr,
                )
                .await;
            };
            let Some(route) = state.runtime.public_worker_route(worker_name.as_ref()) else {
                drop(active_request);
                return handoff_to_hyper(
                    stream,
                    read_buf,
                    state,
                    affinity,
                    limits,
                    deadline_for(&mut header_deadline),
                    remote_addr,
                )
                .await;
            };
            THREAD_ROUTE_CACHE.with_borrow_mut(|cache| {
                cache.insert(
                    parsed.host,
                    catalog_version,
                    &state.public_base_domain,
                    route.clone(),
                );
            });
            route_cache.set_last(parsed.host, catalog_version, route)
        };

        if route.is_cache_enabled() {
            drop(active_request);
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        }

        let headers = runtime::worker_http::collect_request_headers_lowercase(
            parsed.headers.as_slice().iter().copied(),
        );

        if route.has_assets()
            && route
                .resolve_asset(
                    parsed.method.as_str(),
                    Some(parsed.host),
                    parsed.path,
                    &headers,
                )
                .is_some()
        {
            drop(active_request);
            return handoff_to_hyper(
                stream,
                read_buf,
                state,
                affinity,
                limits,
                deadline_for(&mut header_deadline),
                remote_addr,
            )
            .await;
        }

        affinity.observe_fast(parsed.host, route.worker_name());

        let method = parsed.method;
        let close_after = parsed.close_after;
        let content_length = parsed.content_length;
        let (mut method_buf, mut url_buf, mut request_id_buf) =
            runtime::worker_http::take_request_strings();
        method_buf.clear();
        method_buf.push_str(method.as_str());
        build_https_url_into(parsed.host, parsed.target, &mut url_buf);
        request_id_buf.clear();

        // Release borrows on `read_buf` before reading any remaining body bytes
        // or awaiting worker execution.
        if read_buf.len() < total_len {
            match read_remaining_body(
                &mut stream,
                &mut read_buf,
                total_len,
                BODY_READ_TIMEOUT,
                &mut body_sleep,
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    log_io_error(remote_addr, error);
                    return;
                }
            }
        }
        let body = if content_length > 0 {
            read_buf[header_end..total_len].to_vec()
        } else {
            Vec::new()
        };

        let invocation = WorkerInvocation {
            method: method_buf,
            url: url_buf,
            headers,
            body,
            request_id: request_id_buf,
        };

        let result = match state
            .runtime
            .try_start_direct_public_stream_ref(route, invocation)
        {
            Ok(pending) => pending.await,
            Err(mut invocation) => {
                next_request_id_into(&mut invocation.request_id);
                state
                    .runtime
                    .invoke_stream_target(
                        runtime::InvocationTarget::Public(route.clone()),
                        invocation,
                        None,
                    )
                    .await
            }
        };

        let should_close = match result {
            Ok(output) => {
                let is_success = (200..300).contains(&output.status);
                let write_res =
                    write_worker_response(&mut stream, &mut write_buf, method, output, close_after)
                        .await;
                active_request.finish();
                if let Err(error) = write_res {
                    log_io_error(remote_addr, error);
                    return;
                }
                if !close_after && is_success {
                    affinity.responded();
                }
                close_after
            }
            Err(error) => {
                let write_res =
                    write_error_response(&mut stream, &mut write_buf, method, error, close_after)
                        .await;
                active_request.finish();
                if let Err(io_err) = write_res {
                    log_io_error(remote_addr, io_err);
                    return;
                }
                close_after
            }
        };

        handled_requests = handled_requests.saturating_add(1);
        if write_buf.capacity() > MAX_RETAINED_BUF_BYTES {
            write_buf = Vec::with_capacity(INITIAL_WRITE_BUF_BYTES);
        }
        if should_close {
            return;
        }
    }
}

async fn handoff_to_hyper(
    stream: LaneTcpStream,
    read_buf: Vec<u8>,
    state: AppState,
    affinity: Arc<Affinity>,
    limits: ServerLimits,
    header_deadline: tokio::time::Instant,
    remote_addr: SocketAddr,
) {
    let remaining = header_deadline.saturating_duration_since(tokio::time::Instant::now());
    // Fallback is always terminal for worker-lane affinity; if currently running
    // on the worker thread, yield back to the independent home executor before
    // Hyper's first poll.
    if affinity.reclaim_terminal() {
        tokio::task::yield_now().await;
    }
    if remaining.is_zero() {
        return;
    }
    let prefixed = PrefixedLaneStream::new(read_buf, stream);
    serve_public_hyper_fallback(prefixed, state, limits, remaining, remote_addr).await;
}

async fn read_remaining_headers(
    stream: &mut LaneTcpStream,
    read_buf: &mut Vec<u8>,
    header_deadline: tokio::time::Instant,
) -> HeaderRead {
    let read_fut = async {
        loop {
            let prev_len = read_buf.len();
            if prev_len > MAX_FAST_HEADER_BYTES {
                return HeaderRead::Fallback;
            }
            let remaining_cap = (MAX_FAST_HEADER_BYTES + 1) - prev_len;
            match read_capped(stream, read_buf, remaining_cap).await {
                Ok(0) => return HeaderRead::Close,
                Ok(_) => {}
                Err(error) => return HeaderRead::Error(error),
            }
            if let Some(end) = find_header_end(read_buf, prev_len.saturating_sub(3)) {
                return if end <= MAX_FAST_HEADER_BYTES {
                    HeaderRead::Complete(end)
                } else {
                    HeaderRead::Fallback
                };
            }
            if read_buf.len() > MAX_FAST_HEADER_BYTES {
                return HeaderRead::Fallback;
            }
            if !starts_like_fast_method(read_buf) {
                return HeaderRead::Fallback;
            }
        }
    };
    match tokio::time::timeout_at(header_deadline, read_fut).await {
        Ok(res) => res,
        Err(_) => HeaderRead::Close,
    }
}

async fn read_remaining_body(
    stream: &mut LaneTcpStream,
    read_buf: &mut Vec<u8>,
    total_len: usize,
    timeout: Duration,
    sleep: &mut Option<Pin<Box<tokio::time::Sleep>>>,
) -> io::Result<bool> {
    let mut deadline: Option<tokio::time::Instant> = None;
    while read_buf.len() < total_len {
        let remaining = total_len - read_buf.len();
        let remaining_timeout = match deadline {
            Some(d) => match d.checked_duration_since(tokio::time::Instant::now()) {
                Some(dur) if !dur.is_zero() => dur,
                _ => return Ok(false),
            },
            None => timeout,
        };
        match read_capped_with_timeout(stream, read_buf, remaining, remaining_timeout, sleep)
            .await?
        {
            Some(0) | None => return Ok(false),
            Some(_) => {
                if read_buf.len() < total_len && deadline.is_none() {
                    deadline = Some(tokio::time::Instant::now() + timeout);
                }
            }
        }
    }
    Ok(true)
}

async fn read_capped(
    stream: &mut LaneTcpStream,
    read_buf: &mut Vec<u8>,
    max_additional: usize,
) -> io::Result<usize> {
    if max_additional == 0 {
        return Ok(0);
    }
    let start_len = read_buf.len();
    let want = max_additional.min(INITIAL_READ_BUF_BYTES);
    if read_buf.capacity() - start_len < want {
        read_buf.reserve(want);
    }
    poll_fn(|cx| {
        let spare = read_buf.spare_capacity_mut();
        let cap = spare.len().min(max_additional);
        let mut rbuf = ReadBuf::uninit(&mut spare[..cap]);
        match Pin::new(&mut *stream).poll_read(cx, &mut rbuf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                let n = rbuf.filled().len();
                // SAFETY: `poll_read` initialized `n` bytes in `spare[..n]`.
                unsafe {
                    read_buf.set_len(start_len + n);
                }
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        }
    })
    .await
}

/// Reads up to `max_additional` bytes with a deadline, avoiding arming a Tokio
/// timer when data is already ready on the first poll and reusing a single
/// connection-local `Sleep` allocation across keep-alive reads.
async fn read_capped_with_timeout(
    stream: &mut LaneTcpStream,
    read_buf: &mut Vec<u8>,
    max_additional: usize,
    timeout: Duration,
    sleep: &mut Option<Pin<Box<tokio::time::Sleep>>>,
) -> io::Result<Option<usize>> {
    if max_additional == 0 {
        return Ok(Some(0));
    }
    let start_len = read_buf.len();
    let want = max_additional.min(INITIAL_READ_BUF_BYTES);
    if read_buf.capacity() - start_len < want {
        read_buf.reserve(want);
    }
    let mut armed = false;
    poll_fn(|cx| {
        let spare = read_buf.spare_capacity_mut();
        let cap = spare.len().min(max_additional);
        let mut rbuf = ReadBuf::uninit(&mut spare[..cap]);
        match Pin::new(&mut *stream).poll_read(cx, &mut rbuf) {
            Poll::Ready(Ok(())) => {
                let n = rbuf.filled().len();
                // SAFETY: `poll_read` initialized `n` bytes in `spare[..n]`.
                unsafe {
                    read_buf.set_len(start_len + n);
                }
                Poll::Ready(Ok(Some(n)))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => {
                let timer = match sleep.as_mut() {
                    Some(existing) => {
                        if !armed {
                            let target = tokio::time::Instant::now() + timeout;
                            let prev = existing.deadline();
                            if prev > target
                                || target.saturating_duration_since(prev) >= Duration::from_secs(1)
                            {
                                existing.as_mut().reset(target);
                            }
                            armed = true;
                        }
                        existing
                    }
                    None => {
                        armed = true;
                        sleep.insert(Box::pin(tokio::time::sleep(timeout)))
                    }
                };
                if timer.as_mut().poll(cx).is_ready() {
                    Poll::Ready(Ok(None))
                } else {
                    Poll::Pending
                }
            }
        }
    })
    .await
}

const FAST_METHOD_PREFIXES: [&[u8]; 7] = [
    b"GET ",
    b"HEAD ",
    b"POST ",
    b"PUT ",
    b"PATCH ",
    b"DELETE ",
    b"OPTIONS ",
];

#[inline]
fn starts_like_fast_method(buf: &[u8]) -> bool {
    FAST_METHOD_PREFIXES.iter().any(|prefix| {
        let n = buf.len().min(prefix.len());
        buf[..n] == prefix[..n]
    })
}

#[inline]
fn find_header_end(buf: &[u8], start: usize) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    let from = start.min(buf.len() - 4);
    buf[from..]
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| from + pos + 4)
}

fn parse_fast_request(head: &[u8], max_headers: usize) -> Option<ParsedRequest<'_>> {
    let mut rest = head;
    let req_line = match split_crlf(rest) {
        Some((line, tail)) => {
            rest = tail;
            line
        }
        None => {
            rest = &[];
            head
        }
    };

    let (method, after_method) = if let Some(tail) = req_line.strip_prefix(b"GET ") {
        (FastMethod::Get, tail)
    } else if let Some(tail) = req_line.strip_prefix(b"POST ") {
        (FastMethod::Post, tail)
    } else if let Some(tail) = req_line.strip_prefix(b"HEAD ") {
        (FastMethod::Head, tail)
    } else if let Some(tail) = req_line.strip_prefix(b"PUT ") {
        (FastMethod::Put, tail)
    } else if let Some(tail) = req_line.strip_prefix(b"PATCH ") {
        (FastMethod::Patch, tail)
    } else if let Some(tail) = req_line.strip_prefix(b"DELETE ") {
        (FastMethod::Delete, tail)
    } else {
        let tail = req_line.strip_prefix(b"OPTIONS ")?;
        (FastMethod::Options, tail)
    };

    let target_bytes = after_method.strip_suffix(b" HTTP/1.1")?;
    if target_bytes.is_empty()
        || target_bytes[0] != b'/'
        || target_bytes.len() >= usize::from(u16::MAX)
        || !is_valid_origin_form_target(target_bytes)
    {
        return None;
    }
    let target = std::str::from_utf8(target_bytes).ok()?;
    let path = match target.find('?') {
        Some(idx) => &target[..idx],
        None => target,
    };

    let mut headers = ParsedHeaders::new();
    let mut header_count = 0usize;
    let mut host: Option<&str> = None;
    let mut content_length: Option<usize> = None;
    let mut close_after = false;

    while !rest.is_empty() {
        let line = match split_crlf(rest) {
            Some((line, tail)) => {
                rest = tail;
                line
            }
            None => {
                let line = rest;
                rest = &[];
                line
            }
        };
        if line.is_empty() {
            return None;
        }
        header_count += 1;
        if header_count > max_headers {
            return None;
        }
        let colon = line.iter().position(|&b| b == b':')?;
        let name_bytes = &line[..colon];
        if name_bytes.is_empty()
            || name_bytes.len() > MAX_FAST_HEADER_NAME_BYTES
            || !is_valid_token(name_bytes)
        {
            return None;
        }
        let val_bytes = trim_ows(&line[colon + 1..]);
        if !val_bytes
            .iter()
            .all(|&b| b == b'\t' || (0x20..=0x7e).contains(&b))
        {
            return None;
        }
        let name = std::str::from_utf8(name_bytes).ok()?;
        let value = std::str::from_utf8(val_bytes).ok()?;

        if name.eq_ignore_ascii_case("host") {
            if host.is_some() || value.is_empty() || !is_safe_host(value.as_bytes()) {
                return None;
            }
            host = Some(value);
        } else if name.eq_ignore_ascii_case("connection") {
            for token in value.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                if token.eq_ignore_ascii_case("keep-alive") {
                    continue;
                }
                if token.eq_ignore_ascii_case("close") {
                    close_after = true;
                    continue;
                }
                return None;
            }
        } else if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some()
                || value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            let parsed_len = value.parse::<usize>().ok()?;
            if !method.allows_body() {
                if parsed_len != 0 {
                    return None;
                }
            } else if parsed_len > MAX_FAST_BODY_BYTES {
                return None;
            }
            content_length = Some(parsed_len);
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            || name.eq_ignore_ascii_case("upgrade")
            || name.eq_ignore_ascii_case("expect")
            || name.eq_ignore_ascii_case("te")
            || name.eq_ignore_ascii_case("traceparent")
            || name.eq_ignore_ascii_case("tracestate")
        {
            return None;
        }

        headers.push((name, value));
    }

    let host = host?;
    Some(ParsedRequest {
        method,
        target,
        path,
        host,
        content_length: content_length.unwrap_or(0),
        close_after,
        headers,
    })
}

#[inline]
fn build_https_url_into(host: &str, target: &str, out: &mut String) {
    const SCHEME: &str = "https://";
    let total = SCHEME.len() + host.len() + target.len();
    out.clear();
    if out.capacity() < total {
        out.reserve_exact(total);
    }
    out.push_str(SCHEME);
    out.push_str(host);
    out.push_str(target);
}

async fn write_healthz_response(
    stream: &mut LaneTcpStream,
    write_buf: &mut Vec<u8>,
    close_after: bool,
) -> io::Result<()> {
    write_buf.clear();
    if write_buf.capacity() < 256 {
        write_buf.reserve(INITIAL_WRITE_BUF_BYTES);
    }
    write_buf.extend_from_slice(
        b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 11\r\ndate: ",
    );
    write_buf.extend_from_slice(&cached_http_date());
    write_buf.extend_from_slice(b"\r\n");
    if close_after {
        write_buf.extend_from_slice(b"connection: close\r\n");
    }
    write_buf.extend_from_slice(b"\r\n{\"ok\":true}");
    write_all_with_timeout(stream, write_buf).await
}

async fn write_worker_response(
    stream: &mut LaneTcpStream,
    write_buf: &mut Vec<u8>,
    method: FastMethod,
    mut output: runtime::WorkerStreamOutput,
    close_after: bool,
) -> io::Result<()> {
    // Reject non-final 1xx and out-of-range status codes instead of emitting
    // an orphan informational response on a non-upgrade GET/HEAD connection.
    let status = match StatusCode::from_u16(output.status) {
        Ok(status) if (200..=599).contains(&status.as_u16()) => status,
        _ => {
            return write_error_response(
                stream,
                write_buf,
                method,
                PlatformError::internal(format!("invalid status code {}", output.status)),
                close_after,
            )
            .await;
        }
    };

    write_buf.clear();
    if write_buf.capacity() < INITIAL_WRITE_BUF_BYTES {
        write_buf.reserve(INITIAL_WRITE_BUF_BYTES);
    }

    write_status_line(write_buf, status);
    if let Some(content_type) = output.known_content_type {
        write_buf.extend_from_slice(b"content-type: ");
        write_buf.extend_from_slice(content_type.as_bytes());
        write_buf.extend_from_slice(b"\r\n");
    }
    let saw_date = if let Some(shared) = output.shared_headers.as_deref() {
        if shared.is_empty() {
            false
        } else {
            write_safe_worker_headers(write_buf, shared)
        }
    } else if output.headers.is_empty() {
        false
    } else {
        write_safe_worker_headers(write_buf, &output.headers)
    };

    let code = status.as_u16();
    let body_forbidden = method == FastMethod::Head || code == 204 || code == 304;
    let cl_forbidden = code == 204 || code == 304;

    if let Some((bytes, _permit)) = output.body.take_completed_admitted() {
        if !cl_forbidden && !(method == FastMethod::Head && bytes.is_empty()) {
            write_buf.extend_from_slice(b"content-length: ");
            push_usize_ascii(write_buf, bytes.len());
            write_buf.extend_from_slice(b"\r\n");
        }
        finish_response_head(write_buf, saw_date, close_after);

        if body_forbidden || bytes.is_empty() {
            write_all_with_timeout(stream, write_buf).await
        } else if bytes.len() <= INLINE_BODY_WRITE_LIMIT {
            write_buf.extend_from_slice(&bytes);
            write_all_with_timeout(stream, write_buf).await
        } else {
            write_two_slices_with_timeout(stream, write_buf, &bytes).await
        }
    } else {
        if !body_forbidden {
            write_buf.extend_from_slice(b"transfer-encoding: chunked\r\n");
        }
        finish_response_head(write_buf, saw_date, close_after);
        write_all_with_timeout(stream, write_buf).await?;

        if !body_forbidden {
            while let Some(chunk) = output.body.recv().await {
                let chunk = chunk.map_err(|error| io::Error::other(error.to_string()))?;
                if chunk.is_empty() {
                    continue;
                }
                write_buf.clear();
                push_usize_hex(write_buf, chunk.len());
                write_buf.extend_from_slice(b"\r\n");
                if chunk.len() <= INLINE_BODY_WRITE_LIMIT {
                    write_buf.extend_from_slice(&chunk);
                    write_buf.extend_from_slice(b"\r\n");
                    write_all_with_timeout(stream, write_buf).await?;
                } else {
                    write_two_slices_with_timeout(stream, write_buf, &chunk).await?;
                    write_all_with_timeout(stream, b"\r\n").await?;
                }
            }
            write_all_with_timeout(stream, b"0\r\n\r\n").await?;
        }
        Ok(())
    }
}

#[inline]
fn finish_response_head(out: &mut Vec<u8>, saw_date: bool, close_after: bool) {
    if !saw_date {
        out.extend_from_slice(b"date: ");
        out.extend_from_slice(&cached_http_date());
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(if close_after {
        b"connection: close\r\n\r\n"
    } else {
        b"\r\n"
    });
}

async fn write_error_response(
    stream: &mut LaneTcpStream,
    write_buf: &mut Vec<u8>,
    method: FastMethod,
    error: PlatformError,
    close_after: bool,
) -> io::Result<()> {
    let status = match error.kind() {
        ErrorKind::Unauthorized => StatusCode::UNAUTHORIZED,
        ErrorKind::Forbidden => StatusCode::FORBIDDEN,
        ErrorKind::Conflict => StatusCode::CONFLICT,
        ErrorKind::BadRequest | ErrorKind::Runtime => StatusCode::BAD_REQUEST,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::Overloaded | ErrorKind::StorageUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let public_error = if error.kind() == ErrorKind::Internal {
        tracing::error!(error = %error, "internal request failure");
        PlatformError::internal("internal server error")
    } else {
        error
    };
    let body = serde_json::to_vec(&ErrorBody::from_error(&public_error))
        .unwrap_or_else(|_| b"{\"error\":\"internal error\"}".to_vec());

    write_buf.clear();
    if write_buf.capacity() < INITIAL_WRITE_BUF_BYTES {
        write_buf.reserve(INITIAL_WRITE_BUF_BYTES);
    }
    write_status_line(write_buf, status);
    write_buf.extend_from_slice(b"content-type: application/json\r\ncontent-length: ");
    push_usize_ascii(write_buf, body.len());
    write_buf.extend_from_slice(b"\r\n");
    if status == StatusCode::SERVICE_UNAVAILABLE {
        write_buf.extend_from_slice(b"retry-after: 1\r\n");
    }
    write_buf.extend_from_slice(b"date: ");
    write_buf.extend_from_slice(&cached_http_date());
    write_buf.extend_from_slice(b"\r\n");
    if close_after {
        write_buf.extend_from_slice(b"connection: close\r\n");
    }
    write_buf.extend_from_slice(b"\r\n");
    if method != FastMethod::Head {
        write_buf.extend_from_slice(&body);
    }
    write_all_with_timeout(stream, write_buf).await
}

fn write_safe_worker_headers(out: &mut Vec<u8>, source: &[(String, String)]) -> bool {
    let has_connection = source
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("connection"));
    let connection_tokens = has_connection.then(|| {
        source
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("connection"))
            .flat_map(|(_, value)| value.split(','))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_ascii_lowercase)
            .collect::<HashSet<_>>()
    });

    let mut saw_date = false;
    let mut emitted_count = 0usize;
    let mut emitted_bytes = 0usize;
    for (name, value) in source {
        if emitted_count >= MAX_RESPONSE_HEADERS {
            break;
        }
        let trimmed = name.trim();
        let normalized: std::borrow::Cow<'_, str> =
            if trimmed.bytes().any(|b| b.is_ascii_uppercase()) {
                std::borrow::Cow::Owned(trimmed.to_ascii_lowercase())
            } else {
                std::borrow::Cow::Borrowed(trimmed)
            };
        if normalized.starts_with("x-dd-")
            || connection_tokens
                .as_ref()
                .is_some_and(|tokens| tokens.contains(normalized.as_ref()))
            || matches!(
                normalized.as_ref(),
                "connection"
                    | "content-length"
                    | "keep-alive"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "te"
                    | "trailer"
                    | "transfer-encoding"
                    | "upgrade"
            )
        {
            continue;
        }
        // Match `HeaderName::from_bytes(name.as_bytes())` and `HeaderValue::try_from(value)`,
        // with bounded name length and aggregate response header budget.
        if name.len() > MAX_FAST_HEADER_NAME_BYTES
            || !is_valid_token(name.as_bytes())
            || !is_valid_response_header_value(value.as_bytes())
        {
            continue;
        }
        let line_len = normalized.len() + 2 + value.len() + 2;
        if emitted_bytes.saturating_add(line_len) > MAX_RESPONSE_HEADER_TOTAL_BYTES {
            break;
        }
        if normalized == "date" {
            saw_date = true;
        }
        out.extend_from_slice(normalized.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
        emitted_count += 1;
        emitted_bytes += line_len;
    }
    saw_date
}

#[inline]
fn write_status_line(out: &mut Vec<u8>, status: StatusCode) {
    if status == StatusCode::OK {
        out.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
        return;
    }
    out.extend_from_slice(b"HTTP/1.1 ");
    out.extend_from_slice(status.as_str().as_bytes());
    out.push(b' ');
    if let Some(reason) = status.canonical_reason() {
        out.extend_from_slice(reason.as_bytes());
    }
    out.extend_from_slice(b"\r\n");
}

/// Writes all bytes in `buf` while enforcing `WRITE_PROGRESS_TIMEOUT` per
/// stalled write without arming a timer when the socket accepts immediately.
async fn write_all_with_timeout(stream: &mut LaneTcpStream, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        let mut sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
        let written = poll_fn(|cx| match Pin::new(&mut *stream).poll_write(cx, buf) {
            Poll::Ready(res) => Poll::Ready(res),
            Poll::Pending => {
                let timer = sleep
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(WRITE_PROGRESS_TIMEOUT)));
                if timer.as_mut().poll(cx).is_ready() {
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "response write timed out",
                    )))
                } else {
                    Poll::Pending
                }
            }
        })
        .await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write response to socket",
            ));
        }
        buf = &buf[written..];
    }
    Ok(())
}

async fn write_two_slices_with_timeout(
    stream: &mut LaneTcpStream,
    mut first: &[u8],
    mut second: &[u8],
) -> io::Result<()> {
    while !first.is_empty() {
        let mut sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
        let written = poll_fn(|cx| {
            let slices = [IoSlice::new(first), IoSlice::new(second)];
            match Pin::new(&mut *stream).poll_write_vectored(cx, &slices) {
                Poll::Ready(res) => Poll::Ready(res),
                Poll::Pending => {
                    let timer = sleep.get_or_insert_with(|| {
                        Box::pin(tokio::time::sleep(WRITE_PROGRESS_TIMEOUT))
                    });
                    if timer.as_mut().poll(cx).is_ready() {
                        Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "response write timed out",
                        )))
                    } else {
                        Poll::Pending
                    }
                }
            }
        })
        .await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write response to socket",
            ));
        }
        if written >= first.len() {
            let spill = written - first.len();
            first = &[];
            second = &second[spill..];
        } else {
            first = &first[written..];
        }
    }
    if !second.is_empty() {
        write_all_with_timeout(stream, second).await?;
    }
    Ok(())
}

/// Validates RFC 9112 / RFC 3986 origin-form (`absolute-path [ "?" query ]`)
/// including well-formed `%XX` percent escapes.
#[inline]
fn is_valid_origin_form_target(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return false;
            }
            i += 3;
            continue;
        }
        let valid = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
                    | b'@'
                    | b'/'
                    | b'?'
            );
        if !valid {
            return false;
        }
        i += 1;
    }
    true
}

#[inline]
fn split_crlf(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let pos = bytes.windows(2).position(|w| w == b"\r\n")?;
    Some((&bytes[..pos], &bytes[pos + 2..]))
}

#[inline]
fn trim_ows(mut bytes: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = bytes.split_first() {
        if first == b' ' || first == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = bytes.split_last() {
        if last == b' ' || last == b'\t' {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

#[inline]
fn is_valid_token(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && bytes.iter().all(|&b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

#[inline]
fn is_valid_response_header_value(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|&b| b == b'\t' || (0x20..=0x7e).contains(&b) || b >= 0x80)
}

#[inline]
fn is_safe_host(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':'))
}

#[inline]
fn push_usize_ascii(out: &mut Vec<u8>, mut value: usize) {
    let mut digits = [0u8; 20];
    let mut idx = digits.len();
    loop {
        idx -= 1;
        digits[idx] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[idx..]);
}

#[inline]
fn push_usize_hex(out: &mut Vec<u8>, mut value: usize) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut digits = [0u8; 16];
    let mut idx = digits.len();
    loop {
        idx -= 1;
        digits[idx] = HEX[value & 0xf];
        value >>= 4;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[idx..]);
}

#[inline]
fn cached_http_date() -> [u8; 29] {
    thread_local! {
        static CACHE: RefCell<(u64, [u8; 29])> =
            const { RefCell::new((u64::MAX, *b"Thu, 01 Jan 1970 00:00:00 GMT")) };
    }
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    CACHE.with_borrow_mut(|(cached_secs, formatted)| {
        if *cached_secs != secs {
            *formatted = format_http_date(secs);
            *cached_secs = secs;
        }
        *formatted
    })
}

fn format_http_date(unix_secs: u64) -> [u8; 29] {
    const WDAYS: [&[u8; 3]; 7] = [b"Sun", b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat"];
    const MONTHS: [&[u8; 3]; 12] = [
        b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov",
        b"Dec",
    ];

    let days = (unix_secs / 86_400) as i64;
    let sec_of_day = (unix_secs % 86_400) as u32;
    let hour = sec_of_day / 3600;
    let min = (sec_of_day % 3600) / 60;
    let sec = sec_of_day % 60;
    let wday = ((days + 4).rem_euclid(7)) as usize;

    // Howard Hinnant's civil-from-days algorithm (UTC proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as usize;
    let year = (if month <= 2 { y + 1 } else { y }).clamp(0, 9999) as u32;

    let mut out = *b"Thu, 01 Jan 1970 00:00:00 GMT";
    out[0..3].copy_from_slice(WDAYS[wday]);
    out[5] = b'0' + (day / 10) as u8;
    out[6] = b'0' + (day % 10) as u8;
    out[8..11].copy_from_slice(MONTHS[month - 1]);
    out[12] = b'0' + ((year / 1000) % 10) as u8;
    out[13] = b'0' + ((year / 100) % 10) as u8;
    out[14] = b'0' + ((year / 10) % 10) as u8;
    out[15] = b'0' + (year % 10) as u8;
    out[17] = b'0' + (hour / 10) as u8;
    out[18] = b'0' + (hour % 10) as u8;
    out[20] = b'0' + (min / 10) as u8;
    out[21] = b'0' + (min % 10) as u8;
    out[23] = b'0' + (sec / 10) as u8;
    out[24] = b'0' + (sec % 10) as u8;
    out
}

fn log_io_error(remote_addr: SocketAddr, error: io::Error) {
    if matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
    ) {
        tracing::debug!(%remote_addr, error = %error, "http connection closed");
    } else {
        tracing::error!(%remote_addr, error = %error, "http connection failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn format_http_date_matches_rfc7231_vectors() {
        assert_eq!(&format_http_date(0), b"Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(
            &format_http_date(784_111_777),
            b"Sun, 06 Nov 1994 08:49:37 GMT"
        );
        assert_eq!(
            &format_http_date(1_709_251_199),
            b"Thu, 29 Feb 2024 23:59:59 GMT"
        );
        assert_eq!(
            &format_http_date(1_709_251_200),
            b"Fri, 01 Mar 2024 00:00:00 GMT"
        );
    }

    #[test]
    fn parse_fast_request_accepts_standard_get_and_head() {
        let raw = b"GET /json?x=1 HTTP/1.1\r\nHost: hello.example.com\r\nAccept-Encoding: identity";
        let req = parse_fast_request(raw, 100).expect("valid fast GET");
        assert_eq!(req.method, FastMethod::Get);
        assert_eq!(req.target, "/json?x=1");
        assert_eq!(req.path, "/json");
        assert_eq!(req.host, "hello.example.com");
        assert!(!req.close_after);
        assert_eq!(req.headers.as_slice().len(), 2);

        let head_close = b"HEAD /text HTTP/1.1\r\nHost: hello.example.com\r\nConnection: close";
        let req = parse_fast_request(head_close, 100).expect("valid fast HEAD");
        assert_eq!(req.method, FastMethod::Head);
        assert_eq!(req.content_length, 0);
        assert!(req.close_after);

        let post = b"POST /echo HTTP/1.1\r\nHost: hello.example.com\r\nContent-Length: 128";
        let req = parse_fast_request(post, 100).expect("valid fast POST");
        assert_eq!(req.method, FastMethod::Post);
        assert_eq!(req.content_length, 128);
        assert!(!req.close_after);
    }

    #[test]
    fn parse_fast_request_rejects_ineligible_or_malformed_requests() {
        let cases: &[&[u8]] = &[
            b"TRACE /text HTTP/1.1\r\nHost: hello.example.com",
            b"POST /text HTTP/1.1\r\nHost: hello.example.com\r\nContent-Length: 65537",
            b"POST /text HTTP/1.1\r\nHost: hello.example.com\r\nContent-Length: +5",
            b"GET /text HTTP/1.0\r\nHost: hello.example.com",
            b"GET /text HTTP/1.1\r\nX-No-Host: 1",
            b"GET /text HTTP/1.1\r\nHost: a.example.com\r\nHost: b.example.com",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\nContent-Length: 5",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\nContent-Length: 0\r\nContent-Length: 0",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\nTransfer-Encoding: chunked",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\nUpgrade: websocket",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\nTraceparent: 00-abc-def-01",
            b"GET /text HTTP/1.1\r\nHost : hello.example.com",
            b"GET /text HTTP/1.1\r\nHost: hello.example.com\r\n folded: value",
            b"GET http://hello.example.com/text HTTP/1.1\r\nHost: hello.example.com",
            b"GET /bad%ZZescape HTTP/1.1\r\nHost: hello.example.com",
            b"GET /bad\\slash HTTP/1.1\r\nHost: hello.example.com",
        ];
        for case in cases {
            assert!(
                parse_fast_request(case, 100).is_none(),
                "expected fallback for {:?}",
                String::from_utf8_lossy(case)
            );
        }
    }

    #[test]
    fn write_safe_worker_headers_strips_hop_by_hop_internal_and_crlf() {
        let mut out = Vec::new();
        let headers = vec![
            ("X-Custom".to_string(), "ok".to_string()),
            ("x-dd-secret".to_string(), "drop".to_string()),
            (
                "Connection".to_string(),
                "x-drop-me, keep-alive".to_string(),
            ),
            ("X-Drop-Me".to_string(), "nope".to_string()),
            ("Content-Length".to_string(), "999".to_string()),
            ("X-Evil".to_string(), "good\r\nInjected: yes".to_string()),
            (
                "Date".to_string(),
                "Thu, 01 Jan 1970 00:00:00 GMT".to_string(),
            ),
        ];
        let saw_date = write_safe_worker_headers(&mut out, &headers);
        assert!(saw_date);
        let rendered = std::str::from_utf8(&out).expect("utf8");
        assert_eq!(
            rendered,
            "x-custom: ok\r\ndate: Thu, 01 Jan 1970 00:00:00 GMT\r\n"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn fast_http1_handles_healthz_head_streaming_close_fragmented_and_pipelined() {
        use crate::deploy_tokens::DeployTokenStore;
        use common::DeployConfig;
        use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
        use std::path::PathBuf;
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::oneshot;
        use tokio::time::timeout;
        use uuid::Uuid;

        let store_dir = PathBuf::from(format!("./target/test-store-fast-http1-{}", Uuid::new_v4()));
        let rt = RuntimeService::start(RuntimeServiceConfig {
            runtime: RuntimeConfig::default(),
            storage: RuntimeStorageConfig {
                store_dir: store_dir.clone(),
                worker_store_enabled: false,
                ..RuntimeStorageConfig::default()
            },
        })
        .await
        .expect("runtime start");
        let deploy_tokens = DeployTokenStore::from_control_store(rt.control_store());
        let state = AppState::new(
            rt,
            deploy_tokens,
            1024 * 1024,
            "example.com".to_string(),
            Some("test-token".to_string()),
        );
        state
            .runtime
            .deploy_with_config(
                "fast".to_string(),
                r#"
export default {
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/stream") {
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("chunk-1:"));
          controller.enqueue(new TextEncoder().encode("chunk-2"));
          controller.close();
        }
      });
      return new Response(stream, { headers: { "x-mode": "stream" } });
    }
    if (path === "/204") {
      return new Response(null, { status: 204 });
    }
    if (path === "/echo") {
      return request.text().then((text) => new Response("echo:" + text));
    }
    return new Response("hello-fast", {
      headers: { "x-custom": "ok", "x-dd-internal": "strip-me" }
    });
  }
};
"#
                .to_string(),
                DeployConfig {
                    public: true,
                    ..DeployConfig::default()
                },
            )
            .await
            .expect("deploy worker");

        let public_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind")
            .local_addr()
            .expect("addr");
        let private_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind")
            .local_addr()
            .expect("addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_state = state.clone();
        let server_task = tokio::spawn(async move {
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

        let mut stream = loop {
            if let Ok(s) = TcpStream::connect(public_addr).await {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };

        // 1. Fragmented GET /healthz across two writes
        stream.write_all(b"GET /hea").await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        stream
            .write_all(b"lthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 4096];
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "resp={resp}");
        assert!(resp.ends_with("\r\n\r\n{\"ok\":true}"), "resp={resp}");

        // 2. HEAD /text returns headers with no body, omits bogus content-length: 0, and strips x-dd-*
        stream
            .write_all(b"HEAD /text HTTP/1.1\r\nHost: fast.example.com\r\n\r\n")
            .await
            .unwrap();
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "resp={resp}");
        assert!(!resp.contains("content-length: 0"), "resp={resp}");
        assert!(resp.contains("x-custom: ok\r\n"), "resp={resp}");
        assert!(!resp.contains("x-dd-internal"), "resp={resp}");
        assert!(
            resp.ends_with("\r\n\r\n"),
            "HEAD must not send body: {resp}"
        );

        // 3. 204 No Content omits content-length and body
        stream
            .write_all(b"GET /204 HTTP/1.1\r\nHost: fast.example.com\r\n\r\n")
            .await
            .unwrap();
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(
            resp.starts_with("HTTP/1.1 204 No Content\r\n"),
            "resp={resp}"
        );
        assert!(!resp.contains("content-length"), "resp={resp}");
        assert!(resp.ends_with("\r\n\r\n"), "resp={resp}");

        // 4. Chunked streaming response
        stream
            .write_all(b"GET /stream HTTP/1.1\r\nHost: fast.example.com\r\n\r\n")
            .await
            .unwrap();
        let mut streamed = Vec::new();
        while !streamed.windows(5).any(|w| w == b"0\r\n\r\n")
            && !streamed.ends_with(b"chunk-1:chunk-2")
        {
            let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0);
            streamed.extend_from_slice(&buf[..n]);
        }
        let streamed_str = std::str::from_utf8(&streamed).unwrap();
        assert!(
            streamed_str.contains("x-mode: stream\r\n"),
            "{streamed_str}"
        );
        assert!(streamed_str.contains("chunk-1:"), "{streamed_str}");
        assert!(streamed_str.contains("chunk-2"), "{streamed_str}");

        // 4b. Keep-alive POST (single-packet and fragmented body) stays on fast lane
        stream
            .write_all(
                b"POST /echo HTTP/1.1\r\nHost: fast.example.com\r\nContent-Length: 11\r\n\r\nhello-world",
            )
            .await
            .unwrap();
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "resp={resp}");
        assert!(resp.ends_with("\r\n\r\necho:hello-world"), "resp={resp}");

        stream
            .write_all(
                b"POST /echo HTTP/1.1\r\nHost: fast.example.com\r\nContent-Length: 9\r\n\r\n",
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        stream.write_all(b"part1").await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        stream.write_all(b"-pt2").await.unwrap();
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "resp={resp}");
        assert!(resp.ends_with("\r\n\r\necho:part1-pt2"), "resp={resp}");

        // 5. Pipelined requests fall back to Hyper seamlessly
        stream
            .write_all(
                b"GET /a HTTP/1.1\r\nHost: fast.example.com\r\n\r\n\
                  GET /b HTTP/1.1\r\nHost: fast.example.com\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut pipe_out = Vec::new();
        timeout(Duration::from_secs(5), stream.read_to_end(&mut pipe_out))
            .await
            .unwrap()
            .unwrap();
        let pipe_str = std::str::from_utf8(&pipe_out).unwrap();
        assert_eq!(pipe_str.matches("hello-fast").count(), 2, "{pipe_str}");

        // 6. Connection: close on fast path closes cleanly
        let mut stream2 = TcpStream::connect(public_addr).await.unwrap();
        stream2
            .write_all(b"GET /text HTTP/1.1\r\nHost: fast.example.com\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut close_out = Vec::new();
        timeout(Duration::from_secs(5), stream2.read_to_end(&mut close_out))
            .await
            .unwrap()
            .unwrap();
        let close_str = std::str::from_utf8(&close_out).unwrap();
        assert!(close_str.contains("connection: close\r\n"), "{close_str}");
        assert!(close_str.ends_with("\r\n\r\nhello-fast"), "{close_str}");

        // 7. Missing or duplicate Host header on HTTP/1.1 returns 400 Bad Request
        for bad_req in [
            b"GET /text HTTP/1.1\r\nConnection: close\r\n\r\n".as_slice(),
            b"GET /text HTTP/1.1\r\nHost: fast.example.com\r\nHost: fast.example.com\r\nConnection: close\r\n\r\n".as_slice(),
        ] {
            let mut bad_stream = TcpStream::connect(public_addr).await.unwrap();
            bad_stream.write_all(bad_req).await.unwrap();
            let mut bad_out = Vec::new();
            timeout(Duration::from_secs(5), bad_stream.read_to_end(&mut bad_out))
                .await
                .unwrap()
                .unwrap();
            let bad_str = std::str::from_utf8(&bad_out).unwrap();
            assert!(
                bad_str.starts_with("HTTP/1.1 400 Bad Request\r\n"),
                "expected 400, got: {bad_str}"
            );
        }

        // 8. Public GET /metrics does not bypass drain accounting
        state.operations.begin_drain();
        let mut drain_stream = TcpStream::connect(public_addr).await.unwrap();
        drain_stream
            .write_all(
                b"GET /metrics HTTP/1.1\r\nHost: fast.example.com\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut drain_out = Vec::new();
        timeout(
            Duration::from_secs(5),
            drain_stream.read_to_end(&mut drain_out),
        )
        .await
        .unwrap()
        .unwrap();
        let drain_str = std::str::from_utf8(&drain_out).unwrap();
        assert!(
            drain_str.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "expected 503 on public /metrics during drain, got: {drain_str}"
        );
        assert!(state.operations.resume());

        let _ = shutdown_tx.send(());
        let _ = timeout(Duration::from_secs(5), server_task).await;
        state.runtime.shutdown().await.expect("shutdown");
        let _ = tokio::fs::remove_dir_all(store_dir).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn fast_http1_closes_idle_first_byte_connection_on_header_timeout() {
        use crate::deploy_tokens::DeployTokenStore;
        use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
        use std::path::PathBuf;
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::oneshot;
        use tokio::time::timeout;
        use uuid::Uuid;

        let store_dir = PathBuf::from(format!("./target/test-store-idle-{}", Uuid::new_v4()));
        let rt = RuntimeService::start(RuntimeServiceConfig {
            runtime: RuntimeConfig::default(),
            storage: RuntimeStorageConfig {
                store_dir: store_dir.clone(),
                worker_store_enabled: false,
                ..RuntimeStorageConfig::default()
            },
        })
        .await
        .expect("runtime start");
        let deploy_tokens = DeployTokenStore::from_control_store(rt.control_store());
        let state = AppState::new(
            rt,
            deploy_tokens,
            1024 * 1024,
            "example.com".to_string(),
            Some("test-token".to_string()),
        );
        let public_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let private_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_state = state.clone();
        let limits = ServerLimits {
            header_read_timeout: Duration::from_millis(120),
            ..ServerLimits::default()
        };
        let server_task = tokio::spawn(async move {
            let _ = crate::serve_until(
                public_addr,
                private_addr,
                server_state,
                limits,
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await;
        });

        let mut stream = loop {
            if let Ok(s) = TcpStream::connect(public_addr).await {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        // Send zero bytes and verify the server closes the connection shortly after 120ms.
        let mut buf = [0u8; 64];
        let n = timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .expect("idle connection should time out instead of hanging")
            .expect("read eof");
        assert_eq!(n, 0, "expected clean EOF on first-byte timeout");

        let _ = shutdown_tx.send(());
        let _ = timeout(Duration::from_secs(5), server_task).await;
        state.runtime.shutdown().await.expect("shutdown");
        let _ = tokio::fs::remove_dir_all(store_dir).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn fast_http1_multihost_route_cache_and_http2_direct_dispatch() {
        use crate::deploy_tokens::DeployTokenStore;
        use crate::handlers::{
            PublicRequestStart, build_tracked_worker_stream_response, handle_public_request,
            start_public_request,
        };
        use bytes::Bytes;
        use common::DeployConfig;
        use http::{Method, Request, Version};
        use http_body_util::{BodyExt, Full};
        use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
        use std::path::PathBuf;
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::oneshot;
        use tokio::time::timeout;
        use uuid::Uuid;

        let store_dir = PathBuf::from(format!("./target/test-store-h2-{}", Uuid::new_v4()));
        let rt = RuntimeService::start(RuntimeServiceConfig {
            runtime: RuntimeConfig::default(),
            storage: RuntimeStorageConfig {
                store_dir: store_dir.clone(),
                worker_store_enabled: false,
                ..RuntimeStorageConfig::default()
            },
        })
        .await
        .expect("runtime start");
        for i in 0..3 {
            rt.deploy_with_config(
                format!("m{i}"),
                format!(
                    r#"export default {{
  async fetch(request) {{
    if (request.method === "POST") {{
      return new Response("m{i}:" + (await request.text()));
    }}
    return new Response("m{i}:" + request.method);
  }}
}};"#
                ),
                DeployConfig {
                    public: true,
                    ..DeployConfig::default()
                },
            )
            .await
            .expect("deploy");
        }

        let deploy_tokens = DeployTokenStore::from_control_store(rt.control_store());
        let state = AppState::new(
            rt,
            deploy_tokens,
            1024 * 1024,
            "example.com".to_string(),
            Some("test-token".to_string()),
        );
        let public_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let private_addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_state = state.clone();
        let server_task = tokio::spawn(async move {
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

        let mut stream = loop {
            if let Ok(s) = TcpStream::connect(public_addr).await {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let mut buf = vec![0u8; 4096];

        // Multi-host keep-alive cycling through 3 workers twice (fills + hits LRU cache).
        for round in 0..2 {
            for i in 0..3 {
                let req = format!("GET /r{round} HTTP/1.1\r\nHost: m{i}.example.com\r\n\r\n");
                stream.write_all(req.as_bytes()).await.unwrap();
                let expected_suffix = format!("\r\n\r\nm{i}:GET");
                let mut total = 0usize;
                loop {
                    let n = timeout(Duration::from_secs(5), stream.read(&mut buf[total..]))
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(n > 0, "unexpected EOF reading multi-host response");
                    total += n;
                    let resp = std::str::from_utf8(&buf[..total]).unwrap();
                    if resp.ends_with(&expected_suffix) {
                        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
                        break;
                    }
                }
            }
        }
        drop(stream);

        // HTTP/2 empty-body DELETE takes synchronous DirectStream path.
        let h2_delete = Request::builder()
            .version(Version::HTTP_2)
            .method(Method::DELETE)
            .uri("https://m0.example.com/item")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = match start_public_request(&state, h2_delete) {
            PublicRequestStart::DirectStream {
                stream,
                response_headers,
                active_request,
            } => build_tracked_worker_stream_response(
                stream.await.expect("direct stream"),
                response_headers,
                active_request,
            )
            .expect("tracked response"),
            PublicRequestStart::Ready(resp) => resp,
            PublicRequestStart::Slow(fut) => fut.await,
        };
        assert_eq!(resp.status(), 200);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), b"m0:DELETE");

        // HTTP/2 buffered POST takes direct buffered dispatch path.
        let h2_post = Request::builder()
            .version(Version::HTTP_2)
            .method(Method::POST)
            .uri("https://m1.example.com/echo")
            .header("content-length", "11")
            .body(Full::new(Bytes::from_static(b"hello-http2")))
            .unwrap();
        let resp = handle_public_request(state.clone(), h2_post).await;
        assert_eq!(resp.status(), 200);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), b"m1:hello-http2");

        let _ = shutdown_tx.send(());
        let _ = timeout(Duration::from_secs(5), server_task).await;
        state.runtime.shutdown().await.expect("shutdown");
        let _ = tokio::fs::remove_dir_all(store_dir).await;
    }
}
