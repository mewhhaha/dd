use super::*;
use dd_v8::ToJsBuffer;
use reqwest::dns::{Name, Resolve, Resolving};
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;

/// Native state retained until JavaScript finishes the fetch or abandons a redirect.
pub(crate) struct PreparedFetch {
    owner: u32,
    closed: Rc<Notify>,
    method: reqwest::Method,
    url: reqwest::Url,
    headers: reqwest::header::HeaderMap,
    body: Bytes,
    client: reqwest::Client,
}

impl Drop for PreparedFetch {
    fn drop(&mut self) {
        self.closed.notify_one();
    }
}

// A detached DNS lookup may finish on either side of an isolate wake.
pub(crate) type PreparedFetches = Rc<RefCell<HandleTable<PreparedFetch>>>;

fn prepared_fetches(state: &mut OpState) -> PreparedFetches {
    if !state.has::<PreparedFetches>() {
        state.put(PreparedFetches::default());
    }
    state.borrow::<PreparedFetches>().clone()
}

pub(crate) fn clear_prepared_fetches(state: &mut OpState, owner: u32) {
    if let Some(fetches) = state.try_borrow::<PreparedFetches>() {
        fetches.borrow_mut().retain(|fetch| fetch.owner != owner);
    }
}

type EgressDnsFuture = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static>>;

trait EgressDnsResolver: Send + Sync {
    fn resolve(&self, host: &str, port: u16) -> EgressDnsFuture;
}

const EGRESS_DNS_CACHE_TTL: Duration = Duration::from_secs(10);
const EGRESS_DNS_CACHE_MAX_ENTRIES: usize = 512;
const EGRESS_SHARED_CLIENT_POOLS_MAX: usize = 64;
const EGRESS_POOL_MAX_IDLE_PER_HOST: usize = 32;
const EGRESS_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

struct CachedDnsEntry {
    addresses: Vec<SocketAddr>,
    expires_at: Instant,
    seq: u64,
}

#[derive(Default)]
struct EgressDnsCache {
    entries: HashMap<(String, u16), CachedDnsEntry>,
    next_seq: u64,
}

impl EgressDnsCache {
    fn get(&self, host: &str, port: u16, now: Instant) -> Option<Vec<SocketAddr>> {
        let entry = self.entries.get(&(host.to_ascii_lowercase(), port))?;
        (entry.expires_at > now).then(|| entry.addresses.clone())
    }

    fn insert(&mut self, host: String, port: u16, addresses: Vec<SocketAddr>, now: Instant) {
        let key = (host.to_ascii_lowercase(), port);
        if self.entries.len() >= EGRESS_DNS_CACHE_MAX_ENTRIES && !self.entries.contains_key(&key) {
            self.entries.retain(|_, entry| entry.expires_at > now);
            if self.entries.len() >= EGRESS_DNS_CACHE_MAX_ENTRIES
                && let Some(oldest_key) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.seq)
                    .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest_key);
            }
        }
        self.next_seq = self.next_seq.wrapping_add(1);
        self.entries.insert(
            key,
            CachedDnsEntry {
                addresses,
                expires_at: now + EGRESS_DNS_CACHE_TTL,
                seq: self.next_seq,
            },
        );
    }
}

/// Service-scoped egress DNS cache and worker-isolated pinned HTTP client pool.
///
/// Every outbound request still validates `egress_allow_hosts` and public-IP
/// rules on every call, and redirect hops force fresh DNS resolution so DNS
/// rebinding across redirects is rejected immediately.
#[derive(Clone, Default)]
pub(crate) struct SharedEgressPool {
    inner: Arc<SharedEgressPoolInner>,
}

#[derive(Default)]
struct SharedEgressPoolInner {
    dns: StdMutex<EgressDnsCache>,
    clients: StdMutex<SharedPinnedEgressClients>,
}

impl SharedEgressPool {
    fn lookup_dns(&self, host: &str, port: u16) -> Option<Vec<SocketAddr>> {
        self.inner
            .dns
            .lock()
            .expect("egress DNS cache mutex poisoned")
            .get(host, port, Instant::now())
    }

    fn store_dns(&self, host: String, port: u16, addresses: Vec<SocketAddr>) {
        if addresses.is_empty() {
            return;
        }
        self.inner
            .dns
            .lock()
            .expect("egress DNS cache mutex poisoned")
            .insert(host, port, addresses, Instant::now());
    }

    fn get_or_build_client(
        &self,
        worker_name: Arc<str>,
        origin: url::Origin,
        target: ResolvedEgressTarget,
    ) -> std::result::Result<reqwest::Client, String> {
        {
            let mut clients = self
                .inner
                .clients
                .lock()
                .expect("egress client pool mutex poisoned");
            if let Some(client) = clients.get_existing(&worker_name, &origin, &target) {
                return Ok(client);
            }
        }
        let built = build_pinned_http_client(target.clone())?;
        let mut clients = self
            .inner
            .clients
            .lock()
            .expect("egress client pool mutex poisoned");
        if let Some(existing) = clients.get_existing(&worker_name, &origin, &target) {
            return Ok(existing);
        }
        clients.insert(worker_name, origin, target, built.clone());
        Ok(built)
    }
}

struct CachedSystemEgressDnsResolver<'a> {
    pool: &'a SharedEgressPool,
    fresh: bool,
}

impl EgressDnsResolver for CachedSystemEgressDnsResolver<'_> {
    fn resolve(&self, host: &str, port: u16) -> EgressDnsFuture {
        if !self.fresh
            && let Some(cached) = self.pool.lookup_dns(host, port)
        {
            return Box::pin(std::future::ready(Ok(cached)));
        }
        let pool = self.pool.clone();
        let host = host.to_string();
        Box::pin(async move {
            let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
                .await?
                .collect();
            pool.store_dns(host, port, addresses.clone());
            Ok(addresses)
        })
    }
}

#[derive(Debug)]
struct PinnedDnsResolver {
    host: String,
    addresses: Vec<SocketAddr>,
}

impl Resolve for PinnedDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let expected = self.host.clone();
        let addresses = self.addresses.clone();
        Box::pin(async move {
            if !name.as_str().eq_ignore_ascii_case(&expected) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "pinned DNS client cannot resolve a different host",
                )
                .into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ResolvedEgressTarget {
    host: String,
    addresses: Vec<SocketAddr>,
}

/// Worker-scoped bounded LRU pool of pinned `reqwest::Client` instances shared
/// across all isolates (and hibernation wakes) of the same worker while keeping
/// connections and TLS sessions strictly isolated between workers.
#[derive(Default)]
struct SharedPinnedEgressClients(VecDeque<SharedPinnedEgressClient>);

struct SharedPinnedEgressClient {
    worker_name: Arc<str>,
    origin: url::Origin,
    target: ResolvedEgressTarget,
    client: reqwest::Client,
}

impl SharedPinnedEgressClients {
    fn get_existing(
        &mut self,
        worker_name: &str,
        origin: &url::Origin,
        target: &ResolvedEgressTarget,
    ) -> Option<reqwest::Client> {
        let index = self.0.iter().position(|entry| {
            entry.worker_name.as_ref() == worker_name
                && &entry.origin == origin
                && &entry.target == target
        })?;
        let entry = self.0.remove(index).expect("matched pinned client");
        let client = entry.client.clone();
        self.0.push_back(entry);
        Some(client)
    }

    fn insert(
        &mut self,
        worker_name: Arc<str>,
        origin: url::Origin,
        target: ResolvedEgressTarget,
        client: reqwest::Client,
    ) {
        if self.0.len() == EGRESS_SHARED_CLIENT_POOLS_MAX {
            self.0.pop_front();
        }
        self.0.push_back(SharedPinnedEgressClient {
            worker_name,
            origin,
            target,
            client,
        });
    }
}

async fn pinned_client(
    state: &Rc<RefCell<OpState>>,
    request_context_handle: u32,
    url: &reqwest::Url,
    fresh_dns: bool,
) -> std::result::Result<reqwest::Client, String> {
    let (context, canceled, _) = http_fetch_context(state, request_context_handle)?;
    if canceled.load(Ordering::SeqCst) {
        return Err("host fetch request canceled".to_string());
    }
    if !is_egress_url_allowed(url, &context.egress_allow_hosts) {
        return Err(format!(
            "egress origin is not allowed: {}",
            url.origin().ascii_serialization()
        ));
    }
    let egress_pool = {
        let mut op_state = state.borrow_mut();
        if !op_state.has::<SharedEgressPool>() {
            op_state.put(SharedEgressPool::default());
        }
        op_state.borrow::<SharedEgressPool>().clone()
    };
    let resolver = CachedSystemEgressDnsResolver {
        pool: &egress_pool,
        fresh: fresh_dns,
    };
    let target = resolve_egress_target(url, &context.egress_allow_hosts, &resolver).await?;
    if canceled.load(Ordering::SeqCst) {
        return Err("host fetch request canceled".into());
    }
    egress_pool.get_or_build_client(Arc::clone(&context.worker_name), url.origin(), target)
}

async fn resolve_egress_target(
    url: &reqwest::Url,
    allow_hosts: &[EgressAllowHost],
    resolver: &dyn EgressDnsResolver,
) -> std::result::Result<ResolvedEgressTarget, String> {
    let host = normalized_egress_host(url).ok_or_else(|| {
        format!(
            "egress origin is not allowed: {}",
            url.origin().ascii_serialization()
        )
    })?;
    let request_port = url.port_or_known_default().ok_or_else(|| {
        format!(
            "egress origin is not allowed: {}",
            url.origin().ascii_serialization()
        )
    })?;
    let default_port = default_port_for_scheme(url.scheme()).ok_or_else(|| {
        format!(
            "egress origin is not allowed: {}",
            url.origin().ascii_serialization()
        )
    })?;
    let mut matched = allow_hosts
        .iter()
        .filter(|allowed| allowed.matches(&host, request_port, default_port))
        .peekable();
    if matched.peek().is_none() {
        return Err(format!(
            "egress origin is not allowed: {}",
            url.origin().ascii_serialization()
        ));
    }
    let allow_private = matched.any(|allowed| allowed.allow_private);

    let mut addresses = if let Ok(address) = host.parse::<IpAddr>() {
        vec![SocketAddr::new(address, request_port)]
    } else {
        resolver
            .resolve(&host, request_port)
            .await
            .map_err(|error| format!("failed to resolve egress host {host}: {error}"))?
    };
    if addresses.is_empty() {
        return Err(format!("egress host {host} resolved to no addresses"));
    }

    let mut seen = HashSet::new();
    addresses.retain_mut(|address| {
        address.set_port(request_port);
        seen.insert(*address)
    });
    for address in &addresses {
        if !allow_private && !is_public_egress_address(normalize_egress_ip(address.ip())) {
            return Err(format!(
                "egress host {host} resolved to non-public address {}",
                address.ip()
            ));
        }
    }

    Ok(ResolvedEgressTarget { host, addresses })
}

/// Builds a client that can only reach the validated addresses of the
/// validated host. A pool is shared only for an exact worker, origin, and
/// validated address set.
fn build_pinned_http_client(
    target: ResolvedEgressTarget,
) -> std::result::Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .dns_resolver(Arc::new(PinnedDnsResolver {
            host: target.host,
            addresses: target.addresses,
        }))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .pool_max_idle_per_host(EGRESS_POOL_MAX_IDLE_PER_HOST)
        .pool_idle_timeout(EGRESS_POOL_IDLE_TIMEOUT)
        .build()
        .map_err(|error| format!("failed to create pinned host fetch client: {error}"))
}

// The table follows the isolate across a wake. Removing an entry also
// cancels a chunk read or a downstream write still waiting on that body.
pub(crate) type HttpResponseBodies = Rc<RefCell<HandleTable<ResponseBody>>>;
pub(crate) struct ResponseBody {
    upstream: Option<reqwest::Response>,
    cancel: Option<oneshot::Sender<()>>,
}

pub(super) struct ResponseRead {
    bodies: HttpResponseBodies,
    id: u32,
    pub(super) upstream: Option<reqwest::Response>,
    pub(super) canceled: oneshot::Receiver<()>,
}

impl ResponseRead {
    pub(super) fn begin(state: &OpState, id: u32) -> Option<Self> {
        let bodies = state.try_borrow::<HttpResponseBodies>()?.clone();
        let (cancel, canceled) = oneshot::channel();
        let upstream = {
            let mut table = bodies.borrow_mut();
            let body = table.get_mut(id)?;
            let upstream = body.upstream.take()?;
            body.cancel = Some(cancel);
            upstream
        };
        Some(Self {
            bodies,
            id,
            upstream: Some(upstream),
            canceled,
        })
    }
    fn put_back(mut self) {
        if let Some(body) = self.bodies.borrow_mut().get_mut(self.id) {
            body.upstream = self.upstream.take();
            body.cancel.take();
        }
    }
}

impl Drop for ResponseRead {
    fn drop(&mut self) {
        if self.upstream.is_some() {
            self.bodies.borrow_mut().remove(self.id);
        }
    }
}
/// Per-isolate pending request body staged immediately before
/// `execute_worker_packed` so buffered POST/PUT/PATCH requests can pass small
/// UTF-8 bodies inline via a borrowed fast sync op (skipping
/// `HttpPreparedBodies` insert/take/drop) or fall back to a prepared handle.
#[derive(Default)]
pub(crate) enum PendingPackedRequestBodySlot {
    #[default]
    Empty,
    Text(String),
    Handle(u32),
}

#[derive(Default)]
pub(crate) struct PendingPackedRequestBody(pub(crate) RefCell<PendingPackedRequestBodySlot>);

impl PendingPackedRequestBody {
    pub(crate) fn set_text(&self, text: String) {
        *self.0.borrow_mut() = PendingPackedRequestBodySlot::Text(text);
    }

    pub(crate) fn set_handle(&self, handle: u32) {
        *self.0.borrow_mut() = PendingPackedRequestBodySlot::Handle(handle);
    }

    pub(crate) fn take_slot(&self) -> PendingPackedRequestBodySlot {
        std::mem::take(&mut *self.0.borrow_mut())
    }
}

pub(crate) fn take_pending_request_body_fast(state: &mut OpState) -> Option<dd_v8::FastSyncValue> {
    let Some(slot) = state.try_borrow::<PendingPackedRequestBody>() else {
        return Some(dd_v8::FastSyncValue::Null);
    };
    let mut guard = slot.0.borrow_mut();
    match &mut *guard {
        PendingPackedRequestBodySlot::Empty => Some(dd_v8::FastSyncValue::Null),
        PendingPackedRequestBodySlot::Text(text) => {
            let owned = std::mem::take(text);
            *guard = PendingPackedRequestBodySlot::Empty;
            Some(dd_v8::FastSyncValue::text(&owned))
        }
        PendingPackedRequestBodySlot::Handle(_) => Some(dd_v8::FastSyncValue::Undefined),
    }
}

pub(crate) fn op_take_pending_request_body(state: &mut OpState) -> u32 {
    let Some(slot) = state.try_borrow::<PendingPackedRequestBody>() else {
        return 0;
    };
    let mut guard = slot.0.borrow_mut();
    match *guard {
        PendingPackedRequestBodySlot::Handle(handle) => {
            *guard = PendingPackedRequestBodySlot::Empty;
            handle
        }
        _ => 0,
    }
}

/// The response to a host fetch, whatever its status. Its body is read
/// through `op_http_response_read`, `op_http_response_take_text`, or
/// `op_http_response_take_bytes`.
#[derive(Debug, Serialize)]
pub(crate) struct HttpFetchResponse {
    status: u16,
    status_text: String,
    headers: Vec<(String, String)>,
    body_handle: u32,
    boundary_now_ms: u64,
    boundary_perf_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    prepared_handle: Option<u32>,
}

/// Sends one hop. The body is reference-counted for redirects that replay it.
/// When `handle == 0` and `direct_url` is `Some`, fuses prepare + send for a
/// standard headerless GET request and only stages a `PreparedFetch` entry if
/// the origin replies with a redirect status.
pub(crate) async fn op_http_fetch(
    state: Rc<RefCell<OpState>>,
    context: u32,
    handle: u32,
    direct_url: Option<String>,
) -> std::result::Result<HttpFetchResponse, OpError> {
    if handle == 0
        && let Some(raw_url) = direct_url
    {
        let (_, canceled, notify) =
            http_fetch_context(&state, context).map_err(OpError::type_error)?;
        let url = reqwest::Url::parse(&raw_url)
            .map_err(|e| OpError::type_error(format!("invalid host fetch URL: {e}")))?;
        let client = pinned_client(&state, context, &url, false)
            .await
            .map_err(OpError::type_error)?;
        let request = client.get(url.clone());
        let mut response = send_fetch(&state, request, Some((canceled, notify)))
            .await
            .map_err(OpError::type_error)?;
        if matches!(response.status, 301 | 302 | 303 | 307 | 308)
            && response
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("location"))
        {
            let fetches = prepared_fetches(&mut state.borrow_mut());
            let prepared = fetches.borrow_mut().insert(PreparedFetch {
                owner: context,
                closed: Rc::new(Notify::new()),
                method: reqwest::Method::GET,
                url,
                headers: reqwest::header::HeaderMap::new(),
                body: Bytes::new(),
                client,
            });
            response.prepared_handle = Some(prepared);
        }
        return Ok(response);
    }
    let (_, canceled, notify) = http_fetch_context(&state, context).map_err(OpError::type_error)?;
    let fetches = prepared_fetches(&mut state.borrow_mut());
    let (request, closed) = {
        let fetches = fetches.borrow();
        let fetch = fetches
            .get(handle)
            .filter(|fetch| fetch.owner == context)
            .ok_or_else(|| OpError::type_error("prepared fetch is unavailable"))?;
        let request = fetch
            .client
            .request(fetch.method.clone(), fetch.url.clone())
            .headers(fetch.headers.clone());
        let request = if fetch.body.is_empty() {
            request
        } else {
            request.body(fetch.body.clone())
        };
        (request, fetch.closed.clone())
    };
    tokio::select! {
        response = send_fetch(&state, request, Some((canceled, notify))) => response.map_err(OpError::type_error),
        _ = closed.notified() => Err(OpError::type_error("host fetch request canceled")),
    }
}

/// Marks a runtime whose workers may fetch outside any request and egress
/// rule. Only the local development runtime grants it, so dd-vite can load
/// modules from its dev server while a worker module evaluates.
pub(crate) struct UnscopedFetch;

/// A fetch with no request scope and no egress check. Refused unless the
/// runtime holds [`UnscopedFetch`].
pub(crate) async fn op_http_fetch_unscoped(
    state: Rc<RefCell<OpState>>,
    method: String,
    url: String,
    headers: Vec<(String, String)>,
    body: JsBuffer,
) -> std::result::Result<HttpFetchResponse, OpError> {
    if !state.borrow().has::<UnscopedFetch>() {
        return Err(OpError::type_error(
            "fetch outside a request is only available in the development runtime",
        ));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .map_err(|error| OpError::type_error(format!("host fetch client: {error}")))?;
    let method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|error| OpError::type_error(format!("invalid host fetch method: {error}")))?;
    let mut request = client.request(method, url).headers(fetch_headers(headers)?);
    if !body.as_ref().is_empty() {
        request = request.body(body.into_vec());
    }
    send_fetch(&state, request, None)
        .await
        .map_err(OpError::type_error)
}

fn fetch_headers(
    pairs: Vec<(String, String)>,
) -> std::result::Result<reqwest::header::HeaderMap, OpError> {
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in pairs {
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
            OpError::type_error(format!("invalid host fetch header name {name:?}: {error}"))
        })?;
        let value =
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()).map_err(|error| {
                OpError::type_error(format!("invalid host fetch header value: {error}"))
            })?;
        headers.append(name, value);
    }
    Ok(headers)
}

async fn send_fetch(
    state: &Rc<RefCell<OpState>>,
    request: reqwest::RequestBuilder,
    cancellation: Option<(Arc<AtomicBool>, Arc<Notify>)>,
) -> std::result::Result<HttpFetchResponse, String> {
    let bodies = {
        let mut state = state.borrow_mut();
        if !state.has::<HttpResponseBodies>() {
            state.put(HttpResponseBodies::default());
        }
        state.borrow::<HttpResponseBodies>().clone()
    };
    let response = match cancellation {
        Some((canceled, canceled_notify)) => {
            let canceled_wait = canceled_notify.notified();
            tokio::pin!(canceled_wait);
            canceled_wait.as_mut().enable();
            if canceled.load(Ordering::SeqCst) {
                return Err("host fetch request canceled".to_string());
            }
            tokio::select! {
                response = request.send() => response,
                _ = canceled_wait => return Err("host fetch request canceled".to_string()),
            }
        }
        None => request.send().await,
    }
    .map_err(|error| format!("host fetch failed: {error}"))?;

    let status = response.status();
    let headers = response
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect();
    let body_handle = bodies.borrow_mut().insert(ResponseBody {
        upstream: Some(response),
        cancel: None,
    });
    let boundary = current_time_boundary();
    Ok(HttpFetchResponse {
        status: status.as_u16(),
        status_text: status.canonical_reason().unwrap_or_default().to_string(),
        headers,
        body_handle,
        boundary_now_ms: boundary.now_ms,
        boundary_perf_ms: boundary.perf_ms,
        prepared_handle: None,
    })
}

/// Drains a host fetch response body directly into a UTF-8 string in one op
/// (skipping `ReadableStream`, chunk loops, and a separate UTF-8 decode call).
pub(crate) async fn op_http_response_take_text(
    state: Rc<RefCell<OpState>>,
    body_handle: u32,
) -> std::result::Result<String, OpError> {
    let Some(mut read) = ResponseRead::begin(&state.borrow(), body_handle) else {
        return Ok(String::new());
    };
    let upstream = read.upstream.take().expect("checked upstream");
    let bytes = tokio::select! {
        biased;
        _ = &mut read.canceled => {
            read.bodies.borrow_mut().remove(read.id);
            return Err(OpError::type_error("Host fetch body was canceled"));
        }
        bytes = upstream.bytes() => {
            read.bodies.borrow_mut().remove(read.id);
            bytes.map_err(|e| OpError::type_error(format!("error reading a host fetch body: {e}")))?
        }
    };
    let slice = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    Ok(match std::str::from_utf8(slice) {
        Ok(text) => text.to_owned(),
        Err(_) => String::from_utf8_lossy(slice).into_owned(),
    })
}

/// Drains a host fetch response body directly into raw bytes in one op.
pub(crate) async fn op_http_response_take_bytes(
    state: Rc<RefCell<OpState>>,
    body_handle: u32,
) -> std::result::Result<ToJsBuffer, OpError> {
    let Some(mut read) = ResponseRead::begin(&state.borrow(), body_handle) else {
        return Ok(Vec::new().into());
    };
    let upstream = read.upstream.take().expect("checked upstream");
    let bytes = tokio::select! {
        biased;
        _ = &mut read.canceled => {
            read.bodies.borrow_mut().remove(read.id);
            return Err(OpError::type_error("Host fetch body was canceled"));
        }
        bytes = upstream.bytes() => {
            read.bodies.borrow_mut().remove(read.id);
            bytes.map_err(|e| OpError::type_error(format!("error reading a host fetch body: {e}")))?
        }
    };
    Ok(Vec::from(bytes).into())
}

/// The next chunk of a host fetch response body, or `null` at its end.
pub(crate) async fn op_http_response_read(
    state: Rc<RefCell<OpState>>,
    body_handle: u32,
) -> std::result::Result<Option<Bytes>, OpError> {
    let Some(mut read) = ResponseRead::begin(&state.borrow(), body_handle) else {
        return Ok(None);
    };
    let chunk = tokio::select! {
        biased;
        _ = &mut read.canceled => return Err(OpError::type_error("Host fetch body was canceled")),
        chunk = read.upstream.as_mut().unwrap().chunk() => chunk.map_err(|e|OpError::type_error(format!("error reading a host fetch body: {e}")))?,
    };
    if chunk.is_some() {
        read.put_back();
    }
    Ok(chunk)
}

pub(crate) fn op_http_response_close(state: &mut OpState, body_handle: u32) {
    if let Some(bodies) = state.try_borrow::<HttpResponseBodies>() {
        bodies.borrow_mut().remove(body_handle);
    }
}

fn normalized_egress_host(url: &reqwest::Url) -> Option<String> {
    let host = url.host_str()?.trim().to_ascii_lowercase();
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(&host);
    Some(
        host.parse::<IpAddr>()
            .map(|address| address.to_string())
            .unwrap_or_else(|_| host.to_string()),
    )
}

fn normalize_egress_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(address) => address
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(address)),
        address => address,
    }
}

fn http_fetch_context(
    state: &Rc<RefCell<OpState>>,
    request_context_handle: u32,
) -> std::result::Result<(RequestExecutionContext, Arc<AtomicBool>, Arc<Notify>), String> {
    if request_context_handle == 0 {
        return Err("host fetch request context handle must not be empty".to_string());
    }
    let context = {
        let state_ref = state.borrow();
        state_ref
            .borrow::<RequestSecretContexts>()
            .get(request_context_handle)
            .and_then(|context| {
                let execution = context
                    .execution
                    .as_ref()
                    .or_else(|| state_ref.try_borrow::<RequestExecutionContext>())?
                    .clone();
                let (canceled, notify) = context.cancellation();
                Some((execution, canceled, notify))
            })
    };
    context.ok_or_else(|| "host fetch context is unavailable (request likely canceled)".to_string())
}

pub(crate) async fn op_http_prepare(
    state: Rc<RefCell<OpState>>,
    request_context_handle: u32,
    method: String,
    url: String,
    headers: Vec<(String, String)>,
    body_handle: u32,
) -> std::result::Result<u32, OpError> {
    let body = state
        .borrow_mut()
        .borrow_mut::<HttpPreparedBodies>()
        .take(body_handle)
        .ok_or_else(|| OpError::type_error("Unknown upload body"))?;
    let url = reqwest::Url::parse(&url)
        .map_err(|e| OpError::type_error(format!("invalid host fetch URL: {e}")))?;
    let method = reqwest::Method::from_bytes(method.trim().to_ascii_uppercase().as_bytes())
        .map_err(|e| OpError::type_error(format!("invalid host fetch method: {e}")))?;
    let fetches = prepared_fetches(&mut state.borrow_mut());
    let client = pinned_client(&state, request_context_handle, &url, false)
        .await
        .map_err(OpError::type_error)?;
    let mut headers = fetch_headers(headers)?;
    headers.remove(reqwest::header::HOST);
    headers.remove(reqwest::header::CONTENT_LENGTH);
    Ok(fetches.borrow_mut().insert(PreparedFetch {
        owner: request_context_handle,
        closed: Rc::new(Notify::new()),
        method,
        url,
        headers,
        body,
        client,
    }))
}

pub(crate) fn op_http_fetch_close(state: &mut OpState, handle: u32) {
    if let Some(fetches) = state.try_borrow::<PreparedFetches>() {
        fetches.borrow_mut().remove(handle);
    }
}

pub(crate) fn op_http_body_take(state: &mut OpState, body_handle: u32) -> ToJsBuffer {
    state
        .borrow_mut::<HttpPreparedBodies>()
        .take(body_handle)
        .map(Vec::from)
        .unwrap_or_default()
        .into()
}

/// Takes a prepared host body directly as a UTF-8 string (stripping any
/// leading UTF-8 BOM to match WHATWG Fetch `UTF-8 decode`), avoiding an
/// intermediate `Uint8Array` and a separate `op_encoding_decode_utf8` call.
pub(crate) fn op_http_body_take_text(state: &mut OpState, body_handle: u32) -> String {
    let Some(bytes) = state.borrow_mut::<HttpPreparedBodies>().take(body_handle) else {
        return String::new();
    };
    let slice = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    match std::str::from_utf8(slice) {
        Ok(text) => text.to_owned(),
        Err(_) => String::from_utf8_lossy(slice).into_owned(),
    }
}

pub(crate) fn op_http_body_store(
    state: &mut OpState,
    body: JsBuffer,
) -> std::result::Result<u32, OpError> {
    state
        .borrow_mut::<HttpPreparedBodies>()
        .try_insert_owned(body.into_vec())
}

pub(super) fn op_http_body_take_async(
    state: Rc<RefCell<OpState>>,
    handle: u32,
) -> impl Future<Output = std::result::Result<Option<Bytes>, OpError>> + use<> {
    // Consume the handle at admission, including when the read is canceled
    // before the pending operation is polled.
    let bytes = state
        .borrow_mut()
        .borrow_mut::<HttpPreparedBodies>()
        .take(handle);
    std::future::ready(Ok(bytes))
}

pub(crate) fn op_http_body_store_text(
    state: &mut OpState,
    body: String,
) -> std::result::Result<u32, OpError> {
    state
        .borrow_mut::<HttpPreparedBodies>()
        .try_insert_owned(body.into_bytes())
}

pub(crate) fn op_http_headers_store(state: &mut OpState, headers: Vec<(String, String)>) -> u32 {
    state.borrow_mut::<HttpPreparedHeaders>().insert(headers)
}

pub(crate) fn op_http_headers_take(
    state: &mut OpState,
    headers_handle: u32,
) -> Vec<(String, String)> {
    state
        .borrow_mut::<HttpPreparedHeaders>()
        .take(headers_handle)
        .unwrap_or_default()
}

pub(crate) async fn op_http_redirect(
    state: Rc<RefCell<OpState>>,
    context: u32,
    handle: u32,
    status: u32,
    location: String,
) -> std::result::Result<String, OpError> {
    let unavailable = || OpError::type_error("prepared fetch is unavailable");
    let fetches = prepared_fetches(&mut state.borrow_mut());
    let next = fetches
        .borrow()
        .get(handle)
        .filter(|fetch| fetch.owner == context)
        .ok_or_else(unavailable)?
        .url
        .join(&location)
        .map_err(|e| OpError::type_error(format!("invalid redirect URL: {e}")))?;
    let client = pinned_client(&state, context, &next, true)
        .await
        .map_err(OpError::type_error)?;
    let mut fetches = fetches.borrow_mut();
    let fetch = fetches.get_mut(handle).ok_or_else(unavailable)?;
    use reqwest::{Method, header};
    if fetch.url.origin() != next.origin() {
        for key in [
            header::AUTHORIZATION,
            header::PROXY_AUTHORIZATION,
            header::COOKIE,
        ] {
            fetch.headers.remove(key);
        }
    }
    if (301..=303).contains(&status) && fetch.method != Method::HEAD && fetch.method != Method::GET
    {
        fetch.method = Method::GET;
        fetch.body = Bytes::new();
        for key in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_ENCODING,
            header::CONTENT_LANGUAGE,
            header::CONTENT_LOCATION,
            header::TRANSFER_ENCODING,
        ] {
            fetch.headers.remove(key);
        }
    }
    fetch.client = client;
    fetch.url = next;
    Ok(fetch.url.to_string())
}

pub(crate) fn is_egress_url_allowed(url: &reqwest::Url, allow_hosts: &[EgressAllowHost]) -> bool {
    if allow_hosts.is_empty() {
        return false;
    }
    let Some(host) = normalized_egress_host(url) else {
        return false;
    };
    let literal_address = host.parse::<std::net::IpAddr>().ok();
    let Some(request_port) = url.port_or_known_default() else {
        return false;
    };
    let Some(default_port) = default_port_for_scheme(url.scheme()) else {
        return false;
    };
    allow_hosts.iter().any(|allowed| {
        allowed.matches(&host, request_port, default_port)
            && literal_address.is_none_or(|address| {
                is_public_egress_address(normalize_egress_ip(address)) || allowed.allow_private
            })
    })
}

fn is_public_egress_address(address: std::net::IpAddr) -> bool {
    match address {
        std::net::IpAddr::V4(address) => {
            let octets = address.octets();
            !(address.is_private()
                || address.is_loopback()
                || address.is_link_local()
                || address.is_broadcast()
                || address.is_documentation()
                || address.is_unspecified()
                || address.is_multicast()
                || octets[0] == 0
                || octets[0] >= 224
                || (octets[0] == 100 && (64..=127).contains(&octets[1]))
                || (octets[0] == 198 && (18..=19).contains(&octets[1]))
                || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
                || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99))
        }
        std::net::IpAddr::V6(address) => {
            let segments = address.segments();
            // Restrict untrusted destinations to conventional global-unicast space. This
            // deliberately excludes transition/local-use prefixes whose embedded IPv4 address
            // could otherwise provide another route to loopback or private networks.
            (segments[0] & 0xe000) == 0x2000
                && !(segments[0] == 0x2001 && segments[1] <= 0x01ff)
                && !(segments[0] == 0x2001 && segments[1] == 0x0db8)
                && segments[0] != 0x2002
                && !(segments[0] == 0x3fff && (segments[1] & 0xf000) == 0)
        }
    }
}

fn default_port_for_scheme(scheme: &str) -> Option<u16> {
    match scheme {
        "http" => Some(80),
        "https" => Some(443),
        _ => None,
    }
}

#[cfg(test)]
mod egress_dns_tests {
    use super::*;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct FixedResolver {
        addresses: Vec<SocketAddr>,
    }

    impl EgressDnsResolver for FixedResolver {
        fn resolve(&self, _host: &str, _port: u16) -> EgressDnsFuture {
            let addresses = self.addresses.clone();
            Box::pin(async move { Ok(addresses) })
        }
    }

    #[derive(Debug)]
    struct RebindingResolver {
        calls: Arc<AtomicUsize>,
    }

    impl EgressDnsResolver for RebindingResolver {
        fn resolve(&self, _host: &str, port: u16) -> EgressDnsFuture {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let address = if call == 0 {
                    IpAddr::from([93, 184, 216, 34])
                } else {
                    IpAddr::from([127, 0, 0, 1])
                };
                Ok(vec![SocketAddr::new(address, port)])
            })
        }
    }

    fn allow(rule: &str) -> Vec<EgressAllowHost> {
        vec![parse_egress_allow_host(rule).expect("allow rule should parse")]
    }

    #[tokio::test]
    async fn public_dns_answers_are_accepted_and_pinned_to_the_request_port() {
        let url = reqwest::Url::parse("https://api.example.com/resource").expect("url");
        let resolved = resolve_egress_target(
            &url,
            &allow("api.example.com"),
            &FixedResolver {
                addresses: vec!["93.184.216.34:0".parse().expect("address")],
            },
        )
        .await
        .expect("public answer should pass");

        assert_eq!(resolved.host, "api.example.com");
        assert_eq!(
            resolved.addresses,
            vec!["93.184.216.34:443".parse().unwrap()]
        );
    }

    #[tokio::test]
    async fn public_to_loopback_rebinding_cannot_replace_the_pinned_answer() {
        let calls = Arc::new(AtomicUsize::new(0));
        let url = reqwest::Url::parse("https://api.example.com/resource").expect("url");
        let resolved = resolve_egress_target(
            &url,
            &allow("api.example.com"),
            &RebindingResolver {
                calls: calls.clone(),
            },
        )
        .await
        .expect("first public answer should pass");
        let pinned = PinnedDnsResolver {
            host: resolved.host,
            addresses: resolved.addresses,
        };

        let connection_addresses = pinned
            .resolve(Name::from_str("api.example.com").expect("name"))
            .await
            .expect("pinned host should resolve")
            .collect::<Vec<_>>();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            connection_addresses,
            vec!["93.184.216.34:443".parse().unwrap()]
        );
    }

    #[tokio::test]
    async fn redirect_hop_revalidates_and_rejects_a_rebound_hostname() {
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = RebindingResolver {
            calls: calls.clone(),
        };
        let url = reqwest::Url::parse("https://api.example.com/resource").expect("url");

        resolve_egress_target(&url, &allow("api.example.com"), &resolver)
            .await
            .expect("initial public answer should pass");
        let error = resolve_egress_target(&url, &allow("api.example.com"), &resolver)
            .await
            .expect_err("redirect hop must reject a rebound loopback answer");

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(error.contains("non-public address 127.0.0.1"));
    }

    #[tokio::test]
    async fn wildcard_rules_still_validate_and_pin_the_requested_hostname() {
        let url = reqwest::Url::parse("https://edge.api.example.com/resource").expect("url");
        let resolved = resolve_egress_target(
            &url,
            &allow("*.example.com"),
            &FixedResolver {
                addresses: vec!["93.184.216.34:443".parse().expect("address")],
            },
        )
        .await
        .expect("wildcard child should pass");

        assert_eq!(resolved.host, "edge.api.example.com");
        let pinned = PinnedDnsResolver {
            host: resolved.host,
            addresses: resolved.addresses,
        };
        assert!(
            pinned
                .resolve(Name::from_str("unrelated.example.com").expect("name"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn mixed_public_and_private_dns_answers_are_rejected() {
        let url = reqwest::Url::parse("https://api.example.com/resource").expect("url");
        let error = resolve_egress_target(
            &url,
            &allow("api.example.com"),
            &FixedResolver {
                addresses: vec![
                    "93.184.216.34:443".parse().expect("public address"),
                    "127.0.0.1:443".parse().expect("private address"),
                ],
            },
        )
        .await
        .expect_err("mixed answer must be denied");

        assert!(error.contains("non-public address 127.0.0.1"));
    }

    #[tokio::test]
    async fn trusted_private_dns_rule_accepts_private_answers() {
        let url = reqwest::Url::parse("http://internal.example:8080/").expect("url");
        let resolved = resolve_egress_target(
            &url,
            &allow("private:internal.example:8080"),
            &FixedResolver {
                addresses: vec!["10.0.0.8:8080".parse().expect("private address")],
            },
        )
        .await
        .expect("trusted private answer should pass");

        assert_eq!(resolved.addresses, vec!["10.0.0.8:8080".parse().unwrap()]);
    }

    #[tokio::test]
    async fn ipv4_mapped_loopback_dns_answer_is_rejected() {
        let url = reqwest::Url::parse("https://api.example.com/").expect("url");
        let error = resolve_egress_target(
            &url,
            &allow("api.example.com"),
            &FixedResolver {
                addresses: vec!["[::ffff:127.0.0.1]:443".parse().expect("mapped address")],
            },
        )
        .await
        .expect_err("mapped loopback must be denied");

        assert!(error.contains("non-public address"));
    }

    #[tokio::test]
    async fn public_ipv6_dns_answer_is_accepted() {
        let url = reqwest::Url::parse("https://api.example.com/").expect("url");
        let resolved = resolve_egress_target(
            &url,
            &allow("api.example.com"),
            &FixedResolver {
                addresses: vec![
                    "[2606:4700:4700::1111]:443"
                        .parse()
                        .expect("public IPv6 address"),
                ],
            },
        )
        .await
        .expect("public IPv6 should pass");

        assert_eq!(resolved.addresses.len(), 1);
    }

    #[tokio::test]
    async fn non_public_and_transition_ipv6_answers_are_rejected() {
        let url = reqwest::Url::parse("https://api.example.com/").expect("url");
        for address in [
            "[fec0::1]:443",
            "[::7f00:1]:443",
            "[64:ff9b::7f00:1]:443",
            "[2002:7f00:1::]:443",
            "[3fff::1]:443",
        ] {
            let error = resolve_egress_target(
                &url,
                &allow("api.example.com"),
                &FixedResolver {
                    addresses: vec![address.parse().expect("IPv6 address")],
                },
            )
            .await
            .expect_err("non-public IPv6 answer must be denied");
            assert!(error.contains("non-public address"), "{address}: {error}");
        }
    }

    #[tokio::test]
    async fn pinned_resolver_refuses_a_second_hostname() {
        let resolver = PinnedDnsResolver {
            host: "api.example.com".to_string(),
            addresses: vec!["93.184.216.34:443".parse().expect("address")],
        };
        let expected = resolver
            .resolve(Name::from_str("api.example.com").expect("name"))
            .await
            .expect("expected hostname should resolve")
            .collect::<Vec<_>>();
        assert_eq!(expected, resolver.addresses);
        assert!(
            resolver
                .resolve(Name::from_str("rebound.example.com").expect("name"))
                .await
                .is_err()
        );
    }

    #[test]
    fn shared_egress_pool_caches_dns_and_isolates_clients_by_worker() {
        let pool = SharedEgressPool::default();
        let addr: SocketAddr = "93.184.216.34:443".parse().expect("address");
        pool.store_dns("API.Example.Com".to_string(), 443, vec![addr]);
        assert_eq!(pool.lookup_dns("api.example.com", 443), Some(vec![addr]));
        assert_eq!(pool.lookup_dns("api.example.com", 8443), None);

        let url = reqwest::Url::parse("https://api.example.com/resource").expect("url");
        let target = ResolvedEgressTarget {
            host: "api.example.com".to_string(),
            addresses: vec![addr],
        };
        let _c1 = pool
            .get_or_build_client(Arc::from("worker-a"), url.origin(), target.clone())
            .expect("worker-a client 1");
        let _c2 = pool
            .get_or_build_client(Arc::from("worker-a"), url.origin(), target.clone())
            .expect("worker-a client 2");
        let _c3 = pool
            .get_or_build_client(Arc::from("worker-b"), url.origin(), target)
            .expect("worker-b client");
        let count = pool.inner.clients.lock().expect("lock").0.len();
        assert_eq!(
            count, 2,
            "same worker shares one pinned client pool while distinct workers stay isolated"
        );
    }
}
