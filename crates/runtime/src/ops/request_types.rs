use super::*;
use std::borrow::Borrow;
use std::cell::{Cell, OnceCell};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::LazyLock;

/// Stack-backed short UTF-8 token (up to 23 bytes inline, zero heap allocations
/// and zero atomics on clone/drop), falling back to `Arc<str>` for longer keys.
#[derive(Clone)]
pub(crate) enum CompactToken {
    Inline { len: u8, bytes: [u8; 23] },
    Heap(Arc<str>),
}

impl CompactToken {
    pub(crate) fn from_str(value: &str) -> Self {
        let raw = value.as_bytes();
        if raw.len() <= 23 {
            let mut bytes = [0u8; 23];
            bytes[..raw.len()].copy_from_slice(raw);
            Self::Inline {
                len: raw.len() as u8,
                bytes,
            }
        } else {
            Self::Heap(Arc::from(value))
        }
    }

    pub(crate) fn from_hex_token(prefix: &str, mut value: u64) -> Self {
        let mut digits = [0u8; 16];
        let mut start = digits.len();
        loop {
            start -= 1;
            digits[start] = b"0123456789abcdef"[(value & 15) as usize];
            value >>= 4;
            if value == 0 {
                break;
            }
        }
        let hex = &digits[start..];
        let total = prefix.len() + 1 + hex.len();
        if total <= 23 {
            let mut bytes = [0u8; 23];
            bytes[..prefix.len()].copy_from_slice(prefix.as_bytes());
            bytes[prefix.len()] = b'-';
            bytes[prefix.len() + 1..total].copy_from_slice(hex);
            Self::Inline {
                len: total as u8,
                bytes,
            }
        } else {
            let hex_str = std::str::from_utf8(hex).expect("hex digits are ASCII");
            let mut out = String::with_capacity(total);
            out.push_str(prefix);
            out.push('-');
            out.push_str(hex_str);
            Self::Heap(Arc::from(out))
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, bytes } => {
                // SAFETY: `Inline` is only constructed from valid UTF-8 slices or ASCII hex.
                unsafe { std::str::from_utf8_unchecked(&bytes[..usize::from(*len)]) }
            }
            Self::Heap(value) => value,
        }
    }
}

impl Deref for CompactToken {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for CompactToken {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for CompactToken {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for CompactToken {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Inline {
                    len: a_len,
                    bytes: a_bytes,
                },
                Self::Inline {
                    len: b_len,
                    bytes: b_bytes,
                },
            ) => *a_len == *b_len && *a_bytes == *b_bytes,
            _ => self.as_str() == other.as_str(),
        }
    }
}

impl Eq for CompactToken {}

impl PartialEq<str> for CompactToken {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for CompactToken {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for CompactToken {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<CompactToken> for String {
    #[inline]
    fn eq(&self, other: &CompactToken) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Hash for CompactToken {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl fmt::Display for CompactToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for CompactToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl From<&str> for CompactToken {
    #[inline]
    fn from(value: &str) -> Self {
        Self::from_str(value)
    }
}

impl From<String> for CompactToken {
    #[inline]
    fn from(value: String) -> Self {
        if value.len() <= 23 {
            Self::from_str(&value)
        } else {
            Self::Heap(Arc::from(value))
        }
    }
}

impl From<CompactToken> for String {
    #[inline]
    fn from(value: CompactToken) -> Self {
        value.as_str().to_owned()
    }
}

pub type RequestBodyChunk = std::result::Result<Bytes, String>;
pub type RequestBodyReceiver = mpsc::Receiver<RequestBodyChunk>;

#[derive(Default)]
struct PreparedBodiesInner {
    handles: HandleTable<PreparedBody>,
    retained_bytes: usize,
    max_retained_bytes: usize,
}

pub(crate) struct PreparedBody {
    pub(crate) bytes: Bytes,
    pub(crate) exact_backing: bool,
}

impl PreparedBody {
    pub(crate) fn from_vec(bytes: Vec<u8>) -> Self {
        Self {
            bytes: bytes.into_boxed_slice().into(),
            exact_backing: true,
        }
    }
}

/// Retains space in the same budget as prepared bodies while the bytes
/// wait behind a different handle type.
pub(crate) struct PreparedBodyReservation {
    bodies: Rc<RefCell<PreparedBodiesInner>>,
    len: usize,
}

impl PreparedBodyReservation {
    pub(crate) fn release(&mut self, len: usize) {
        self.len -= len;
        self.bodies.borrow_mut().retained_bytes -= len;
    }
}

impl Drop for PreparedBodyReservation {
    fn drop(&mut self) {
        self.bodies.borrow_mut().retained_bytes -= self.len;
    }
}

impl PreparedBodiesInner {
    fn charge(&mut self, len: usize) -> std::result::Result<(), OpError> {
        let next = self.retained_bytes.saturating_add(len);
        if self.max_retained_bytes != 0 && next > self.max_retained_bytes {
            return Err(OpError::range_error(format!(
                "prepared body storage exceeded isolate heap limit ({} bytes)",
                self.max_retained_bytes
            )));
        }
        self.retained_bytes = next;
        Ok(())
    }
}

/// Bodies passed between ops by handle. An empty body takes no entry: it is
/// handle 0. Retains an aggregate per-isolate byte budget so unread host-backed
/// responses cannot grow past the isolate heap limit.
#[derive(Default, Clone)]
pub struct HttpPreparedBodies {
    bodies: Rc<RefCell<PreparedBodiesInner>>,
}

impl HttpPreparedBodies {
    pub(crate) fn with_max_bytes(max_retained_bytes: usize) -> Self {
        Self {
            bodies: Rc::new(RefCell::new(PreparedBodiesInner {
                handles: HandleTable::default(),
                retained_bytes: 0,
                max_retained_bytes,
            })),
        }
    }

    pub(crate) fn try_insert(
        &mut self,
        body: impl Into<Bytes>,
    ) -> std::result::Result<u32, OpError> {
        self.insert(PreparedBody {
            bytes: body.into(),
            exact_backing: false,
        })
    }

    pub(crate) fn try_insert_owned(&mut self, body: Vec<u8>) -> std::result::Result<u32, OpError> {
        self.insert(PreparedBody::from_vec(body))
    }

    pub(crate) fn reserve(
        &self,
        len: usize,
    ) -> std::result::Result<PreparedBodyReservation, OpError> {
        self.bodies.borrow_mut().charge(len)?;
        Ok(PreparedBodyReservation {
            bodies: Rc::clone(&self.bodies),
            len,
        })
    }

    pub(crate) fn insert(&mut self, body: PreparedBody) -> std::result::Result<u32, OpError> {
        if body.bytes.is_empty() {
            return Ok(0);
        }
        let mut inner = self.bodies.borrow_mut();
        inner.charge(body.bytes.len())?;
        Ok(inner.handles.insert(body))
    }

    pub(crate) fn peek_len(&self, handle: u32) -> Option<usize> {
        if handle == 0 {
            return Some(0);
        }
        RefCell::borrow(&self.bodies)
            .handles
            .get(handle)
            .map(|entry| entry.bytes.len())
    }

    pub(crate) fn take(&mut self, handle: u32) -> Option<Bytes> {
        self.take_prepared(handle).map(|body| body.bytes)
    }

    pub(crate) fn take_prepared(&mut self, handle: u32) -> Option<PreparedBody> {
        if handle == 0 {
            return Some(PreparedBody {
                bytes: Bytes::new(),
                exact_backing: true,
            });
        }
        let mut inner = self.bodies.borrow_mut();
        let body = inner.handles.remove(handle)?;
        inner.retained_bytes = inner.retained_bytes.saturating_sub(body.bytes.len());
        Some(body)
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        RefCell::borrow(&self.bodies).handles.len()
    }

    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        RefCell::borrow(&self.bodies).retained_bytes
    }
}

type HeaderPairs = Vec<(String, String)>;

/// Header lists passed between ops by handle. An empty list takes no entry:
/// it is handle 0.
#[derive(Default, Clone)]
pub struct HttpPreparedHeaders {
    headers: Rc<RefCell<HandleTable<HeaderPairs>>>,
}

impl HttpPreparedHeaders {
    pub(crate) fn insert(&mut self, headers: Vec<(String, String)>) -> u32 {
        if headers.is_empty() {
            return 0;
        }
        self.headers.borrow_mut().insert(headers)
    }

    pub(crate) fn peek_cloned(&self, handle: u32) -> Option<Vec<(String, String)>> {
        if handle == 0 {
            return Some(Vec::new());
        }
        RefCell::borrow(&self.headers).get(handle).cloned()
    }

    /// Returns `true` if the prepared header list contains a `cache-control`
    /// directive without cloning the underlying `Vec`.
    pub(crate) fn has_cache_control(&self, handle: u32) -> bool {
        if handle == 0 {
            return false;
        }
        RefCell::borrow(&self.headers)
            .get(handle)
            .is_some_and(|pairs| {
                pairs
                    .iter()
                    .any(|(name, _)| name.eq_ignore_ascii_case("cache-control"))
            })
    }

    pub(crate) fn take(&mut self, handle: u32) -> Option<Vec<(String, String)>> {
        if handle == 0 {
            return Some(Vec::new());
        }
        self.headers.borrow_mut().remove(handle)
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        RefCell::borrow(&self.headers).len()
    }
}

pub(crate) type RequestInvocationHandles = HandleTable<WorkerRequestPayload>;

pub(crate) type WorkerDeploymentHandles = HandleTable<WorkerDeploymentPayload>;

#[derive(Clone, Debug, Serialize)]
pub(crate) struct WorkerDeploymentPayload {
    pub(crate) kv_bindings: Vec<String>,
    pub(crate) memory_bindings: Vec<String>,
    pub(crate) service_bindings: Vec<WorkerServiceBindingPayload>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct WorkerServiceBindingPayload {
    pub(crate) binding: String,
    pub(crate) service: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct WorkerRequestPayload {
    pub(crate) request_id: String,
    pub(crate) request_context_handle: u32,
    pub(crate) completion_handle: u32,
    pub(crate) memory_request_scope_handle: u32,
    pub(crate) memory_call: Option<MemoryExecutionCall>,
    pub(crate) request_body_stream_handle: u32,
    pub(crate) request_headers_handle: u32,
    pub(crate) request_body_handle: u32,
    pub(crate) stream_response: bool,
    pub(crate) max_response_body_bytes: usize,
    pub(crate) max_request_body_bytes: usize,
    pub(crate) method: String,
    pub(crate) url: String,
    pub(crate) input_request_id: String,
    pub(crate) cache_bypass_stale: bool,
}

/// Compact positional tuple serialized for `op_request_invocation_take` so JS
/// skips parsing object key strings on every incoming request.
#[derive(Debug, Serialize)]
pub(crate) struct WorkerRequestTaken(
    pub(crate) String,                      // 0: request_id
    pub(crate) u32,                         // 1: request_context_handle
    pub(crate) u32,                         // 2: completion_handle
    pub(crate) u32,                         // 3: memory_request_scope_handle
    pub(crate) Option<MemoryExecutionCall>, // 4: memory_call
    pub(crate) u32,                         // 5: request_body_stream_handle
    pub(crate) u32,                         // 6: request_body_handle
    pub(crate) Vec<(String, String)>,       // 7: headers
    pub(crate) bool,                        // 8: stream_response
    pub(crate) usize,                       // 9: max_response_body_bytes
    pub(crate) usize,                       // 10: max_request_body_bytes
    pub(crate) String,                      // 11: method
    pub(crate) String,                      // 12: url
    pub(crate) String,                      // 13: input_request_id
    pub(crate) u64,                         // 14: now_ms
    pub(crate) f64,                         // 15: perf_ms
    pub(crate) bool,                        // 16: cache_bypass_stale
);

pub(crate) type MemoryRequestScopes = HandleTable<MemoryRequestScope>;

#[derive(Clone)]
pub(crate) struct MemoryRequestScope {
    pub(crate) request_context_handle: u32,
    pub(crate) lease: Option<Arc<crate::memory::MemoryLease>>,
    pub(crate) namespace: String,
    pub(crate) memory_key: String,
    pub(crate) owner_epoch: i64,
}

#[derive(Default)]
pub struct ActiveRequestContextHandles {
    slot: Option<ActiveRequestContext>,
    next_completion: u32,
    request_ids: HashMap<CompactToken, u32>,
    contexts: HashMap<u32, ActiveRequestContext>,
    /// The request context handle behind each completion handle.
    completion_handles: HashMap<u32, u32>,
}

impl ActiveRequestContextHandles {
    pub(crate) fn insert(&mut self, mut context: ActiveRequestContext) -> u32 {
        if context.request_id.trim().is_empty()
            || context.completion_token.trim().is_empty()
            || context.request_context_handle == 0
        {
            return 0;
        }
        let completion_handle = loop {
            self.next_completion = self.next_completion.wrapping_add(1);
            if self.next_completion != 0
                && self
                    .slot
                    .as_ref()
                    .is_none_or(|slot| slot.completion_handle != self.next_completion)
                && !self.completion_handles.contains_key(&self.next_completion)
            {
                break self.next_completion;
            }
        };
        context.completion_handle = completion_handle;
        if self.slot.is_none() && self.contexts.is_empty() {
            self.slot = Some(context);
            return completion_handle;
        }
        if let Some(first) = self.slot.take() {
            self.insert_mapped(first);
        }
        self.insert_mapped(context);
        completion_handle
    }

    fn insert_mapped(&mut self, context: ActiveRequestContext) {
        let request_handle = context.request_context_handle;
        let completion_handle = context.completion_handle;
        if let Some(previous) = self
            .request_ids
            .insert(context.request_id.clone(), request_handle)
            && let Some(previous_context) = self.contexts.remove(&previous)
        {
            self.completion_handles
                .remove(&previous_context.completion_handle);
        }
        if let Some(previous) = self.contexts.insert(request_handle, context) {
            self.request_ids.remove(&previous.request_id);
            self.completion_handles.remove(&previous.completion_handle);
        }
        self.completion_handles
            .insert(completion_handle, request_handle);
    }

    pub(crate) fn get_request(&self, request_id: &str) -> Option<u32> {
        if let Some(slot) = &self.slot {
            return (slot.request_id == request_id).then_some(slot.request_context_handle);
        }
        self.request_ids
            .get(request_id)
            .copied()
            .filter(|handle| *handle > 0)
    }

    pub(crate) fn get_completion(&self, completion_handle: u32) -> Option<&ActiveRequestContext> {
        if let Some(slot) = &self.slot {
            return (slot.completion_handle == completion_handle).then_some(slot);
        }
        let request_context_handle = self.completion_handles.get(&completion_handle)?;
        self.contexts.get(request_context_handle)
    }

    fn get_completion_mut(&mut self, completion_handle: u32) -> Option<&mut ActiveRequestContext> {
        if let Some(slot) = &mut self.slot {
            return (slot.completion_handle == completion_handle).then_some(slot);
        }
        let request_context_handle = self.completion_handles.get(&completion_handle)?;
        self.contexts.get_mut(request_context_handle)
    }

    pub(crate) fn increment_wait_until(&mut self, completion_handle: u32) -> Option<usize> {
        let context = self.get_completion_mut(completion_handle)?;
        context.wait_until_count = context.wait_until_count.saturating_add(1);
        Some(context.wait_until_count)
    }

    pub(crate) fn mark_wait_until_done(
        &mut self,
        completion_handle: u32,
    ) -> Option<ActiveRequestContext> {
        let context = self.get_completion_mut(completion_handle)?;
        if context.wait_until_done_sent {
            return None;
        }
        context.wait_until_done_sent = true;
        Some(context.clone())
    }

    pub(crate) fn get_handle(&self, request_context_handle: u32) -> Option<&ActiveRequestContext> {
        if request_context_handle == 0 {
            return None;
        }
        if let Some(slot) = &self.slot {
            return (slot.request_context_handle == request_context_handle).then_some(slot);
        }
        self.contexts.get(&request_context_handle)
    }

    pub(crate) fn remove_handle(&mut self, handle: u32) -> Option<ActiveRequestContext> {
        if handle == 0 {
            return None;
        }
        if let Some(slot) = &self.slot {
            return (slot.request_context_handle == handle)
                .then(|| self.slot.take())
                .flatten();
        }
        let context = self.contexts.remove(&handle)?;
        self.request_ids.remove(&context.request_id);
        self.completion_handles.remove(&context.completion_handle);
        if self.contexts.len() == 1 {
            self.slot = self.contexts.drain().next().map(|(_, context)| context);
            self.request_ids.clear();
            self.completion_handles.clear();
        }
        Some(context)
    }
}

#[derive(Clone)]
pub(crate) struct ActiveRequestContext {
    pub(crate) request_context_handle: u32,
    pub(crate) completion_handle: u32,
    pub(crate) request_id: CompactToken,
    pub(crate) completion_token: CompactToken,
    pub(crate) wait_until_count: usize,
    pub(crate) wait_until_done_sent: bool,
}

pub(crate) type RequestSecretContexts = HandleTable<RequestSecretContext>;

pub(crate) struct RequestExecutionContextInner {
    pub(crate) worker_name: Arc<str>,
    pub(crate) generation: u64,
    pub(crate) service_bindings: Arc<HashMap<String, String>>,
    pub(crate) egress_allow_hosts: Arc<Vec<EgressAllowHost>>,
}

#[derive(Clone)]
pub(crate) struct RequestExecutionContext(Arc<RequestExecutionContextInner>);

impl Deref for RequestExecutionContext {
    type Target = RequestExecutionContextInner;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

static DEFAULT_REQUEST_EXECUTION_CONTEXT: LazyLock<Arc<RequestExecutionContextInner>> =
    LazyLock::new(|| {
        Arc::new(RequestExecutionContextInner {
            worker_name: Arc::<str>::from(""),
            generation: 0,
            service_bindings: Arc::new(HashMap::new()),
            egress_allow_hosts: Arc::new(Vec::new()),
        })
    });

impl Default for RequestExecutionContext {
    fn default() -> Self {
        Self(Arc::clone(&DEFAULT_REQUEST_EXECUTION_CONTEXT))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EgressAllowHost {
    pub(crate) host: String,
    pub(crate) wildcard: bool,
    pub(crate) port: Option<u16>,
    pub(crate) allow_private: bool,
}

impl EgressAllowHost {
    pub(crate) fn matches(&self, host: &str, request_port: u16, default_port: u16) -> bool {
        let port_matches = match self.port {
            Some(port) => port == request_port,
            None => request_port == default_port,
        };
        if !port_matches {
            return false;
        }
        if !self.wildcard {
            return host == self.host;
        }
        host == self.host
            || host
                .strip_suffix(self.host.as_str())
                .map(|prefix| prefix.ends_with('.'))
                .unwrap_or(false)
    }
}

pub(crate) fn parse_egress_allow_host(allowed: &str) -> Option<EgressAllowHost> {
    let allowed = allowed.trim().to_ascii_lowercase();
    if allowed.is_empty() {
        return None;
    }
    let (allowed, allow_private) = match allowed.strip_prefix("private:") {
        Some(value) => (value, true),
        None => (allowed.as_str(), false),
    };
    let (host, port) = if let Some(bracketed) = allowed.strip_prefix('[') {
        let closing = bracketed.find(']')?;
        let host = &bracketed[..closing];
        let suffix = &bracketed[closing + 1..];
        let port = if suffix.is_empty() {
            None
        } else {
            let value = suffix.strip_prefix(':')?;
            Some(value.parse::<u16>().ok().filter(|port| *port > 0)?)
        };
        let address = host.parse::<std::net::Ipv6Addr>().ok()?;
        (address.to_string(), port)
    } else if let Ok(address) = allowed.parse::<std::net::IpAddr>() {
        (address.to_string(), None)
    } else {
        match allowed.rsplit_once(':') {
            Some((host, port)) if port.chars().all(|char| char.is_ascii_digit()) => {
                let parsed = port.parse::<u16>().ok().filter(|port| *port > 0)?;
                (host.to_string(), Some(parsed))
            }
            _ => (allowed.to_string(), None),
        }
    };
    let (host, wildcard) = match host.strip_prefix("*.") {
        Some(suffix) if !suffix.is_empty() => (suffix.to_string(), true),
        Some(_) => return None,
        None => (host, false),
    };
    if host.is_empty() {
        return None;
    }
    Some(EgressAllowHost {
        host,
        wildcard,
        port,
        allow_private,
    })
}

impl RequestExecutionContext {
    pub(crate) fn new(init: RequestExecutionContextInit) -> Self {
        let RequestExecutionContextInit {
            worker_name,
            generation,
            service_bindings,
            egress_allow_hosts,
        } = init;
        let service_bindings = service_bindings
            .into_iter()
            .filter_map(|binding| {
                let env_name = binding.binding.trim().to_string();
                let service = binding.service.trim().to_string();
                if env_name.is_empty() || service.is_empty() {
                    return None;
                }
                Some((env_name, service))
            })
            .collect();
        let egress_allow_hosts = egress_allow_hosts
            .into_iter()
            .filter_map(|host| parse_egress_allow_host(&host))
            .collect();

        Self(Arc::new(RequestExecutionContextInner {
            worker_name: Arc::<str>::from(worker_name),
            generation,
            service_bindings: Arc::new(service_bindings),
            egress_allow_hosts: Arc::new(egress_allow_hosts),
        }))
    }
}

pub(crate) struct RequestExecutionContextInit {
    pub(crate) worker_name: String,
    pub(crate) generation: u64,
    pub(crate) service_bindings: Vec<WorkerServiceBindingPayload>,
    pub(crate) egress_allow_hosts: Vec<String>,
}

impl RequestExecutionContext {
    /// Creates an independent `Arc` copy for one isolate thread so per-request
    /// reads and clones inside that isolate never contend on a shared refcount.
    pub(crate) fn clone_detached(&self) -> Self {
        Self(Arc::new(RequestExecutionContextInner {
            worker_name: Arc::<str>::from(self.0.worker_name.as_ref()),
            generation: self.0.generation,
            service_bindings: Arc::new((*self.0.service_bindings).clone()),
            egress_allow_hosts: Arc::new((*self.0.egress_allow_hosts).clone()),
        }))
    }
}

pub(crate) struct RequestSecretContext {
    pub(crate) execution: Option<RequestExecutionContext>,
    canceled: Cell<bool>,
    observers: OnceCell<(Arc<AtomicBool>, Arc<Notify>)>,
}

impl RequestSecretContext {
    pub(crate) fn new(execution: RequestExecutionContext) -> Self {
        Self {
            execution: Some(execution),
            canceled: Cell::new(false),
            observers: OnceCell::new(),
        }
    }

    pub(crate) fn new_inherited() -> Self {
        Self {
            execution: None,
            canceled: Cell::new(false),
            observers: OnceCell::new(),
        }
    }

    fn observers(&self) -> &(Arc<AtomicBool>, Arc<Notify>) {
        self.observers.get_or_init(|| {
            (
                Arc::new(AtomicBool::new(self.canceled.get())),
                Arc::new(Notify::new()),
            )
        })
    }

    pub(crate) fn cancellation(&self) -> (Arc<AtomicBool>, Arc<Notify>) {
        self.observers().clone()
    }

    pub(crate) fn is_canceled(&self) -> bool {
        self.canceled.get()
            || self
                .observers
                .get()
                .is_some_and(|(flag, _)| flag.load(Ordering::SeqCst))
    }

    pub(crate) fn cancel(&self) {
        self.canceled.set(true);
        if let Some((flag, notify)) = self.observers.get() {
            flag.store(true, Ordering::SeqCst);
            notify.notify_waiters();
        }
    }
}

impl Drop for RequestSecretContext {
    fn drop(&mut self) {
        self.cancel();
    }
}

pub(crate) type RequestBodyStreams = HandleTable<Arc<RequestBodyStream>>;

pub(crate) struct RequestBodyStream {
    pub(crate) receiver: Mutex<RequestBodyReceiver>,
    pub(crate) canceled: AtomicBool,
    pub(crate) canceled_notify: Notify,
    pub(crate) bytes_read: AtomicUsize,
    pub(crate) max_bytes: usize,
}

impl RequestBodyStream {
    pub(crate) fn new(receiver: RequestBodyReceiver, max_bytes: usize) -> Self {
        Self {
            receiver: Mutex::new(receiver),
            canceled: AtomicBool::new(false),
            canceled_notify: Notify::new(),
            bytes_read: AtomicUsize::new(0),
            max_bytes,
        }
    }

    pub(crate) fn cancel(&self) {
        self.canceled.store(true, Ordering::SeqCst);
        self.canceled_notify.notify_waiters();
    }

    pub(crate) fn is_canceled(&self) -> bool {
        self.canceled.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_invocation_descriptor_keeps_request_state_behind_handles() {
        let mut handles = RequestInvocationHandles::default();
        let handle = handles.insert(WorkerRequestPayload {
            request_id: "runtime-1".to_string(),
            request_context_handle: 0,
            completion_handle: 0,
            memory_request_scope_handle: 0,
            memory_call: None,
            request_body_stream_handle: 0,
            request_headers_handle: 7,
            request_body_handle: 9,
            stream_response: false,
            max_response_body_bytes: 1024,
            max_request_body_bytes: 1024,
            method: "POST".to_string(),
            url: "http://worker/path".to_string(),
            input_request_id: "user-1".to_string(),
            cache_bypass_stale: false,
        });

        let descriptor = handles.remove(handle).expect("descriptor should exist");
        assert_eq!(descriptor.request_id, "runtime-1");
        assert_eq!(descriptor.method, "POST");
        assert_eq!(descriptor.request_headers_handle, 7);
        assert_eq!(descriptor.request_body_handle, 9);
        assert_eq!(descriptor.input_request_id, "user-1");
        assert!(descriptor.memory_call.is_none());
        let descriptor_value =
            serde_json::to_value(&descriptor).expect("descriptor should serialize");
        assert!(
            descriptor_value.get("body").is_none(),
            "request body must stay behind request-handle ops"
        );
        assert!(
            descriptor_value.get("headers").is_none(),
            "request headers must stay behind request-handle ops"
        );
        assert!(
            descriptor_value.get("request").is_none(),
            "descriptor should not reconstruct the request object before body take"
        );
        assert!(handles.remove(handle).is_none());
    }

    #[test]
    fn active_request_context_rejects_removed_or_stale_handles() {
        let mut handles = ActiveRequestContextHandles::default();
        let completion = handles.insert(ActiveRequestContext {
            request_context_handle: 42,
            completion_handle: 0,
            request_id: CompactToken::from("runtime-1"),
            completion_token: CompactToken::from("token-1"),
            wait_until_count: 0,
            wait_until_done_sent: false,
        });
        assert_ne!(completion, 0);
        assert_eq!(handles.get_request("runtime-1"), Some(42));
        assert_eq!(
            handles
                .get_completion(completion)
                .map(|context| context.request_context_handle),
            Some(42)
        );

        let removed = handles
            .remove_handle(42)
            .expect("active request context should remove");
        assert_eq!(removed.request_id, "runtime-1");
        assert_eq!(handles.get_request("runtime-1"), None);
        assert!(handles.get_handle(42).is_none());
        assert!(handles.get_completion(completion).is_none());
        assert!(handles.mark_wait_until_done(completion).is_none());
    }

    #[test]
    fn active_request_slot_preserves_wait_until_and_handle_identity_on_promotion() {
        let context = |handle, request: &str| ActiveRequestContext {
            request_context_handle: handle,
            completion_handle: 0,
            request_id: CompactToken::from(request),
            completion_token: CompactToken::from(format!("token-{handle}")),
            wait_until_count: 0,
            wait_until_done_sent: false,
        };
        let mut handles = ActiveRequestContextHandles {
            next_completion: u32::MAX - 1,
            ..Default::default()
        };
        let first = handles.insert(context(20, "first"));
        assert_eq!(first, u32::MAX);
        assert_eq!(handles.increment_wait_until(first), Some(1));
        let second = handles.insert(context(21, "second"));
        assert_eq!(second, 1);
        assert!(handles.slot.is_none());
        assert_eq!(handles.get_request("first"), Some(20));
        assert_eq!(handles.remove_handle(21).unwrap().request_id, "second");
        assert!(handles.get_completion(second).is_none());
        assert_eq!(handles.slot.as_ref().unwrap().completion_handle, first);
        assert_eq!(
            handles
                .mark_wait_until_done(first)
                .unwrap()
                .wait_until_count,
            1
        );
        assert!(handles.mark_wait_until_done(first).is_none());

        let replacement = handles.insert(context(22, "first"));
        assert_ne!(replacement, first);
        assert!(handles.get_completion(first).is_none());
        assert_eq!(handles.get_request("first"), Some(22));
        assert_eq!(
            handles
                .get_completion(replacement)
                .unwrap()
                .request_context_handle,
            22
        );
        assert!(handles.remove_handle(20).is_none());
    }

    #[test]
    fn late_cancellation_observer_sees_prior_cancel_and_drop_notifies_live_observer() {
        use futures_util::FutureExt;

        let context = || RequestSecretContext {
            execution: Some(RequestExecutionContext::default()),
            canceled: Cell::new(false),
            observers: OnceCell::new(),
        };
        let unobserved = context();
        unobserved.cancel();
        assert!(unobserved.observers.get().is_none());
        let (flag, _) = unobserved.cancellation();
        assert!(flag.load(Ordering::SeqCst));

        let observed = context();
        let (flag, notifier) = observed.cancellation();
        let mut notified = std::pin::pin!(notifier.notified());
        notified.as_mut().enable();
        drop(observed);
        assert!(flag.load(Ordering::SeqCst));
        assert!(notified.now_or_never().is_some());
    }
}

#[cfg(test)]
mod prepared_body_tests {
    use super::*;
    #[test]
    fn retained_budget_is_shared_across_detachment_and_released_on_transfer() {
        let mut awake = HttpPreparedBodies::with_max_bytes(8);
        let mut detached = awake.clone();
        let first = awake.try_insert(vec![1; 5]).unwrap();
        let second = detached.try_insert(vec![2; 3]).unwrap();
        assert!(detached.try_insert(vec![3]).is_err());
        assert_eq!(awake.retained_bytes(), 8);
        awake.take(first).unwrap();
        let next = detached.try_insert(vec![4; 5]).unwrap();
        detached.take(second).unwrap();
        awake.take(next).unwrap();
        assert_eq!(awake.retained_bytes(), 0);
    }
}
