//! An idle isolate can receive one invocation from its own HTTP executor.

use super::*;
use crate::worker_http::WorkerRetirement;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll, Waker};
use tokio::sync::watch;

pub(super) const IDLE_GC_DELAY: Duration = Duration::from_millis(500);

thread_local! {
    static HTTP_POLL: Cell<bool> = const { Cell::new(false) };
    static CURRENT_CONN_ID: Cell<u64> = const { Cell::new(0) };
    static NEXT_LOCAL_POLL_ID: Cell<u64> = const { Cell::new(1) };
    static CURRENT_LOCAL_POLL_ID: Cell<u64> = const { Cell::new(0) };
    static IDLE: RefCell<HashMap<Arc<str>, Vec<LocalIsolate>>> = RefCell::new(HashMap::new());
    static PENDING_LOCAL: RefCell<Option<LocalIsolate>> = const { RefCell::new(None) };
    static DELIVERED: Cell<Option<Option<Instant>>> = const { Cell::new(None) };
    static ALLOW_LOCAL_SERVICE: Cell<bool> = const { Cell::new(false) };
    static LOCAL_SERVICE_DEPTH: Cell<u8> = const { Cell::new(0) };
    static PENDING_LOCAL_SERVICE: RefCell<VecDeque<(LocalIsolate, IsolateExecutePayload)>> =
        const { RefCell::new(VecDeque::new()) };
    static THREAD_REPLY_SLOTS: RefCell<Option<[Arc<LocalReplySlot>; 16]>> =
        const { RefCell::new(None) };
    static THREAD_REQUEST_HEADERS: RefCell<Vec<(String, String)>> = const { RefCell::new(Vec::new()) };
    static THREAD_REQUEST_STRINGS: RefCell<Option<(String, String, String)>> =
        const { RefCell::new(None) };
}

#[derive(Clone)]
pub(super) struct LocalIsolate(Rc<Isolate>);

struct Isolate {
    worker: Arc<str>,
    generation: u64,
    id: u64,
    direct: Arc<super::direct::DirectIsolate>,
    handle: tokio::runtime::Handle,
    pending_events: Rc<RefCell<VecDeque<RuntimeEvent>>>,
    notified: Arc<Notify>,
    waker: Waker,
    shutdown: watch::Receiver<()>,
    event_tx: RuntimeEventSender,
    runtime: RefCell<Option<Box<dd_v8::JsRuntime>>>,
    command: Cell<Option<IsolateExecutePayload>>,
    launch_error: Cell<Option<RuntimeEvent>>,
    failure: Cell<Option<LocalFailure>>,
    last_activity: Cell<Option<Instant>>,
    last_conn_id: Cell<u64>,
    last_local_done_at: Cell<Option<Instant>>,
    sat_busy_ns: Cell<u64>,
    sat_total_ns: Cell<u64>,
    sat_samples: Cell<u8>,
    sat_switches: Cell<u8>,
    local_saturated: Cell<bool>,
    gc_watch: Cell<bool>,
    awaiting_isolate: Cell<bool>,
}

pub(crate) struct LocalReplySlot {
    active: AtomicU8,
    inner: StdMutex<LocalReplyInner>,
}

struct LocalReplyInner {
    generation: u64,
    value: Option<Result<WorkerStreamOutput>>,
    waker: Option<Waker>,
    waker_poll_id: u64,
    rx_alive: bool,
    tx_closed: bool,
}

impl LocalReplySlot {
    fn new() -> Self {
        Self {
            active: AtomicU8::new(0),
            inner: StdMutex::new(LocalReplyInner {
                generation: 0,
                value: None,
                waker: None,
                waker_poll_id: 0,
                rx_alive: false,
                tx_closed: false,
            }),
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<(LocalReplyTx, LocalReplyRx)> {
        self.active
            .compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        let generation = {
            let mut inner = self.inner.lock().expect("local reply slot mutex poisoned");
            inner.generation = inner.generation.wrapping_add(1);
            inner.value = None;
            inner.waker_poll_id = 0;
            inner.rx_alive = true;
            inner.tx_closed = false;
            inner.generation
        };
        Some((
            LocalReplyTx {
                slot: Arc::clone(self),
                generation,
                sent: false,
            },
            LocalReplyRx {
                slot: Arc::clone(self),
                generation,
                done: false,
            },
        ))
    }

    fn release_handle(&self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) struct LocalReplyTx {
    slot: Arc<LocalReplySlot>,
    generation: u64,
    sent: bool,
}

impl LocalReplyTx {
    #[allow(clippy::result_large_err)]
    fn send_inner(
        mut self,
        result: Result<WorkerStreamOutput>,
        allow_skip_wake: bool,
    ) -> std::result::Result<(), Result<WorkerStreamOutput>> {
        self.sent = true;
        let (outcome, waker) = {
            let mut inner = self
                .slot
                .inner
                .lock()
                .expect("local reply slot mutex poisoned");
            if !inner.rx_alive || inner.generation != self.generation {
                (Err(result), None)
            } else {
                inner.value = Some(result);
                let current_poll_id = CURRENT_LOCAL_POLL_ID.get();
                let skip_wake = allow_skip_wake
                    && current_poll_id != 0
                    && inner.waker_poll_id == current_poll_id
                    && is_current_local_reply_slot(&self.slot);
                let waker = if skip_wake { None } else { inner.waker.clone() };
                (Ok(()), waker)
            }
        };
        self.slot.release_handle();
        if let Some(waker) = waker {
            waker.wake();
        }
        outcome
    }
}

impl Drop for LocalReplyTx {
    fn drop(&mut self) {
        if self.sent {
            return;
        }
        let waker = {
            let mut inner = self
                .slot
                .inner
                .lock()
                .expect("local reply slot mutex poisoned");
            if inner.generation == self.generation && inner.rx_alive {
                inner.tx_closed = true;
                inner.waker.clone()
            } else {
                None
            }
        };
        self.slot.release_handle();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

pub(crate) struct LocalReplyRx {
    slot: Arc<LocalReplySlot>,
    generation: u64,
    done: bool,
}

impl LocalReplyRx {
    fn try_take_ready(&mut self) -> Option<std::result::Result<Result<WorkerStreamOutput>, ()>> {
        if self.done {
            return None;
        }
        let ready = {
            let mut inner = self
                .slot
                .inner
                .lock()
                .expect("local reply slot mutex poisoned");
            if let Some(value) = inner.value.take() {
                inner.rx_alive = false;
                Some(Ok(value))
            } else if inner.tx_closed {
                inner.rx_alive = false;
                Some(Err(()))
            } else {
                None
            }
        };
        if ready.is_some() {
            self.done = true;
            self.slot.release_handle();
        }
        ready
    }
}

impl Future for LocalReplyRx {
    type Output = std::result::Result<Result<WorkerStreamOutput>, ()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let ready = {
            let mut inner = self
                .slot
                .inner
                .lock()
                .expect("local reply slot mutex poisoned");
            if let Some(value) = inner.value.take() {
                inner.rx_alive = false;
                Some(Ok(value))
            } else if inner.tx_closed {
                inner.rx_alive = false;
                Some(Err(()))
            } else {
                inner.waker_poll_id = if HTTP_POLL.get() && is_current_thread_reply_slot(&self.slot)
                {
                    CURRENT_LOCAL_POLL_ID.get()
                } else {
                    0
                };
                match &mut inner.waker {
                    Some(existing) if existing.will_wake(cx.waker()) => {}
                    slot => *slot = Some(cx.waker().clone()),
                }
                None
            }
        };
        if let Some(result) = ready {
            self.done = true;
            self.slot.release_handle();
            Poll::Ready(result)
        } else {
            Poll::Pending
        }
    }
}

impl Drop for LocalReplyRx {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        {
            let mut inner = self
                .slot
                .inner
                .lock()
                .expect("local reply slot mutex poisoned");
            if inner.generation == self.generation {
                inner.rx_alive = false;
                inner.value = None;
            }
        }
        self.slot.release_handle();
    }
}

pub(crate) enum StreamReplySender {
    Oneshot(oneshot::Sender<Result<WorkerStreamOutput>>),
    Local(LocalReplyTx),
}

impl StreamReplySender {
    #[allow(clippy::result_large_err)]
    pub(crate) fn send(
        self,
        result: Result<WorkerStreamOutput>,
    ) -> std::result::Result<(), Result<WorkerStreamOutput>> {
        match self {
            Self::Oneshot(tx) => tx.send(result),
            Self::Local(tx) => tx.send_inner(result, false),
        }
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn send_local_sync(
        self,
        result: Result<WorkerStreamOutput>,
    ) -> std::result::Result<(), Result<WorkerStreamOutput>> {
        match self {
            Self::Oneshot(tx) => tx.send(result),
            Self::Local(tx) => tx.send_inner(result, true),
        }
    }
}

pub(crate) enum StreamReplyReceiver {
    Oneshot(oneshot::Receiver<Result<WorkerStreamOutput>>),
    Local(LocalReplyRx),
}

impl StreamReplyReceiver {
    pub(crate) fn try_take_ready(
        &mut self,
    ) -> Option<std::result::Result<Result<WorkerStreamOutput>, ()>> {
        match self {
            Self::Oneshot(rx) => match rx.try_recv() {
                Ok(value) => Some(Ok(value)),
                Err(oneshot::error::TryRecvError::Closed) => Some(Err(())),
                Err(oneshot::error::TryRecvError::Empty) => None,
            },
            Self::Local(rx) => rx.try_take_ready(),
        }
    }
}

impl Future for StreamReplyReceiver {
    type Output = std::result::Result<Result<WorkerStreamOutput>, ()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Oneshot(rx) => Pin::new(rx).poll(cx).map_err(|_| ()),
            Self::Local(rx) => Pin::new(rx).poll(cx),
        }
    }
}

fn is_current_thread_reply_slot(slot: &Arc<LocalReplySlot>) -> bool {
    THREAD_REPLY_SLOTS.with_borrow(|slots| {
        slots
            .as_ref()
            .is_some_and(|slots| slots.iter().any(|candidate| Arc::ptr_eq(candidate, slot)))
    })
}

fn is_current_local_reply_slot(slot: &Arc<LocalReplySlot>) -> bool {
    DELIVERED.get().is_some() && is_current_thread_reply_slot(slot)
}

fn acquire_thread_reply_slot() -> Option<(StreamReplySender, StreamReplyReceiver)> {
    let local = THREAD_REPLY_SLOTS.with_borrow_mut(|slot_array| {
        let slots = slot_array
            .get_or_insert_with(|| std::array::from_fn(|_| Arc::new(LocalReplySlot::new())));
        for candidate in slots.iter() {
            if let Some(pair) = candidate.try_acquire() {
                return Some(pair);
            }
        }
        None
    });
    local.map(|(tx, rx)| (StreamReplySender::Local(tx), StreamReplyReceiver::Local(rx)))
}

pub(in crate::service) fn stream_reply_channel() -> (StreamReplySender, StreamReplyReceiver) {
    if let Some(pair) = acquire_thread_reply_slot() {
        return pair;
    }
    let (tx, rx) = oneshot::channel();
    (
        StreamReplySender::Oneshot(tx),
        StreamReplyReceiver::Oneshot(rx),
    )
}

pub(in crate::service) fn service_reply_channel() -> (StreamReplySender, StreamReplyReceiver) {
    if let Some(pair) = acquire_thread_reply_slot() {
        return pair;
    }
    let (tx, rx) = oneshot::channel();
    (
        StreamReplySender::Oneshot(tx),
        StreamReplyReceiver::Oneshot(rx),
    )
}

// Reuses executor-thread request buffers during an inline HTTP poll.
pub(crate) fn take_request_header_buffer() -> Option<Vec<(String, String)>> {
    if !HTTP_POLL.get() {
        return None;
    }
    THREAD_REQUEST_HEADERS.with_borrow_mut(|buf| {
        if buf.is_empty() && buf.capacity() == 0 {
            None
        } else {
            Some(std::mem::take(buf))
        }
    })
}

pub(crate) fn take_request_strings() -> (String, String, String) {
    if !HTTP_POLL.get() {
        return (String::new(), String::new(), String::new());
    }
    THREAD_REQUEST_STRINGS
        .with_borrow_mut(Option::take)
        .unwrap_or_default()
}

pub(crate) fn recycle_request_buffers(
    mut method: String,
    mut url: String,
    mut request_id: String,
    headers: Vec<(String, String)>,
) {
    recycle_request_header_buffer(headers);
    if method.capacity() > 16 || url.capacity() > 1024 || request_id.capacity() > 64 {
        return;
    }
    if IDLE.with_borrow(|idle| idle.is_empty()) {
        return;
    }
    method.clear();
    url.clear();
    request_id.clear();
    THREAD_REQUEST_STRINGS.with_borrow_mut(|slot| {
        *slot = Some((method, url, request_id));
    });
}

pub(crate) fn recycle_request_header_buffer(mut headers: Vec<(String, String)>) {
    if headers.is_empty() || headers.capacity() > 32 {
        return;
    }
    if IDLE.with_borrow(|idle| idle.is_empty()) {
        return;
    }
    let mut bytes = 0usize;
    for (name, value) in &mut headers {
        bytes = bytes
            .saturating_add(name.capacity())
            .saturating_add(value.capacity());
        name.clear();
        value.clear();
    }
    if bytes <= 4096 {
        THREAD_REQUEST_HEADERS.with_borrow_mut(|slot| {
            *slot = headers;
        });
    }
}

impl LocalIsolate {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        worker: &str,
        generation: u64,
        id: u64,
        direct: Arc<super::direct::DirectIsolate>,
        pending_events: Rc<RefCell<VecDeque<RuntimeEvent>>>,
        notified: Arc<Notify>,
        waker: Waker,
        shutdown: watch::Receiver<()>,
        event_tx: RuntimeEventSender,
    ) -> Self {
        Self(Rc::new(Isolate {
            worker: Arc::<str>::from(worker),
            generation,
            id,
            direct,
            handle: tokio::runtime::Handle::current(),
            pending_events,
            notified,
            waker,
            shutdown,
            event_tx,
            runtime: RefCell::new(None),
            command: Cell::new(None),
            launch_error: Cell::new(None),
            failure: Cell::new(None),
            last_activity: Cell::new(None),
            last_conn_id: Cell::new(0),
            last_local_done_at: Cell::new(None),
            sat_busy_ns: Cell::new(0),
            sat_total_ns: Cell::new(0),
            sat_samples: Cell::new(0),
            sat_switches: Cell::new(0),
            local_saturated: Cell::new(false),
            gc_watch: Cell::new(false),
            awaiting_isolate: Cell::new(false),
        }))
    }

    /// Consumes the saturation flag set when a 12-request local window on this
    /// single-threaded isolate lane exceeded 75% busy duty cycle across multiple
    /// distinct connections.
    #[inline]
    pub(super) fn take_local_saturated(&self) -> bool {
        self.0.local_saturated.replace(false)
    }

    pub(super) fn schedule(self, command: IsolateExecutePayload) {
        assert!(self.0.command.replace(Some(command)).is_none());
        let prev = PENDING_LOCAL.with_borrow_mut(|slot| slot.replace(self));
        debug_assert!(prev.is_none());
    }

    pub(super) fn clear_activity(&self) {
        self.0.last_activity.set(None);
    }

    pub(super) fn defer_gc(&self) {
        self.0.last_activity.set(Some(Instant::now()));
    }

    pub(super) fn gc_wait(&self) -> Duration {
        self.0.last_activity.get().map_or(IDLE_GC_DELAY, |last| {
            IDLE_GC_DELAY.saturating_sub(last.elapsed())
        })
    }

    pub(super) fn can_collect(&self) -> bool {
        self.0
            .last_activity
            .get()
            .is_none_or(|last| last.elapsed() >= IDLE_GC_DELAY)
    }

    pub(super) fn take_isolate_turn(&self) -> bool {
        self.0.awaiting_isolate.take()
    }

    pub(super) fn take_launch_error(&self) -> Option<RuntimeEvent> {
        self.0.launch_error.take()
    }

    pub(super) fn take_failure(&self) -> Option<LocalFailure> {
        self.0.failure.take()
    }
}

#[allow(clippy::large_enum_variant)]
pub(super) enum LocalFailure {
    Reported,
    Deferred(RuntimeEvent),
}

impl Isolate {
    fn report_failure(&self, error: PlatformError) {
        let event = RuntimeEvent::IsolateFailed {
            worker_name: self.worker.as_ref().to_owned(),
            generation: self.generation,
            isolate_id: self.id,
            error,
        };
        let failure = match self.event_tx.try_send(event) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => LocalFailure::Reported,
            Err(mpsc::error::TrySendError::Full(event)) => LocalFailure::Deferred(event),
        };
        self.failure.set(Some(failure));
    }
}

pub(super) struct ParkedRuntime {
    isolate: Option<LocalIsolate>,
    runtime: Option<Box<dd_v8::JsRuntime>>,
}

fn remove_from_idle(target: &LocalIsolate) {
    IDLE.with_borrow_mut(|idle| {
        let remove_key = if let Some(bucket) = idle.get_mut(&target.0.worker) {
            if let Some(pos) = bucket
                .iter()
                .position(|entry| Rc::ptr_eq(&entry.0, &target.0))
            {
                bucket.swap_remove(pos);
            }
            bucket.is_empty()
        } else {
            false
        };
        if remove_key {
            idle.remove(&target.0.worker);
        }
    });
    PENDING_LOCAL.with_borrow_mut(|pending| {
        if pending
            .as_ref()
            .is_some_and(|entry| Rc::ptr_eq(&entry.0, &target.0))
        {
            pending.take();
        }
    });
}

impl ParkedRuntime {
    pub(super) fn new(
        isolate: Option<&LocalIsolate>,
        runtime: Box<dd_v8::JsRuntime>,
        gc_watch: bool,
    ) -> Self {
        if let Some(isolate) = isolate.filter(|_| runtime.pending_io_count() == 0) {
            isolate.0.gc_watch.set(gc_watch);
            isolate.0.awaiting_isolate.set(false);
            assert!(isolate.0.runtime.replace(Some(runtime)).is_none());
            IDLE.with_borrow_mut(|idle| {
                let bucket = idle
                    .entry(Arc::clone(&isolate.0.worker))
                    .or_insert_with(|| Vec::with_capacity(1));
                debug_assert!(!bucket.iter().any(|entry| Rc::ptr_eq(&entry.0, &isolate.0)));
                bucket.push(isolate.clone());
            });
            Self {
                isolate: Some(isolate.clone()),
                runtime: None,
            }
        } else {
            Self {
                isolate: None,
                runtime: Some(runtime),
            }
        }
    }

    pub(super) fn unpark(mut self) -> Box<dd_v8::JsRuntime> {
        if let Some(isolate) = self.isolate.take() {
            remove_from_idle(&isolate);
            isolate.0.runtime.take().expect("parked runtime")
        } else {
            self.runtime.take().expect("isolate runtime")
        }
    }
}

impl Drop for ParkedRuntime {
    fn drop(&mut self) {
        if let Some(isolate) = self.isolate.take() {
            remove_from_idle(&isolate);
            isolate.0.runtime.take();
        }
    }
}

pub(super) fn available(worker: &str, generation: u64, id: u64) -> Option<LocalIsolate> {
    if !HTTP_POLL.get() || PENDING_LOCAL.with_borrow(Option::is_some) {
        return None;
    }
    IDLE.with_borrow(|idle| {
        idle.get(worker)?.iter().find_map(|isolate| {
            let inner = &isolate.0;
            (inner.generation == generation
                && inner.id == id
                && !inner.awaiting_isolate.get()
                && inner.runtime.borrow().is_some()
                && inner.pending_events.borrow().is_empty())
            .then(|| isolate.clone())
        })
    })
}

pub(super) fn available_direct(
    worker: &str,
    generation: u64,
) -> Option<(LocalIsolate, Arc<super::direct::DirectIsolate>)> {
    if !HTTP_POLL.get() || PENDING_LOCAL.with_borrow(Option::is_some) {
        return None;
    }
    IDLE.with_borrow(|idle| {
        for isolate in idle.get(worker)? {
            let inner = &isolate.0;
            if inner.generation == generation
                && !inner.awaiting_isolate.get()
                && inner.runtime.borrow().is_some()
                && inner.pending_events.borrow().is_empty()
            {
                return Some((isolate.clone(), Arc::clone(&inner.direct)));
            }
        }
        None
    })
}

const MAX_LOCAL_SERVICE_DEPTH: u8 = 4;
const MAX_LOCAL_SERVICE_HOPS: u8 = 8;

/// Enables deferred top-level same-thread execution of JS-to-JS service-binding
/// calls while the caller is executing inside `scriptw`'s guarded fiber stack.
/// Dropping the guard restores the outer allowance and drains any queued
/// sibling calls top-level (outside `scriptw`'s fiber, avoiding reentrant OS
/// thread spawns).
pub(super) struct LocalServiceScope {
    prev_allow: bool,
    finished: bool,
}

impl LocalServiceScope {
    pub(super) fn enter() -> Self {
        let prev_allow = ALLOW_LOCAL_SERVICE.replace(true);
        Self {
            prev_allow,
            finished: false,
        }
    }

    /// Restores the outer allowance and drains any locally queued sibling
    /// service-binding calls top-level. Returns `true` if at least one sibling
    /// service call was executed.
    pub(super) fn finish_and_drain(mut self) -> bool {
        self.finished = true;
        ALLOW_LOCAL_SERVICE.set(self.prev_allow);
        drain_pending_local_service()
    }
}

impl Drop for LocalServiceScope {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        ALLOW_LOCAL_SERVICE.set(self.prev_allow);
        let _ = drain_pending_local_service();
    }
}

pub(super) fn available_service_direct(
    worker: &str,
    generation: u64,
) -> Option<(LocalIsolate, Arc<super::direct::DirectIsolate>)> {
    if !ALLOW_LOCAL_SERVICE.get() || LOCAL_SERVICE_DEPTH.get() >= MAX_LOCAL_SERVICE_DEPTH {
        return None;
    }
    IDLE.with_borrow(|idle| {
        for isolate in idle.get(worker)? {
            let inner = &isolate.0;
            if inner.generation == generation
                && !inner.awaiting_isolate.get()
                && inner.runtime.borrow().is_some()
                && inner.pending_events.borrow().is_empty()
            {
                return Some((isolate.clone(), Arc::clone(&inner.direct)));
            }
        }
        None
    })
}

pub(super) fn schedule_service_direct(local_isolate: LocalIsolate, command: IsolateExecutePayload) {
    PENDING_LOCAL_SERVICE.with_borrow_mut(|queue| {
        queue.push_back((local_isolate, command));
    });
}

/// Drains queued same-thread sibling service-binding invocations at top-level
/// (after the caller has exited `scriptw`'s execution stack) so each callee
/// reuses this executor thread's cached fiber stack with zero OS thread spawns
/// and zero cross-thread wakeups.
pub(super) fn drain_pending_local_service() -> bool {
    let mut ran_any = false;
    while let Some((local_isolate, command)) =
        PENDING_LOCAL_SERVICE.with_borrow_mut(VecDeque::pop_front)
    {
        ran_any = true;
        run_service_direct(local_isolate, command);
    }
    ran_any
}

fn forward_deferred_service_command(isolate: &Isolate, command: IsolateExecutePayload) {
    let cmd = IsolateCommand::Execute(Box::new(command));
    match isolate.direct.sender.try_send(cmd) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(cmd)) => {
            let sender = isolate.direct.sender.clone();
            isolate.handle.spawn(async move {
                let _ = sender.send(cmd).await;
            });
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

fn run_service_direct(local_isolate: LocalIsolate, command: IsolateExecutePayload) {
    let isolate = &local_isolate.0;
    if isolate.shutdown.has_changed().unwrap_or(true) {
        // Dropping `command` drops `DirectReplyHandle`, releasing `direct_inflight`
        // and failing the waiting receiver cleanly.
        return;
    }
    if isolate.awaiting_isolate.get() {
        forward_deferred_service_command(isolate, command);
        return;
    }
    let Some(runtime) = isolate.runtime.borrow_mut().take() else {
        forward_deferred_service_command(isolate, command);
        return;
    };
    let prev_depth = LOCAL_SERVICE_DEPTH.get();
    LOCAL_SERVICE_DEPTH.set(prev_depth.saturating_add(1));
    let prev_delivered = DELIVERED.replace(Some(None));
    let _enter = isolate.handle.enter();
    let _executor_busy = super::executor::ExecutorRequestGuard::enter();

    struct ReturnServiceRuntime<'a> {
        isolate: &'a Isolate,
        runtime: Option<Box<dd_v8::JsRuntime>>,
        prev_delivered: Option<Option<Instant>>,
        prev_depth: u8,
        prev_suppress_wake: bool,
    }
    impl Drop for ReturnServiceRuntime<'_> {
        fn drop(&mut self) {
            if let Some(rt) = self.runtime.as_ref() {
                rt.set_suppress_sync_wake(self.prev_suppress_wake);
            }
            assert!(self.isolate.runtime.replace(self.runtime.take()).is_none());
            DELIVERED.set(self.prev_delivered);
            LOCAL_SERVICE_DEPTH.set(self.prev_depth);
            if std::thread::panicking() {
                self.isolate.awaiting_isolate.set(true);
                self.isolate.report_failure(PlatformError::internal(
                    "isolate panicked while driving a local service invocation",
                ));
                self.isolate.notified.notify_one();
            }
        }
    }

    let prev_suppress_wake = runtime.set_suppress_sync_wake(true);
    let mut lease = ReturnServiceRuntime {
        isolate,
        runtime: Some(runtime),
        prev_delivered,
        prev_depth,
        prev_suppress_wake,
    };
    let runtime = lease.runtime.as_mut().expect("parked service runtime");
    let launch_error = {
        let scope = LocalServiceScope::enter();
        let err = super::runtime::launch_isolate_execute(
            runtime,
            &isolate.worker,
            isolate.generation,
            isolate.id,
            command,
        );
        let _ = scope.finish_and_drain();
        err
    };
    let mut delivered_at = DELIVERED.get().flatten();
    let mut pre_pump_result: Option<Result<()>> = None;
    if launch_error.is_none()
        && let Err(error) = crate::ops::drain_deferred_local_service_fetches(runtime)
    {
        pre_pump_result = Some(Err(PlatformError::runtime(error.to_string())));
    }
    let mut svc_hops = 0u8;
    while launch_error.is_none()
        && delivered_at.is_none()
        && pre_pump_result.as_ref().is_none_or(Result::is_ok)
    {
        let scope = LocalServiceScope::enter();
        let pump = pump_event_loop_once(runtime, &isolate.waker);
        let ran_nested = scope.finish_and_drain();
        let drain_res = if pump.is_ok() {
            crate::ops::drain_deferred_local_service_fetches(runtime)
                .map_err(|error| PlatformError::runtime(error.to_string()))
        } else {
            Ok(false)
        };
        delivered_at = DELIVERED.get().flatten();
        let step_result = match (pump, drain_res) {
            (Ok(()), Ok(_)) => Ok(()),
            (Err(err), _) | (_, Err(err)) => Err(err),
        };
        let pump_ok = step_result.is_ok();
        pre_pump_result = Some(step_result);
        if !pump_ok || delivered_at.is_some() || !ran_nested || svc_hops >= MAX_LOCAL_SERVICE_HOPS {
            break;
        }
        svc_hops += 1;
    }
    let completed = delivered_at.is_some();

    let must_notify = if let Some(error) = launch_error {
        isolate.launch_error.set(Some(error));
        true
    } else if let Some(pump) = pre_pump_result {
        match pump {
            Ok(()) if completed => {
                !isolate.gc_watch.get()
                    || runtime.pending_io_count() != 0
                    || !isolate.pending_events.borrow().is_empty()
            }
            Ok(()) => true,
            Err(error) => {
                isolate.report_failure(error);
                true
            }
        }
    } else if completed {
        let pump = if runtime.try_skip_idle_checkpoint(&isolate.waker) {
            Ok(())
        } else {
            pump_event_loop_once(runtime, &isolate.waker)
        };
        match pump {
            Ok(()) => {
                !isolate.gc_watch.get()
                    || runtime.pending_io_count() != 0
                    || !isolate.pending_events.borrow().is_empty()
            }
            Err(error) => {
                isolate.report_failure(error);
                true
            }
        }
    } else {
        true
    };

    let done_at = delivered_at.unwrap_or_else(Instant::now);
    isolate.last_activity.set(Some(done_at));
    isolate.awaiting_isolate.set(must_notify);
    drop(lease);

    if must_notify {
        isolate.notified.notify_one();
    }
}

/// The manager validates the active request and completion token before this call.
/// While running locally there is only one matching terminal receipt on this thread.
pub(super) fn mark_delivered(finished_at: Instant) {
    if DELIVERED.get().is_some() {
        DELIVERED.set(Some(Some(finished_at)));
    }
}

enum LocalTurn {
    NoReply,
    Complete,
    Retiring(WorkerRetirement),
}

fn run_pending() -> LocalTurn {
    let Some(isolate) = PENDING_LOCAL.with_borrow_mut(Option::take) else {
        return LocalTurn::NoReply;
    };
    let isolate = &isolate.0;
    let Some(command) = isolate.command.take() else {
        return LocalTurn::NoReply;
    };
    // The isolate loop checks shutdown before receiving a command. An already stopped
    // generation also must not start a command from this reserved front.
    if isolate.shutdown.has_changed().unwrap_or(true) {
        return LocalTurn::NoReply;
    }
    let _enter = isolate.handle.enter();
    let _executor_busy = super::executor::ExecutorRequestGuard::enter();
    struct ReturnRuntime<'a> {
        isolate: &'a Isolate,
        runtime: Option<Box<dd_v8::JsRuntime>>,
        prev_suppress_wake: bool,
    }
    impl Drop for ReturnRuntime<'_> {
        fn drop(&mut self) {
            if let Some(rt) = self.runtime.as_ref() {
                rt.set_suppress_sync_wake(self.prev_suppress_wake);
            }
            assert!(self.isolate.runtime.replace(self.runtime.take()).is_none());
            DELIVERED.set(None);
            if std::thread::panicking() {
                self.isolate.awaiting_isolate.set(true);
                self.isolate.report_failure(PlatformError::internal(
                    "isolate panicked while driving a local HTTP invocation",
                ));
                self.isolate.notified.notify_one();
            }
        }
    }
    let runtime_box = isolate.runtime.take();
    let prev_suppress_wake = runtime_box
        .as_ref()
        .is_some_and(|rt| rt.set_suppress_sync_wake(true));
    let mut lease = ReturnRuntime {
        isolate,
        runtime: runtime_box,
        prev_suppress_wake,
    };
    let runtime = lease.runtime.as_mut().expect("parked runtime");
    let run_start = Instant::now();
    DELIVERED.set(Some(None));
    let launch_error = {
        let scope = LocalServiceScope::enter();
        let err = super::runtime::launch_isolate_execute(
            runtime,
            &isolate.worker,
            isolate.generation,
            isolate.id,
            command,
        );
        let _ = scope.finish_and_drain();
        err
    };
    let mut delivered_at = DELIVERED.get().flatten();
    let mut pre_pump_result: Option<Result<()>> = None;
    if launch_error.is_none()
        && let Err(error) = crate::ops::drain_deferred_local_service_fetches(runtime)
    {
        pre_pump_result = Some(Err(PlatformError::runtime(error.to_string())));
    }
    let mut svc_hops = 0u8;
    while launch_error.is_none()
        && delivered_at.is_none()
        && pre_pump_result.as_ref().is_none_or(Result::is_ok)
    {
        // Async fetch handlers whose awaited ops resolved synchronously (for
        // example hot KV, Memory, Cache RAM hits, or same-thread co-located
        // service bindings) only need microtask/event-loop turns to deliver
        // their response inline without waking and unparking the isolate task.
        let scope = LocalServiceScope::enter();
        let pump = pump_event_loop_once(runtime, &isolate.waker);
        let ran_service = scope.finish_and_drain();
        let drain_res = if pump.is_ok() {
            crate::ops::drain_deferred_local_service_fetches(runtime)
                .map_err(|error| PlatformError::runtime(error.to_string()))
        } else {
            Ok(false)
        };
        delivered_at = DELIVERED.get().flatten();
        let step_result = match (pump, drain_res) {
            (Ok(()), Ok(_)) => Ok(()),
            (Err(err), _) | (_, Err(err)) => Err(err),
        };
        let pump_ok = step_result.is_ok();
        pre_pump_result = Some(step_result);
        if !pump_ok || delivered_at.is_some() || !ran_service || svc_hops >= MAX_LOCAL_SERVICE_HOPS
        {
            break;
        }
        svc_hops += 1;
    }
    DELIVERED.set(None);
    let completed = delivered_at.is_some();
    let mut turn = if completed {
        LocalTurn::Complete
    } else {
        LocalTurn::NoReply
    };

    let must_notify = if let Some(error) = launch_error {
        isolate.launch_error.set(Some(error));
        true
    } else if let Some(pump) = pre_pump_result {
        match pump {
            Ok(()) if completed => {
                !isolate.gc_watch.get()
                    || runtime.pending_io_count() != 0
                    || !isolate.pending_events.borrow().is_empty()
            }
            Ok(()) => true,
            Err(error) => {
                isolate.report_failure(error);
                turn = LocalTurn::Retiring(WorkerRetirement::new(isolate.shutdown.clone()));
                true
            }
        }
    } else if completed {
        // Synchronous completion can still queue promises, exceptions, and Rust
        // operations. Drive them with the isolate's waker before repolling HTTP.
        let pump = if runtime.try_skip_idle_checkpoint(&isolate.waker) {
            tracing::trace!(target: "dd_quiet_checkpoint", "skipped an idle worker checkpoint");
            Ok(())
        } else {
            pump_event_loop_once(runtime, &isolate.waker)
        };
        match pump {
            Ok(()) => {
                !isolate.gc_watch.get()
                    || runtime.pending_io_count() != 0
                    || !isolate.pending_events.borrow().is_empty()
            }
            Err(error) => {
                // The ready reply already woke HTTP. Its next poll needs to
                // see the scheduler retire the failed isolate, including after
                // a return to the independent executor.
                isolate.report_failure(error);
                turn = LocalTurn::Retiring(WorkerRetirement::new(isolate.shutdown.clone()));
                true
            }
        }
    } else {
        true
    };
    let done_at = delivered_at.unwrap_or_else(Instant::now);
    isolate.last_activity.set(Some(done_at));
    let conn_id = CURRENT_CONN_ID.get();
    if conn_id != 0 {
        let prev_conn = isolate.last_conn_id.replace(conn_id);
        let prev_done = isolate.last_local_done_at.replace(Some(done_at));
        if let Some(prev_done) = prev_done {
            let gap_ns = run_start
                .saturating_duration_since(prev_done)
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64;
            if gap_ns > 10_000_000 {
                isolate.sat_busy_ns.set(0);
                isolate.sat_total_ns.set(0);
                isolate.sat_samples.set(0);
                isolate.sat_switches.set(0);
            } else {
                let busy_ns = done_at
                    .saturating_duration_since(run_start)
                    .as_nanos()
                    .min(u128::from(u64::MAX)) as u64;
                let total_busy = isolate.sat_busy_ns.get().saturating_add(busy_ns);
                let total_window = isolate
                    .sat_total_ns
                    .get()
                    .saturating_add(busy_ns)
                    .saturating_add(gap_ns);
                let samples = isolate.sat_samples.get().saturating_add(1);
                let switches = isolate
                    .sat_switches
                    .get()
                    .saturating_add(u8::from(prev_conn != 0 && prev_conn != conn_id));
                if samples >= 12 {
                    let saturated = switches >= 4
                        && total_busy.saturating_mul(4) >= total_window.saturating_mul(3);
                    if saturated {
                        isolate.local_saturated.set(true);
                    }
                    isolate.sat_busy_ns.set(0);
                    isolate.sat_total_ns.set(0);
                    isolate.sat_samples.set(0);
                    isolate.sat_switches.set(0);
                } else {
                    isolate.sat_busy_ns.set(total_busy);
                    isolate.sat_total_ns.set(total_window);
                    isolate.sat_samples.set(samples);
                    isolate.sat_switches.set(switches);
                }
            }
        }
    }
    isolate.awaiting_isolate.set(must_notify);
    drop(lease);
    if must_notify {
        isolate.notified.notify_one();
    }
    tracing::trace!(target: "dd_direct_admission", completed, must_notify, "executed from the owning HTTP poll");
    turn
}

pub(crate) fn poll_connection(
    conn_id: u64,
    cx: &mut Context<'_>,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>,
    retire: impl FnOnce(WorkerRetirement),
) -> Poll<()> {
    struct Reset(bool, u64, u64);
    impl Drop for Reset {
        fn drop(&mut self) {
            HTTP_POLL.set(self.0);
            CURRENT_CONN_ID.set(self.1);
            CURRENT_LOCAL_POLL_ID.set(self.2);
        }
    }
    let poll_id = NEXT_LOCAL_POLL_ID.get();
    NEXT_LOCAL_POLL_ID.set(poll_id.wrapping_add(1).max(1));
    let _conn_scope = Reset(
        HTTP_POLL.get(),
        CURRENT_CONN_ID.replace(conn_id),
        CURRENT_LOCAL_POLL_ID.replace(poll_id),
    );
    let polled = {
        HTTP_POLL.set(true);
        let res = poll(cx);
        HTTP_POLL.set(_conn_scope.0);
        res
    };
    // Release the driver lock before Store entry. Admission already owns the
    // mailbox front, even if the connection closed during this poll.
    match run_pending() {
        LocalTurn::Complete if polled.is_pending() => poll(cx),
        LocalTurn::Retiring(retirement) if polled.is_pending() => {
            retire(retirement);
            poll(cx)
        }
        _ => polled,
    }
}

#[cfg(test)]
mod local_reply_slot_tests {
    use super::*;

    fn sample_output(status: u16) -> WorkerStreamOutput {
        WorkerStreamOutput {
            status,
            headers: Vec::new(),
            shared_headers: None,
            known_content_type: Some("text/plain;charset=UTF-8"),
            body: WorkerStreamBody::completed_admitted(Bytes::from_static(b"ok"), None),
        }
    }

    #[tokio::test]
    async fn local_reply_slot_reuses_and_handles_drop_and_async_wake() {
        let slot = Arc::new(LocalReplySlot::new());

        // 1. Synchronous delivery + reuse
        let (tx, rx) = slot.try_acquire().expect("acquire 1");
        assert!(
            slot.try_acquire().is_none(),
            "second acquire must fail while active"
        );
        assert!(tx.send_inner(Ok(sample_output(200)), false).is_ok());
        let output = rx.await.expect("ready").expect("ok");
        assert_eq!(output.status, 200);
        assert_eq!(slot.active.load(Ordering::Acquire), 0);

        // 2. Async delivery from another task wakes receiver
        let (tx, rx) = slot.try_acquire().expect("acquire 2");
        let sender = tokio::spawn(async move {
            tokio::task::yield_now().await;
            assert!(tx.send_inner(Ok(sample_output(201)), false).is_ok());
        });
        let output = rx.await.expect("ready async").expect("ok");
        sender.await.unwrap();
        assert_eq!(output.status, 201);
        assert_eq!(slot.active.load(Ordering::Acquire), 0);

        // 3. Dropped sender reports closed channel and releases slot
        let (tx, rx) = slot.try_acquire().expect("acquire 3");
        drop(tx);
        assert!(rx.await.is_err());
        assert_eq!(slot.active.load(Ordering::Acquire), 0);

        // 4. Dropped receiver rejects late send and releases slot
        let (tx, rx) = slot.try_acquire().expect("acquire 4");
        drop(rx);
        assert!(tx.send_inner(Ok(sample_output(204)), false).is_err());
        assert_eq!(slot.active.load(Ordering::Acquire), 0);

        // 5. Slot remains reusable after all edge cases
        let (tx, rx) = slot.try_acquire().expect("acquire 5");
        assert!(tx.send_inner(Ok(sample_output(202)), false).is_ok());
        assert_eq!(rx.await.unwrap().unwrap().status, 202);
    }

    #[test]
    fn local_reply_slot_wakes_migrated_receiver_on_sync_send() {
        use std::sync::atomic::AtomicBool;
        use std::task::{RawWaker, RawWakerVTable};

        fn flag_waker(flag: Arc<AtomicBool>) -> Waker {
            unsafe fn clone(ptr: *const ()) -> RawWaker {
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                let cloned = Arc::clone(&arc);
                std::mem::forget(arc);
                RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
            }
            unsafe fn wake(ptr: *const ()) {
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                arc.store(true, Ordering::SeqCst);
            }
            unsafe fn wake_by_ref(ptr: *const ()) {
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                arc.store(true, Ordering::SeqCst);
                std::mem::forget(arc);
            }
            unsafe fn drop_waker(ptr: *const ()) {
                drop(unsafe { Arc::from_raw(ptr as *const AtomicBool) });
            }
            static VTABLE: RawWakerVTable =
                RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);
            unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(flag) as *const (), &VTABLE)) }
        }

        // Simulate poll_connection #1 acquiring a thread-local slot, releasing
        // the connection lock before run_pending(), and a migrated poll #2
        // registering its waker before poll #1's send_local_sync completes.
        let (tx, mut rx) = acquire_thread_reply_slot().expect("thread slot");
        let StreamReplySender::Local(tx) = tx else {
            unreachable!();
        };
        let StreamReplyReceiver::Local(ref mut rx_local) = rx else {
            unreachable!();
        };

        // Poll #2 on another task/poll_id registers its waker while HTTP_POLL=true.
        let woken = Arc::new(AtomicBool::new(false));
        let waker = flag_waker(Arc::clone(&woken));
        let mut cx = Context::from_waker(&waker);
        CURRENT_LOCAL_POLL_ID.set(200);
        HTTP_POLL.set(true);
        assert!(Pin::new(&mut *rx_local).poll(&mut cx).is_pending());
        HTTP_POLL.set(false);

        // Poll #1 finishes run_pending() with poll_id=100 and send_local_sync:
        // must NOT skip waking poll #2!
        CURRENT_LOCAL_POLL_ID.set(100);
        DELIVERED.set(Some(None));
        assert!(tx.send_inner(Ok(sample_output(200)), true).is_ok());
        DELIVERED.set(None);
        CURRENT_LOCAL_POLL_ID.set(0);

        assert!(
            woken.load(Ordering::SeqCst),
            "migrated poll waker must be woken when poll_id differs"
        );
        let ready = rx
            .try_take_ready()
            .expect("value ready")
            .expect("channel ok")
            .expect("status ok");
        assert_eq!(ready.status, 200);
    }
}
