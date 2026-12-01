//! An idle isolate can receive one invocation from its own HTTP executor.

use super::*;
use crate::worker_http::WorkerRetirement;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::LazyLock;
use std::task::{Context, Poll, Waker};
use tokio::sync::watch;

static ENABLED: LazyLock<bool> =
    LazyLock::new(|| std::env::var("DD_HTTP_INLINE_DISPATCH").as_deref() == Ok("1"));
static QUIET_CHECKPOINT: LazyLock<bool> =
    LazyLock::new(|| std::env::var("DD_HTTP_QUIET_CHECKPOINT").as_deref() == Ok("1"));

pub(super) const IDLE_GC_DELAY: Duration = Duration::from_millis(500);

thread_local! {
    static HTTP_POLL: Cell<bool> = const { Cell::new(false) };
    static IDLE: RefCell<Option<LocalIsolate>> = const { RefCell::new(None) };
    static DELIVERED: Cell<Option<bool>> = const { Cell::new(None) };
}

#[derive(Clone)]
pub(super) struct LocalIsolate(Rc<Isolate>);

struct Isolate {
    worker: String,
    generation: u64,
    id: u64,
    handle: tokio::runtime::Handle,
    pending_events: Rc<RefCell<VecDeque<RuntimeEvent>>>,
    notified: Arc<Notify>,
    waker: Waker,
    shutdown: watch::Receiver<()>,
    event_tx: RuntimeEventSender,
    runtime: RefCell<Option<Box<dd_v8::JsRuntime>>>,
    command: Cell<Option<IsolateCommand>>,
    launch_error: Cell<Option<RuntimeEvent>>,
    request_headers: RefCell<Vec<(String, String)>>,
    failure: Cell<Option<LocalFailure>>,
    last_activity: Cell<Option<Instant>>,
    gc_watch: Cell<bool>,
    awaiting_actor: Cell<bool>,
}

// Only the parked isolate owns this buffer. A connection reclaimed by the
// independent executor acquires fresh storage through the normal path.
pub(crate) fn take_request_header_buffer() -> Option<Vec<(String, String)>> {
    if !HTTP_POLL.get() {
        return None;
    }
    IDLE.with_borrow(|slot| {
        let isolate = slot.as_ref()?;
        Some(isolate.0.request_headers.take())
    })
}

pub(crate) fn recycle_request_header_buffer(mut headers: Vec<(String, String)>) {
    if headers.is_empty() || headers.capacity() > 32 {
        return;
    }
    IDLE.with_borrow(|slot| {
        let Some(isolate) = slot.as_ref() else { return };
        let mut bytes = 0usize;
        for (name, value) in &mut headers {
            bytes = bytes
                .saturating_add(name.capacity())
                .saturating_add(value.capacity());
            name.clear();
            value.clear();
        }
        if bytes <= 4096 {
            isolate.0.request_headers.replace(headers);
        }
    });
}

impl LocalIsolate {
    pub(super) fn new(
        worker: &str,
        generation: u64,
        id: u64,
        pending_events: Rc<RefCell<VecDeque<RuntimeEvent>>>,
        notified: Arc<Notify>,
        waker: Waker,
        shutdown: watch::Receiver<()>,
        event_tx: RuntimeEventSender,
    ) -> Option<Self> {
        (*ENABLED && crate::worker_http::worker_name() == Some(worker)).then(|| {
            Self(Rc::new(Isolate {
                worker: worker.to_string(),
                generation,
                id,
                handle: tokio::runtime::Handle::current(),
                pending_events,
                notified,
                waker,
                shutdown,
                event_tx,
                runtime: RefCell::new(None),
                command: Cell::new(None),
                launch_error: Cell::new(None),
                request_headers: RefCell::new(Vec::new()),
                failure: Cell::new(None),
                last_activity: Cell::new(None),
                gc_watch: Cell::new(false),
                awaiting_actor: Cell::new(false),
            }))
        })
    }

    pub(super) fn schedule(self, command: IsolateCommand) {
        assert!(self.0.command.replace(Some(command)).is_none());
    }

    pub(super) fn clear_activity(&self) {
        self.0.last_activity.set(None);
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

    pub(super) fn take_actor_turn(&self) -> bool {
        self.0.awaiting_actor.take()
    }

    pub(super) fn take_launch_error(&self) -> Option<RuntimeEvent> {
        self.0.launch_error.take()
    }

    pub(super) fn take_failure(&self) -> Option<LocalFailure> {
        self.0.failure.take()
    }
}

pub(super) enum LocalFailure {
    Reported,
    Deferred(RuntimeEvent),
}

impl Isolate {
    fn report_failure(&self, error: PlatformError) {
        let event = RuntimeEvent::IsolateFailed {
            worker_name: self.worker.clone(),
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

impl ParkedRuntime {
    pub(super) fn new(
        isolate: Option<&LocalIsolate>,
        runtime: Box<dd_v8::JsRuntime>,
        gc_watch: bool,
    ) -> Self {
        if let Some(isolate) = isolate.filter(|_| runtime.pending_io_count() == 0) {
            isolate.0.gc_watch.set(gc_watch);
            isolate.0.awaiting_actor.set(false);
            assert!(isolate.0.runtime.replace(Some(runtime)).is_none());
            assert!(IDLE.replace(Some(isolate.clone())).is_none());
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
            IDLE.with(|idle| idle.take());
            isolate.0.runtime.take().expect("parked runtime")
        } else {
            self.runtime.take().expect("isolate runtime")
        }
    }
}

impl Drop for ParkedRuntime {
    fn drop(&mut self) {
        if let Some(isolate) = self.isolate.take() {
            IDLE.with(|idle| idle.take());
            isolate.0.runtime.take();
        }
    }
}

pub(super) fn available(worker: &str, generation: u64, id: u64) -> Option<LocalIsolate> {
    if !*ENABLED || !HTTP_POLL.get() {
        return None;
    }
    IDLE.with_borrow(|slot| {
        slot.as_ref()
            .filter(|isolate| {
                let isolate = &isolate.0;
                isolate.worker == worker
                    && isolate.generation == generation
                    && isolate.id == id
                    && !isolate.awaiting_actor.get()
                    && isolate.runtime.borrow().is_some()
                    && isolate.pending_events.borrow().is_empty()
            })
            .cloned()
    })
}

/// The manager validates the active request and completion token before this call.
/// While running locally there is only one matching terminal receipt on this thread.
pub(super) fn mark_delivered() {
    if *ENABLED && DELIVERED.get().is_some() {
        DELIVERED.set(Some(true));
    }
}

enum LocalTurn {
    NoReply,
    Complete,
    Retiring(WorkerRetirement),
}

fn run_pending() -> LocalTurn {
    let Some(isolate) = IDLE.with_borrow(Option::clone) else {
        return LocalTurn::NoReply;
    };
    let isolate = &isolate.0;
    let Some(command) = isolate.command.take() else {
        return LocalTurn::NoReply;
    };
    // The actor checks shutdown before receiving a command. An already stopped
    // generation also must not start a command from this reserved front.
    if isolate.shutdown.has_changed().unwrap_or(true) {
        return LocalTurn::NoReply;
    }
    let _enter = isolate.handle.enter();
    struct ReturnRuntime<'a> {
        isolate: &'a Isolate,
        runtime: Option<Box<dd_v8::JsRuntime>>,
    }
    impl Drop for ReturnRuntime<'_> {
        fn drop(&mut self) {
            assert!(self.isolate.runtime.replace(self.runtime.take()).is_none());
            DELIVERED.set(None);
            if std::thread::panicking() {
                self.isolate.awaiting_actor.set(true);
                self.isolate.report_failure(PlatformError::internal(
                    "isolate panicked while driving a local HTTP invocation",
                ));
                self.isolate.notified.notify_one();
            }
        }
    }
    let mut lease = ReturnRuntime {
        isolate,
        runtime: isolate.runtime.take(),
    };
    let runtime = lease.runtime.as_mut().expect("parked runtime");
    DELIVERED.set(Some(false));
    let launch_error = super::runtime::launch_isolate_execute(
        runtime,
        &isolate.worker,
        isolate.generation,
        isolate.id,
        command,
    );
    let completed = DELIVERED.take() == Some(true);
    let mut turn = if completed {
        LocalTurn::Complete
    } else {
        LocalTurn::NoReply
    };

    let must_notify = if let Some(error) = launch_error {
        isolate.launch_error.set(Some(error));
        true
    } else if completed {
        // Synchronous completion can still queue promises, exceptions, and Rust
        // operations. Drive them with the isolate's waker before repolling HTTP.
        let pump = if *QUIET_CHECKPOINT && runtime.try_skip_idle_checkpoint(&isolate.waker) {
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
    isolate.last_activity.set(Some(Instant::now()));
    isolate.awaiting_actor.set(must_notify);
    drop(lease);
    if must_notify {
        isolate.notified.notify_one();
    }
    tracing::trace!(target: "dd_direct_admission", completed, must_notify, "executed from the owning HTTP poll");
    turn
}

pub(crate) fn poll_connection(
    cx: &mut Context<'_>,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>,
    retire: impl FnOnce(WorkerRetirement),
) -> Poll<()> {
    if !*ENABLED {
        return poll(cx);
    }
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            HTTP_POLL.set(self.0);
        }
    }
    let polled = {
        let _scope = Reset(HTTP_POLL.replace(true));
        poll(cx)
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
