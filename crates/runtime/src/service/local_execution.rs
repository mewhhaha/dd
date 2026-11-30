//! An idle isolate can receive one invocation from its own HTTP executor.

use super::*;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::LazyLock;
use std::task::{Context, Poll, Waker};

static ENABLED: LazyLock<bool> =
    LazyLock::new(|| std::env::var("DD_HTTP_INLINE_DISPATCH").as_deref() == Ok("1"));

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
    runtime: Cell<Option<Box<dd_v8::JsRuntime>>>,
    command: Cell<Option<IsolateCommand>>,
    launch_error: Cell<Option<RuntimeEvent>>,
    event_loop_error: Cell<Option<PlatformError>>,
    last_activity: Cell<Option<Instant>>,
    gc_watch: Cell<bool>,
    awaiting_actor: Cell<bool>,
}

impl LocalIsolate {
    pub(super) fn new(
        worker: &str,
        generation: u64,
        id: u64,
        pending_events: Rc<RefCell<VecDeque<RuntimeEvent>>>,
        notified: Arc<Notify>,
        waker: Waker,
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
                runtime: Cell::new(None),
                command: Cell::new(None),
                launch_error: Cell::new(None),
                event_loop_error: Cell::new(None),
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

    pub(super) fn take_event_loop_error(&self) -> Option<PlatformError> {
        self.0.event_loop_error.take()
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

fn run_pending() -> bool {
    let Some(isolate) = IDLE.with_borrow(Option::clone) else {
        return false;
    };
    let isolate = &isolate.0;
    let Some(command) = isolate.command.take() else {
        return false;
    };
    let _enter = isolate.handle.enter();
    struct ReturnRuntime<'a> {
        isolate: &'a Isolate,
        runtime: Option<Box<dd_v8::JsRuntime>>,
    }
    impl Drop for ReturnRuntime<'_> {
        fn drop(&mut self) {
            self.isolate.runtime.set(self.runtime.take());
            DELIVERED.set(None);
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

    let must_notify = if let Some(error) = launch_error {
        isolate.launch_error.set(Some(error));
        true
    } else if completed {
        // Synchronous completion can still queue promises, exceptions, and Rust
        // operations. Drive them with the isolate's waker before repolling HTTP.
        match pump_event_loop_once(runtime, &isolate.waker) {
            Ok(()) => {
                !isolate.gc_watch.get()
                    || runtime.pending_io_count() != 0
                    || !isolate.pending_events.borrow().is_empty()
            }
            Err(error) => {
                isolate.event_loop_error.set(Some(error));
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
    completed
}

pub(crate) fn poll_connection(
    cx: &mut Context<'_>,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>,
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
    // Store entry occurs after the connection poll has released its driver lock.
    if run_pending() && polled.is_pending() {
        poll(cx)
    } else {
        polled
    }
}
