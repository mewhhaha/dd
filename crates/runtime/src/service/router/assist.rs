use super::*;
use std::future::poll_fn;
use std::task::Poll;

pub(super) struct SchedulerState {
    pub(super) manager: WorkerManager,
    pub(super) offered: bool,
    pub(super) receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) internal_receiver: mpsc::Receiver<RuntimeCommand>,
    pub(super) cancellation_receiver: mpsc::UnboundedReceiver<RuntimeCommand>,
    pub(super) event_rx: RuntimeEventReceiver,
    pub(super) published_idle: Option<Option<(Instant, String, u64, u64)>>,
}

impl SchedulerState {
    pub(super) fn publish_idle(&mut self, worker: &str) {
        let candidate = self.manager.oldest_idle_isolate();
        if self.published_idle.as_ref() != Some(&candidate) {
            self.manager
                .admission
                .publish_idle_isolate(worker, candidate.clone());
            self.published_idle = Some(candidate);
        }
    }

    fn eligible(&self, worker: &str) -> bool {
        if !self.receiver.is_empty()
            || !self.internal_receiver.is_empty()
            || !self.cancellation_receiver.is_empty()
            || !self.event_rx.is_empty()
            || self.manager.staged_deployment.is_some()
            || self.manager.runtime_batch_depth != 0
        {
            return false;
        }
        let Some(entry) = self.manager.workers.get(worker) else {
            return false;
        };
        let Some(pool) = entry.pools.get(&entry.current_generation) else {
            return false;
        };
        let [isolate] = pool.isolates.as_slice() else {
            return false;
        };
        entry.pools.len() == 1
            && pool.queue.is_empty()
            && pool.retired_at.is_none()
            && pool.expires_at_ms.is_none()
            && !matches!(pool.source, crate::ops::WorkerSource::Wasm(_))
            && isolate.startup.is_ready()
            && !isolate.hibernated
            && !isolate.internal_rescue
            && isolate.inflight_count == 0
            && isolate.active_websocket_sessions == 0
            && isolate.pending_replies.is_empty()
            && isolate.pending_wait_until.is_empty()
    }
}

pub(super) enum Turn {
    Command(RuntimeCommand),
    Event(RuntimeEvent),
    WasmDeadline,
    Capacity,
    Reclaim,
    Tick,
    Stop,
}

pub(super) enum Mailbox {
    Request,
    Internal,
    Cancellation,
    Event,
}

// A parked scheduler lends its *only* manager and mailboxes. No state about a
// request, route generation or a completion ever has to be reconciled later.
#[derive(Default)]
pub(super) struct IdleScheduler {
    state: StdMutex<Option<Box<SchedulerState>>>,
}

impl IdleScheduler {
    pub(super) fn park(&self, mut state: Box<SchedulerState>) -> Parked<'_> {
        let mut slot = self.state.lock().expect("scheduler lock poisoned");
        state.offered = true;
        assert!(slot.replace(state).is_none());
        Parked(self)
    }

    pub(super) fn try_dispatch(
        &self,
        command: RuntimeCommand,
        event_tx: &RuntimeEventSender,
    ) -> std::result::Result<(), RuntimeCommand> {
        let RuntimeCommand::Admitted {
            command: request, ..
        } = &command
        else {
            return Err(command);
        };
        let RuntimeCommand::InvokeStream {
            worker_name,
            request: http,
            request_body: None,
            ..
        } = request.as_ref()
        else {
            return Err(command);
        };
        if !matches!(http.method.as_str(), "GET" | "HEAD") || !http.body.is_empty() {
            return Err(command);
        }
        let Ok(mut slot) = self.state.try_lock() else {
            return Err(command);
        };
        let Some(worker) = slot.as_mut() else {
            return Err(command);
        };
        if !worker.offered || !worker.eligible(worker_name) {
            return Err(command);
        }
        worker.offered = false;
        let worker_name = worker_name.clone();
        let RuntimeCommand::Admitted { command, admission } = command else {
            unreachable!()
        };
        let RuntimeCommand::InvokeStream {
            worker_name: name,
            runtime_request_id,
            request,
            request_body,
            ready,
        } = *command
        else {
            unreachable!()
        };
        worker.manager.enqueue_stream_request(
            Some(admission),
            name,
            runtime_request_id,
            request,
            request_body,
            ready,
            event_tx,
        );
        worker.publish_idle(&worker_name);
        if tracing::enabled!(tracing::Level::TRACE) {
            tracing::trace!(target: "dd_scheduler_assist", worker_name, "caller dispatched admitted stream");
        }
        Ok(())
    }
}

pub(super) struct Parked<'a>(&'a IdleScheduler);
impl Parked<'_> {
    pub(super) fn take(&self) -> Box<SchedulerState> {
        self.0
            .state
            .lock()
            .expect("scheduler lock poisoned")
            .take()
            .expect("parked scheduler")
    }

    pub(super) async fn recv(&self, which: Mailbox) -> Option<(Turn, Box<SchedulerState>)> {
        poll_fn(|cx| {
            let mut slot = self.0.state.lock().expect("scheduler lock poisoned");
            let state = slot.as_mut().expect("parked scheduler");
            let polled = match which {
                Mailbox::Request => state.receiver.poll_recv(cx).map(|c| c.map(Turn::Command)),
                Mailbox::Internal => state
                    .internal_receiver
                    .poll_recv(cx)
                    .map(|c| c.map(Turn::Command)),
                Mailbox::Cancellation => state
                    .cancellation_receiver
                    .poll_recv(cx)
                    .map(|c| c.map(Turn::Command)),
                Mailbox::Event => state.event_rx.poll_recv(cx).map(|e| e.map(Turn::Event)),
            };
            match polled {
                Poll::Ready(Some(turn)) => {
                    Poll::Ready(Some((turn, slot.take().expect("parked scheduler"))))
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        // An aborted scheduler future must release the parked manager and route references.
        let state = self.0.state.lock().expect("scheduler lock poisoned").take();
        drop(state);
    }
}
