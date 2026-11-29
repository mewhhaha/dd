use super::*;

#[derive(Clone, Debug)]
pub enum WorkerSource {
    Inline(Arc<str>),
    Module {
        graph_id: String,
        entrypoint: String,
    },
    /// First-class pure-Wasm worker (no JavaScript / Scriptw runtime).
    Wasm(Arc<[u8]>),
}

impl WorkerSource {
    pub(crate) fn inline(source: String) -> Self {
        Self::Inline(Arc::<str>::from(source))
    }
}

/// Active per-call abort senders for in-flight `env.SERVICE.fetch` async ops,
/// keyed by the caller-assigned `call_id`. Shared via `Rc<RefCell<...>>` so a
/// detached async op across hibernation wake accesses the same table.
#[derive(Clone, Default)]
pub struct ServiceFetchAborts {
    entries: Rc<RefCell<HashMap<u32, oneshot::Sender<()>>>>,
}

impl ServiceFetchAborts {
    pub(crate) fn insert(&self, call_id: u32, cancel: oneshot::Sender<()>) {
        self.entries.borrow_mut().insert(call_id, cancel);
    }

    pub(crate) fn cancel(&self, call_id: u32) {
        if let Some(cancel) = self.entries.borrow_mut().remove(&call_id) {
            let _ = cancel.send(());
        }
    }

    pub(crate) fn remove(&self, call_id: u32) {
        self.entries.borrow_mut().remove(&call_id);
    }
}

pub struct ServiceFetchCancellation {
    reply: oneshot::Receiver<()>,
    parent_canceled: Arc<AtomicBool>,
    parent_notify: Arc<Notify>,
}

impl ServiceFetchCancellation {
    pub(crate) fn new(
        reply: oneshot::Receiver<()>,
        parent_canceled: Arc<AtomicBool>,
        parent_notify: Arc<Notify>,
    ) -> Self {
        Self {
            reply,
            parent_canceled,
            parent_notify,
        }
    }

    pub(crate) fn is_canceled(&mut self) -> bool {
        self.parent_canceled.load(Ordering::Acquire)
            || !matches!(
                self.reply.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            )
    }

    pub(crate) async fn cancelled(mut self) {
        let parent = self.parent_notify.notified();
        tokio::pin!(parent);
        parent.as_mut().enable();
        if self.parent_canceled.load(Ordering::Acquire) {
            return;
        }
        tokio::select! {
            _ = &mut parent => {},
            _ = &mut self.reply => {},
        }
    }
}

#[derive(Serialize)]
pub struct ServiceFetchReply {
    pub status: u16,
    pub headers_handle: u32,
    pub body_handle: u32,
    pub boundary_now_ms: u64,
    pub boundary_perf_ms: f64,
}
