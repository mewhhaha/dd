use super::*;

#[derive(Clone, Debug)]
pub enum WorkerSource {
    Inline(Arc<str>),
    Module {
        graph_id: String,
        entrypoint: String,
    },
    /// Portable precompiled JavaScript worker bundle.
    PrecompiledWorker(Arc<[u8]>),
    /// First-class pure-Wasm worker (no JavaScript / Scriptw runtime).
    Wasm(Arc<[u8]>),
}

impl WorkerSource {
    pub(crate) fn inline(source: String) -> Self {
        Self::Inline(Arc::<str>::from(source))
    }
}

#[derive(Default)]
struct ServiceFetchAbortsInner {
    next_gen: u64,
    entries: HashMap<u32, (u64, oneshot::Sender<()>)>,
}

/// Active per-call abort senders for in-flight `env.SERVICE.fetch` async ops,
/// keyed by the caller-assigned `call_id` with a monotonic generation token so
/// drop guards cannot evict a reused ID. Shared via `Rc<RefCell<...>>` so a
/// detached async op across hibernation wake accesses the same table.
#[derive(Clone, Default)]
pub struct ServiceFetchAborts {
    inner: Rc<RefCell<ServiceFetchAbortsInner>>,
}

impl ServiceFetchAborts {
    pub(crate) fn insert(
        &self,
        call_id: u32,
        cancel: oneshot::Sender<()>,
    ) -> std::result::Result<u64, OpError> {
        let mut inner = self.inner.borrow_mut();
        inner.next_gen = inner.next_gen.wrapping_add(1);
        let generation = inner.next_gen;
        let std::collections::hash_map::Entry::Vacant(entry) = inner.entries.entry(call_id) else {
            return Err(OpError::new("Service call ID already active"));
        };
        entry.insert((generation, cancel));
        Ok(generation)
    }

    pub(crate) fn cancel(&self, call_id: u32) {
        if let Some((_, cancel)) = self.inner.borrow_mut().entries.remove(&call_id) {
            let _ = cancel.send(());
        }
    }

    pub(crate) fn remove_if_generation(&self, call_id: u32, generation: u64) {
        let mut inner = self.inner.borrow_mut();
        if inner
            .entries
            .get(&call_id)
            .is_some_and(|(stored_gen, _)| *stored_gen == generation)
        {
            inner.entries.remove(&call_id);
        }
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        self.inner.borrow().entries.len()
    }
}

pub struct ServiceFetchCancellation {
    reply: Option<oneshot::Receiver<()>>,
    parent_canceled: Arc<AtomicBool>,
    parent_notify: Arc<Notify>,
}

impl ServiceFetchCancellation {
    pub(crate) fn new(
        reply: Option<oneshot::Receiver<()>>,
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
        if self.parent_canceled.load(Ordering::Acquire) {
            return true;
        }
        let Some(reply) = self.reply.as_mut() else {
            return false;
        };
        !matches!(reply.try_recv(), Err(oneshot::error::TryRecvError::Empty))
    }

    pub(crate) async fn cancelled(mut self) {
        let parent = self.parent_notify.notified();
        tokio::pin!(parent);
        parent.as_mut().enable();
        if self.parent_canceled.load(Ordering::Acquire) {
            return;
        }
        match self.reply.as_mut() {
            Some(reply) => {
                tokio::select! {
                    _ = &mut parent => {},
                    _ = reply => {},
                }
            }
            None => {
                parent.await;
            }
        }
    }
}

pub struct ServiceFetchReply {
    pub status: u16,
    pub headers_handle: u32,
    pub known_content_type: u8,
    pub body_handle: u32,
    pub inline_text: Option<String>,
    pub boundary_now_ms: u64,
    pub boundary_perf_ms: f64,
}

impl ServiceFetchReply {
    /// Encodes the reply into a compact flat string avoiding JSON object
    /// serialization and `JSON.parse` on the JS side:
    /// `"{status},{headers_handle},{known_content_type},{body_handle},{boundary_now_ms},{boundary_perf_ms}"`
    /// optionally followed by `"\0{inline_text}"`.
    pub(crate) fn encode_compact(self) -> String {
        use std::fmt::Write;
        let extra = self.inline_text.as_ref().map_or(0, |s| 1 + s.len());
        let mut out = String::with_capacity(64 + extra);
        let _ = write!(
            out,
            "{},{},{},{},{},{}",
            self.status,
            self.headers_handle,
            self.known_content_type,
            self.body_handle,
            self.boundary_now_ms,
            self.boundary_perf_ms,
        );
        if let Some(text) = self.inline_text {
            out.push('\0');
            out.push_str(&text);
        }
        out
    }
}
