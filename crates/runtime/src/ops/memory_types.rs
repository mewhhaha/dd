use super::*;

#[derive(Default)]
pub(crate) struct MemoryHandlesTouched(pub(crate) bool);

pub(crate) type MemoryCommandHandles = OwnedHandleTable<MemoryCommandHandle>;

pub(crate) struct MemoryCommandHandle {
    pub(crate) request_context_handle: u32,
    pub(crate) namespace: String,
    pub(crate) memory_key: String,
    pub(crate) idempotency_key: String,
}

impl OwnedHandle for MemoryCommandHandle {
    const NAME: &'static str = "memory command handles";

    fn owner(&self) -> u32 {
        self.request_context_handle
    }
}

/// Values handed to JavaScript as bytes, each request within a byte budget.
pub(crate) type MemoryByteHandles = OwnedHandleTable<MemoryByteHandle>;

pub(crate) struct MemoryByteHandle {
    pub(crate) request_context_handle: u32,
    pub(crate) value: Bytes,
}

impl OwnedHandle for MemoryByteHandle {
    const NAME: &'static str = "memory byte handles";
    const UNIT: &'static str = "bytes";

    fn owner(&self) -> u32 {
        self.request_context_handle
    }

    fn cost(&self) -> usize {
        self.value.len()
    }
}

impl MemoryByteHandles {
    /// Takes the bytes behind `handle`, which must be the request's own.
    pub(crate) fn take(&mut self, request_context_handle: u32, handle: u32) -> Result<Bytes> {
        let entry = self
            .get(handle)
            .ok_or_else(|| PlatformError::bad_request("memory byte handle is invalid"))?;
        if entry.request_context_handle != request_context_handle {
            return Err(PlatformError::bad_request(
                "memory byte handle owner mismatch",
            ));
        }
        let entry = self
            .remove(handle)
            .expect("memory byte handle must exist after owner check");
        Ok(entry.value)
    }
}

pub(crate) enum MemoryReadSnapshot {
    Shared(Arc<crate::memory::MemorySnapshot>),
    Local(Rc<crate::memory::MemorySnapshot>),
}

impl std::ops::Deref for MemoryReadSnapshot {
    type Target = crate::memory::MemorySnapshot;

    #[inline]
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Shared(snapshot) => snapshot,
            Self::Local(snapshot) => snapshot,
        }
    }
}

pub(crate) const FAST_MEMORY_READ_HANDLE: u32 = u32::MAX;

#[derive(Default)]
pub(crate) struct ActiveFastMemoryRead(pub(crate) Option<MemoryReadHandle>);

pub(crate) type MemoryReadHandles = OwnedHandleTable<MemoryReadHandle>;

pub(crate) struct MemoryReadHandle {
    pub(crate) request_context_handle: u32,
    pub(crate) snapshot: MemoryReadSnapshot,
}

const MEMORY_L1_SETS: usize = 512;
const MEMORY_L1_MAX_ENTRY_BYTES: usize = 16 * 1024;

struct MemoryLocalEntry {
    shard: usize,
    epoch: u64,
    binding: Box<str>,
    key: Box<str>,
    snapshot: Rc<crate::memory::MemorySnapshot>,
    limits_valid: bool,
}

/// Per-isolate epoch-validated 2-way set-associative L1 cache for Memory
/// snapshots. Lazily allocated on first hit so workers that do not use Memory
/// pay zero memory overhead.
pub(crate) struct MemoryLocalL1 {
    isolate_slot: usize,
    sets: Option<Box<[[Option<MemoryLocalEntry>; 2]; MEMORY_L1_SETS]>>,
    next_way: u8,
}

impl Default for MemoryLocalL1 {
    fn default() -> Self {
        Self::new(0)
    }
}

impl MemoryLocalL1 {
    pub(crate) fn new(isolate_slot: usize) -> Self {
        Self {
            isolate_slot,
            sets: None,
            next_way: 0,
        }
    }

    #[inline]
    pub(crate) fn isolate_slot(&self) -> usize {
        self.isolate_slot
    }

    #[inline]
    fn set_index(binding: &str, key: &str) -> usize {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for part in [binding.as_bytes(), key.as_bytes()] {
            for &byte in part {
                h ^= u64::from(byte);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            h ^= 0xff;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        ((h ^ (h >> 32)) as usize) & (MEMORY_L1_SETS - 1)
    }

    #[inline]
    pub(crate) fn lookup(
        &self,
        store: &MemoryStore,
        binding: &str,
        key: &str,
    ) -> Option<(Rc<crate::memory::MemorySnapshot>, bool)> {
        let sets = self.sets.as_ref()?;
        let set = &sets[Self::set_index(binding, key)];
        for slot in set.iter().flatten() {
            if slot.binding.as_ref() == binding && slot.key.as_ref() == key {
                if store.snapshot_shard_epoch(slot.shard) == slot.epoch {
                    return Some((Rc::clone(&slot.snapshot), slot.limits_valid));
                }
                return None;
            }
        }
        None
    }

    pub(crate) fn insert(
        &mut self,
        shard: usize,
        epoch: u64,
        binding: &str,
        key: &str,
        snapshot: &crate::memory::MemorySnapshot,
        limits_valid: bool,
    ) -> Option<Rc<crate::memory::MemorySnapshot>> {
        let mut approx_bytes = 64usize;
        for entry in &snapshot.entries {
            approx_bytes = approx_bytes
                .saturating_add(entry.key.len())
                .saturating_add(entry.value.len())
                .saturating_add(entry.encoding.len())
                .saturating_add(32);
            if approx_bytes > MEMORY_L1_MAX_ENTRY_BYTES {
                return None;
            }
        }
        // Detach `Bytes` buffers so reads never touch cross-core refcounts.
        let local_snapshot = Rc::new(crate::memory::MemorySnapshot {
            max_version: snapshot.max_version,
            entries: snapshot
                .entries
                .iter()
                .map(|entry| crate::memory::MemorySnapshotEntry {
                    key: entry.key.clone(),
                    value: Bytes::copy_from_slice(&entry.value),
                    encoding: entry.encoding.clone(),
                    version: entry.version,
                    deleted: entry.deleted,
                })
                .collect(),
        });
        let sets = self
            .sets
            .get_or_insert_with(|| Box::new(std::array::from_fn(|_| [None, None])));
        let set = &mut sets[Self::set_index(binding, key)];
        let new_entry = MemoryLocalEntry {
            shard,
            epoch,
            binding: binding.into(),
            key: key.into(),
            snapshot: Rc::clone(&local_snapshot),
            limits_valid,
        };
        for slot in set.iter_mut() {
            if slot.as_ref().is_none_or(|existing| {
                existing.binding.as_ref() == binding && existing.key.as_ref() == key
            }) {
                *slot = Some(new_entry);
                return Some(local_snapshot);
            }
        }
        let way = usize::from(self.next_way & 1);
        self.next_way = self.next_way.wrapping_add(1);
        set[way] = Some(new_entry);
        Some(local_snapshot)
    }
}

impl OwnedHandle for MemoryReadHandle {
    const RESERVED_HANDLE: u32 = FAST_MEMORY_READ_HANDLE;
    const NAME: &'static str = "memory read handles";

    fn owner(&self) -> u32 {
        self.request_context_handle
    }
}

pub(crate) type MemoryBatchHandles = OwnedHandleTable<MemoryBatchHandle>;

impl OwnedHandle for MemoryBatchHandle {
    const NAME: &'static str = "memory batch handles";

    fn owner(&self) -> u32 {
        self.request_context_handle
    }
}

pub(crate) struct MemoryBatchHandle {
    // An in-flight commit retains entity ownership after request cancellation.
    pub(crate) _lease: Option<Arc<crate::memory::MemoryLease>>,
    pub(crate) callback_guard: Option<storage::memory::EntityCallbackGuard>,
    pub(crate) limits_valid: bool,
    pub(crate) request_context_handle: u32,
    pub(crate) namespace: String,
    pub(crate) memory_key: String,
    pub(crate) owner_epoch: i64,
    pub(crate) command_handle: u32,
    pub(crate) snapshot: Arc<crate::memory::MemorySnapshot>,
    pub(crate) staged_bytes: usize,
    pub(crate) accepted: bool,
    pub(crate) command_result: Option<MemoryBatchCommandResult>,
    pub(crate) mutations: Vec<MemoryBatchMutation>,
    pub(crate) effects: Vec<MemoryOutboxEffectWrite>,
}

pub(crate) struct MemoryBatchCommandResult {
    pub(crate) value: Vec<u8>,
}

pub struct MemorySocketCloseEvent {
    pub reply: oneshot::Sender<Result<()>>,
    pub handle: String,
    pub binding: String,
    pub key: String,
    pub code: u16,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct TimeBoundary {
    pub now_ms: u64,
    pub perf_ms: f64,
}

#[derive(Debug, Serialize)]
pub(crate) struct MemoryReadValue {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) value: Option<dd_v8::ToJsBuffer>,
    pub(crate) encoding: String,
}

impl MemoryReadValue {
    pub(crate) fn from_bytes(bytes: &[u8], encoding: String) -> Self {
        if encoding == "utf8"
            && let Ok(text) = std::str::from_utf8(bytes)
        {
            return Self {
                text: Some(text.to_owned()),
                value: None,
                encoding,
            };
        }
        Self {
            text: None,
            value: Some(bytes.to_vec().into()),
            encoding,
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct MemoryCommandBegin {
    /// The handle the committing batch takes, unless the command already ran.
    pub(crate) handle: u32,
    /// Whether the command already committed, with its stored result behind
    /// `value_handle`.
    pub(crate) hit: bool,
    pub(crate) value_handle: u32,
}
