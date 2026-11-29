//! Immutable Blob views shared by File, multipart bodies and object URLs.

pub(crate) mod object_url;

use bytes::Bytes;
use dd_v8::{JsBuffer, OpError, OpState, ToJsBuffer};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
enum Backing {
    Bytes(Bytes),
    Children(Arc<Children>),
}

struct Children(Vec<(Blob, usize)>);

// A user can build arbitrarily deep composites. Release uniquely owned
// descendants iteratively, including when the last object URL is revoked.
impl Drop for Children {
    fn drop(&mut self) {
        let mut pending = std::mem::take(&mut self.0);
        while let Some((blob, _)) = pending.pop() {
            if let Backing::Children(children) = blob.backing
                && let Ok(mut children) = Arc::try_unwrap(children)
            {
                pending.append(&mut children.0);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Blob {
    backing: Backing,
    start: usize,
    pub(crate) len: usize,
}

impl Blob {
    pub(super) fn bytes(bytes: Bytes) -> Self {
        Self {
            len: bytes.len(),
            start: 0,
            backing: Backing::Bytes(bytes),
        }
    }

    pub(super) fn compose(parts: Vec<Self>) -> Result<Self, OpError> {
        let mut children = Vec::new();
        let mut len = 0usize;
        for part in parts.into_iter().filter(|p| p.len > 0) {
            len = len
                .checked_add(part.len)
                .filter(|&n| (n as u64) < (1u64 << 53))
                .ok_or_else(|| OpError::range_error("Blob exceeds the representable size"))?;
            children.push((part, len));
        }
        Ok(match children.len() {
            0 => Self::bytes(Bytes::new()),
            1 => children.pop().unwrap().0,
            _ => Self {
                backing: Backing::Children(Arc::new(Children(children))),
                start: 0,
                len,
            },
        })
    }

    fn slice(&self, start: usize, len: usize) -> Result<Self, OpError> {
        if start > self.len || len > self.len - start {
            return Err(OpError::range_error("Invalid blob range"));
        }
        Ok(Self {
            backing: self.backing.clone(),
            start: self.start + start,
            len,
        })
    }

    pub(crate) fn chunk(&self, mut offset: usize) -> Bytes {
        let mut node = self;
        let mut count = self.len - offset;
        loop {
            count = count.min(node.len - offset);
            offset += node.start;
            match &node.backing {
                Backing::Bytes(bytes) => return bytes.slice(offset..offset + count),
                Backing::Children(children) => {
                    let i = children.0.partition_point(|&(_, end)| end <= offset);
                    if i > 0 {
                        offset -= children.0[i - 1].1;
                    }
                    node = &children.0[i].0;
                }
            }
        }
    }

    pub(crate) fn collect(&self) -> Result<Bytes, OpError> {
        if self.len == 0 {
            return Ok(Bytes::new());
        }
        let first = self.chunk(0);
        if first.len() == self.len {
            return Ok(first);
        }
        let mut out = Vec::new();
        out.try_reserve_exact(self.len)
            .map_err(|_| OpError::range_error("Blob allocation failed"))?;
        out.extend_from_slice(&first);
        while out.len() < self.len {
            out.extend_from_slice(&self.chunk(out.len()));
        }
        Ok(out.into())
    }
}

#[derive(Default)]
pub(crate) struct BlobStore {
    blobs: HashMap<String, Blob>,
    urls: HashMap<String, (Blob, String)>,
}

fn store(state: &mut OpState) -> &mut BlobStore {
    if !state.has::<BlobStore>() {
        state.put(BlobStore::default());
    }
    state.borrow_mut::<BlobStore>()
}

pub(crate) fn get_blob(state: &mut OpState, id: &str) -> Result<Blob, OpError> {
    store(state)
        .blobs
        .get(id)
        .cloned()
        .ok_or_else(|| OpError::type_error("Unknown blob reference"))
}

#[derive(Serialize)]
pub(super) struct BlobRef {
    id: String,
    size: usize,
}

pub(super) fn insert(state: &mut OpState, blob: Blob) -> BlobRef {
    let id = Uuid::new_v4().to_string();
    let size = blob.len;
    store(state).blobs.insert(id.clone(), blob);
    BlobRef { id, size }
}

pub(super) fn op_blob_create_part(state: &mut OpState, data: JsBuffer) -> BlobRef {
    insert(state, Blob::bytes(data.into_vec().into()))
}

pub(super) fn op_blob_compose(state: &mut OpState, ids: Vec<String>) -> Result<BlobRef, OpError> {
    let parts = ids
        .iter()
        .map(|id| get_blob(state, id))
        .collect::<Result<_, _>>()?;
    Ok(insert(state, Blob::compose(parts)?))
}

#[derive(Deserialize)]
pub(super) struct BlobRange {
    id: String,
    start: usize,
    len: usize,
}

pub(super) fn op_blob_slice(state: &mut OpState, view: BlobRange) -> Result<BlobRef, OpError> {
    let blob = get_blob(state, &view.id)?.slice(view.start, view.len)?;
    Ok(insert(state, blob))
}

pub(super) fn op_blob_read_range(
    state: &mut OpState,
    view: BlobRange,
) -> Result<ToJsBuffer, OpError> {
    let blob = get_blob(state, &view.id)?.slice(view.start, view.len)?;
    let limit = state
        .try_borrow::<crate::ops::RuntimeExecutionLimits>()
        .map_or(0, |limits| limits.max_isolate_heap_bytes);
    if limit != 0 && blob.len > limit {
        return Err(OpError::range_error("Blob read exceeds isolate heap limit"));
    }
    Ok(Vec::from(blob.collect()?).into())
}

pub(super) fn op_blob_remove_part(state: &mut OpState, id: String) {
    store(state).blobs.remove(&id);
}

pub(super) fn op_blob_take_http_body(state: &mut OpState, handle: u32) -> Result<BlobRef, OpError> {
    let bytes = state
        .borrow_mut::<crate::ops::HttpPreparedBodies>()
        .take(handle)
        .ok_or_else(|| OpError::type_error("Unknown request body"))?;
    Ok(insert(state, Blob::bytes(bytes)))
}
