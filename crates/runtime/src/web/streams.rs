//! Immutable backing buffers for byte streams, retained through partial BYOB
//! reads so a later default read can return the original view's offset and buffer.
use dd_v8::{JsBuffer, OpError, OpState, ToJsBuffer};
use std::collections::HashMap;

#[derive(Default)]
pub(crate) struct StreamBuffers {
    buffers: HashMap<u32, Vec<u8>>,
    next_id: u32,
    allocated: usize,
}

pub(super) fn op_stream_buffer_push(
    state: &mut OpState,
    id: u32,
    part: JsBuffer,
) -> Result<u32, OpError> {
    let limit = state
        .try_borrow::<crate::ops::RuntimeExecutionLimits>()
        .map_or(0, |limits| limits.max_isolate_heap_bytes);
    if !state.has::<StreamBuffers>() {
        state.put(StreamBuffers::default());
    }
    let store = state.borrow_mut::<StreamBuffers>();
    if limit != 0 && part.len() > limit.saturating_sub(store.allocated) {
        return Err(OpError::range_error(
            "Buffered stream bytes exceed the isolate limit",
        ));
    }
    let len = part.len();
    let id = if id == 0 {
        let id = store
            .next_id
            .checked_add(1)
            .ok_or_else(|| OpError::range_error("Too many stream buffers"))?;
        store.buffers.insert(id, part.into_vec());
        store.next_id = id;
        id
    } else {
        let buffer = store
            .buffers
            .get_mut(&id)
            .ok_or_else(|| OpError::type_error("Unknown stream buffer"))?;
        buffer
            .try_reserve(len)
            .map_err(|_| OpError::range_error("Stream buffer allocation failed"))?;
        buffer.extend_from_slice(&part);
        id
    };
    store.allocated += len;
    Ok(id)
}

pub(super) fn op_stream_buffer_read(
    state: &mut OpState,
    id: u32,
    offset: usize,
    len: usize,
) -> Result<ToJsBuffer, OpError> {
    let buffer = state
        .try_borrow::<StreamBuffers>()
        .and_then(|store| store.buffers.get(&id))
        .ok_or_else(|| OpError::type_error("Unknown stream buffer"))?;
    let slice = buffer
        .get(offset..offset.saturating_add(len))
        .ok_or_else(|| OpError::range_error("Invalid stream buffer range"))?;
    Ok(slice.to_vec().into())
}

pub(super) fn op_stream_buffer_drop(state: &mut OpState, id: u32) {
    if let Some(store) = state.try_borrow_mut::<StreamBuffers>()
        && let Some(bytes) = store.buffers.remove(&id)
    {
        store.allocated -= bytes.len();
    }
}
