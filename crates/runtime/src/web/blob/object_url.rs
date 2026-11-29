//! Object URLs retain a Blob view independently of the originating wrapper.
use super::{BlobRange, get_blob, insert, op_blob_read_range, store};
use dd_v8::{OpError, OpState, ToJsBuffer};
use serde::Serialize;
use uuid::Uuid;

pub(crate) fn op_blob_create_object_url(
    state: &mut OpState,
    id: String,
    mime: String,
) -> Result<String, OpError> {
    let blob = get_blob(state, &id)?;
    let url = format!("blob:null/{}", Uuid::new_v4());
    store(state).urls.insert(url.clone(), (blob, mime));
    Ok(url)
}

pub(crate) fn op_blob_revoke_object_url(state: &mut OpState, url: String) {
    store(state).urls.remove(&url);
}

#[derive(Serialize)]
pub(crate) struct BlobReference {
    id: String,
    size: usize,
    mime: String,
}

pub(crate) fn op_blob_resolve_object_url(
    state: &mut OpState,
    url: String,
) -> Option<BlobReference> {
    let (blob, mime) = store(state).urls.get(url.split('#').next()?)?.clone();
    let reference = insert(state, blob);
    Some(BlobReference {
        id: reference.id,
        size: reference.size,
        mime,
    })
}

pub(crate) fn op_blob_read_reference(
    state: &mut OpState,
    id: String,
    start: usize,
    len: usize,
) -> Result<ToJsBuffer, OpError> {
    if len > 65536 {
        return Err(OpError::range_error("Invalid blob read"));
    }
    op_blob_read_range(state, BlobRange { id, start, len })
}

// Fetch accepts one inclusive byte range and rejects an unsatisfiable one.
pub(crate) fn op_blob_byte_range(
    _state: &mut OpState,
    header: String,
    size: usize,
) -> Result<(usize, usize), OpError> {
    let invalid = || OpError::type_error("Invalid blob byte range");
    let (unit, range) = header.split_once('=').ok_or_else(invalid)?;
    if unit.trim_end_matches([' ', '\t']) != "bytes" || size == 0 {
        return Err(invalid());
    }
    let (first, last) = range.split_once('-').ok_or_else(invalid)?;
    let first = first.trim_matches([' ', '\t']);
    let last = last.trim_matches([' ', '\t']);
    let number = |s: &str| -> Result<usize, OpError> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        Ok(s.parse().unwrap_or(usize::MAX))
    };
    let (start, end) = if first.is_empty() {
        (size.saturating_sub(number(last)?), size - 1)
    } else {
        (
            number(first)?,
            if last.is_empty() {
                size - 1
            } else {
                number(last)?.min(size - 1)
            },
        )
    };
    if start > end {
        return Err(invalid());
    }
    Ok((start, end + 1))
}
