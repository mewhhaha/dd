//! Assemble replayable request bodies on the host, bounded before each append.
use super::*;

pub(crate) struct Upload {
    owner: u32,
    limit: usize,
    bytes: Vec<u8>,
}
pub(crate) type Uploads = HandleTable<Upload>;

fn check_size(limit: usize, used: usize, len: usize) -> std::result::Result<(), OpError> {
    if len > limit.saturating_sub(used) {
        return Err(OpError::new(format!(
            "request body exceeded max_request_body_bytes ({limit} bytes)"
        )));
    }
    Ok(())
}

pub(super) fn op_upload_begin(state: &mut OpState, owner: u32, limit: usize) -> u32 {
    let limit = limit.min(
        state
            .borrow::<RuntimeExecutionLimits>()
            .max_request_body_bytes,
    );
    if !state.has::<Uploads>() {
        state.put(Uploads::default());
    }
    state.borrow_mut::<Uploads>().insert(Upload {
        owner,
        limit,
        bytes: Vec::new(),
    })
}

pub(super) fn op_upload_append(
    state: &mut OpState,
    id: u32,
    chunk: JsBuffer,
) -> std::result::Result<(), OpError> {
    let upload = state
        .borrow_mut::<Uploads>()
        .get_mut(id)
        .ok_or_else(|| OpError::new("Upload closed"))?;
    check_size(upload.limit, upload.bytes.len(), chunk.len())?;
    if upload.bytes.is_empty() {
        upload.bytes = chunk.into_vec();
    } else {
        upload.bytes.extend_from_slice(&chunk);
    }
    Ok(())
}

pub(super) fn op_upload_finish(state: &mut OpState, id: u32, keep: bool) -> u32 {
    let upload = state.try_borrow_mut::<Uploads>().and_then(|t| t.remove(id));
    match upload {
        Some(upload) if keep => state
            .borrow_mut::<HttpPreparedBodies>()
            .insert(upload.bytes),
        _ => 0,
    }
}

pub(super) fn clear_uploads(state: &mut OpState, owner: u32) {
    if let Some(uploads) = state.try_borrow_mut::<Uploads>() {
        uploads.retain(|u| u.owner != owner);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum BodySource {
    Text(String),
    Blob(String),
    Bytes(JsBuffer),
}

pub(super) fn op_upload_store(
    state: &mut OpState,
    source: BodySource,
    limit: usize,
) -> std::result::Result<u32, OpError> {
    let limit = limit.min(
        state
            .borrow::<RuntimeExecutionLimits>()
            .max_request_body_bytes,
    );
    let bytes: Bytes = match source {
        BodySource::Text(s) => s.into(),
        BodySource::Bytes(b) => b.into_vec().into(),
        BodySource::Blob(id) => {
            let blob = crate::web::get_blob(state, &id)?;
            check_size(limit, 0, blob.len)?;
            blob.collect()?
        }
    };
    check_size(limit, 0, bytes.len())?;
    Ok(state.borrow_mut::<HttpPreparedBodies>().insert(bytes))
}

pub(super) async fn op_upload_incoming(
    state: Rc<RefCell<OpState>>,
    id: u32,
    limit: usize,
) -> std::result::Result<u32, OpError> {
    let (stream, mut bodies) = {
        let state = state.borrow();
        (
            state
                .borrow::<RequestBodyStreams>()
                .get(id)
                .cloned()
                .ok_or_else(|| OpError::new("Request stream unavailable"))?,
            state.borrow::<HttpPreparedBodies>().clone(),
        )
    };
    let limit = limit.min(stream.max_bytes);
    let canceled = stream.canceled_notify.notified();
    tokio::pin!(canceled);
    canceled.as_mut().enable();
    let mut receiver = stream.receiver.lock().await;
    let mut bytes = Vec::new();
    loop {
        if stream.is_canceled() {
            return Err(OpError::new("request body stream canceled"));
        }
        let chunk = tokio::select! {
            biased;
            _ = &mut canceled => return Err(OpError::new("request body stream canceled")),
            chunk = receiver.recv() => chunk,
        };
        let Some(chunk) = chunk else { break };
        let chunk = chunk.map_err(OpError::new)?;
        let previous = stream.bytes_read.fetch_add(chunk.len(), Ordering::SeqCst);
        check_size(limit, previous, chunk.len())?;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bodies.insert(bytes))
}

pub(super) fn op_http_body_drop(state: &mut OpState, id: u32) {
    state.borrow_mut::<HttpPreparedBodies>().take(id);
}
