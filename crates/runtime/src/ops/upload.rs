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

pub(super) fn op_upload_finish(
    state: &mut OpState,
    id: u32,
    keep: bool,
) -> std::result::Result<u32, OpError> {
    let upload = state.try_borrow_mut::<Uploads>().and_then(|t| t.remove(id));
    match upload {
        Some(upload) if keep => state
            .borrow_mut::<HttpPreparedBodies>()
            .try_insert_owned(upload.bytes),
        _ => Ok(0),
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
    Prepared(u32),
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
    let body = match source {
        BodySource::Text(s) => {
            check_size(limit, 0, s.len())?;
            PreparedBody::from_vec(s.into_bytes())
        }
        BodySource::Bytes(bytes) => {
            check_size(limit, 0, bytes.len())?;
            PreparedBody::from_vec(bytes.into_vec())
        }
        BodySource::Blob(id) => {
            let blob = crate::web::get_blob(state, &id)?;
            check_size(limit, 0, blob.len)?;
            PreparedBody {
                bytes: blob.collect()?,
                exact_backing: false,
            }
        }
        BodySource::Prepared(id) => {
            let body = state
                .borrow_mut::<HttpPreparedBodies>()
                .take_prepared(id)
                .ok_or_else(|| OpError::new("Prepared body is unavailable"))?;
            check_size(limit, 0, body.bytes.len())?;
            body
        }
    };
    state.borrow_mut::<HttpPreparedBodies>().insert(body)
}

pub(super) async fn op_upload_response(
    state: Rc<RefCell<OpState>>,
    id: u32,
    limit: usize,
) -> std::result::Result<u32, OpError> {
    let (mut read, mut bodies, limit) = {
        let state = state.borrow();
        let read = ResponseRead::begin(&state, id)
            .ok_or_else(|| OpError::new("Upstream response is unavailable"))?;
        let limit = limit.min(
            state
                .borrow::<RuntimeExecutionLimits>()
                .max_request_body_bytes,
        );
        (read, state.borrow::<HttpPreparedBodies>().clone(), limit)
    };
    let upstream = read.upstream.as_mut().unwrap();
    let collect = async {
        let mut bytes = Vec::new();
        while let Some(chunk) = upstream
            .chunk()
            .await
            .map_err(|e| OpError::new(format!("error reading a host fetch body: {e}")))?
        {
            check_size(limit, bytes.len(), chunk.len())?;
            bytes.extend_from_slice(&chunk);
        }
        bodies.try_insert_owned(bytes)
    };
    tokio::select! {
        biased;
        _ = &mut read.canceled => Err(OpError::new("Host fetch body was canceled")),
        result = collect => result,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum NativeBodySource {
    Blob(String),
    Response(u32),
    Incoming(u32),
}

/// Collects a native stream (`Blob`, upstream `fetch()` response, or incoming
/// request body) directly into `HttpPreparedBodies` without copying bytes
/// through JavaScript. Used by `Cache.put`.
pub(super) async fn op_http_body_from_native(
    state: Rc<RefCell<OpState>>,
    source: NativeBodySource,
) -> std::result::Result<u32, OpError> {
    match source {
        NativeBodySource::Blob(id) => {
            let mut op_state = state.borrow_mut();
            let heap_limit = op_state
                .try_borrow::<RuntimeExecutionLimits>()
                .map_or(0, |limits| limits.max_isolate_heap_bytes);
            let blob = crate::web::get_blob(&mut op_state, &id)?;
            if heap_limit != 0 && blob.len > heap_limit {
                return Err(OpError::range_error("Blob read exceeds isolate heap limit"));
            }
            let bytes = blob.collect()?;
            op_state
                .borrow_mut::<HttpPreparedBodies>()
                .try_insert(bytes)
        }
        NativeBodySource::Response(id) => {
            let (mut read, mut bodies, heap_limit) = {
                let state = state.borrow();
                let read = ResponseRead::begin(&state, id)
                    .ok_or_else(|| OpError::new("Upstream response is unavailable"))?;
                let heap_limit = state
                    .try_borrow::<RuntimeExecutionLimits>()
                    .map_or(0, |limits| limits.max_isolate_heap_bytes);
                (
                    read,
                    state.borrow::<HttpPreparedBodies>().clone(),
                    heap_limit,
                )
            };
            let upstream = read.upstream.as_mut().unwrap();
            let collect =
                async {
                    let mut bytes = Vec::new();
                    while let Some(chunk) = upstream.chunk().await.map_err(|e| {
                        OpError::new(format!("error reading a host fetch body: {e}"))
                    })? {
                        if heap_limit != 0 && chunk.len() > heap_limit.saturating_sub(bytes.len()) {
                            return Err(OpError::range_error(
                                "Response body exceeds isolate heap limit",
                            ));
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    bodies.try_insert_owned(bytes)
                };
            tokio::select! {
                biased;
                _ = &mut read.canceled => Err(OpError::new("Host fetch body was canceled")),
                result = collect => result,
            }
        }
        NativeBodySource::Incoming(id) => {
            let max_bytes = {
                let state = state.borrow();
                state
                    .borrow::<RequestBodyStreams>()
                    .get(id)
                    .map(|stream| stream.max_bytes)
                    .ok_or_else(|| OpError::new("Request stream unavailable"))?
            };
            op_upload_incoming(state, id, max_bytes).await
        }
    }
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
    bodies.try_insert_owned(bytes)
}

pub(super) fn op_http_body_drop(state: &mut OpState, id: u32) {
    state.borrow_mut::<HttpPreparedBodies>().take(id);
}
