//! Runtime commands and events.

use super::*;

#[derive(Clone)]
pub(crate) struct RuntimeFastCommandSender(pub RuntimeCommandSender);

// Keep the internal invocation inline to avoid a heap allocation per dispatch.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RuntimeCommand {
    Admitted {
        command: Box<RuntimeCommand>,
        admission: QueueAdmission,
    },
    InvokeInternal(EnqueueInvokeRequest),
    CheckDeployment {
        worker_name: String,
        temporary: bool,
        reply: oneshot::Sender<Result<()>>,
    },
    Deploy {
        prepared: Arc<PreparedWorkerDeployment>,
        deployment_id: String,
        expires_at_ms: Option<i64>,
        stage_attempt: Option<Uuid>,
        reply: oneshot::Sender<Result<String>>,
    },
    StageDeployment {
        prepared: Arc<PreparedWorkerDeployment>,
        deployment_id: String,
        attempt: Uuid,
        reply: oneshot::Sender<Result<bool>>,
    },
    DiscardStagedDeployment {
        worker_name: String,
        attempt: Uuid,
    },
    Undeploy {
        worker_name: String,
        reply: oneshot::Sender<Result<()>>,
    },
    Invoke {
        target: InvocationTarget,
        runtime_request_id: String,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
        reply: oneshot::Sender<Result<WorkerOutput>>,
    },
    InvokeStream {
        target: InvocationTarget,
        runtime_request_id: crate::ops::CompactToken,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
        ready: super::super::local_execution::StreamReplySender,
    },
    ServiceBindingFetchStart {
        owner_worker: String,
        owner_generation: u64,
        binding: String,
        target_worker: String,
        request: WorkerInvocation,
        cancellation: crate::ops::ServiceFetchCancellation,
        reply: oneshot::Sender<Result<WorkerOutput>>,
    },
    Cancel {
        worker_name: String,
        runtime_request_id: String,
    },
    ScaleUpHint {
        worker_name: String,
        generation: u64,
    },
    PairCoLocatedCallee {
        worker_name: String,
    },
    CapacityAvailable {
        worker_name: String,
    },
    ReclaimIdle {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        requester_worker: String,
        requester_generation: u64,
    },
    Stats {
        worker_name: String,
        reply: oneshot::Sender<Option<WorkerStats>>,
    },
    DebugDump {
        worker_name: String,
        reply: oneshot::Sender<Option<WorkerDebugDump>>,
    },
    Shutdown {
        reply: oneshot::Sender<Result<()>>,
    },
    #[cfg(test)]
    ForceFailIsolate {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        reply: oneshot::Sender<bool>,
    },
    OpenWebsocket {
        worker_name: String,
        runtime_request_id: String,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
        session_id: String,
        reply: oneshot::Sender<Result<WebSocketOpen>>,
    },
    SendWebsocketFrame {
        worker_name: String,
        session_id: String,
        frame: Vec<u8>,
        is_binary: bool,
        reply: oneshot::Sender<Result<WebSocketFrameOutput>>,
    },
    WaitWebsocketFrame {
        worker_name: String,
        session_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    DrainWebsocketFrame {
        worker_name: String,
        session_id: String,
        reply: oneshot::Sender<Result<Option<WebSocketFrameOutput>>>,
    },
    CloseWebsocket {
        worker_name: String,
        session_id: String,
        close_code: u16,
        close_reason: String,
        reply: oneshot::Sender<Result<()>>,
    },
}
pub(in crate::service) enum RuntimeEvent {
    RequestFinished {
        worker_name: Arc<str>,
        generation: u64,
        isolate_id: u64,
        request_id: crate::ops::CompactToken,
        completion_token: crate::ops::CompactToken,
        finished_at: Instant,
        wait_until_count: usize,
        completed_stream_body: Option<Bytes>,
        body_permit: Option<crate::ops::ResponseBytePermit>,
        known_content_type: Option<&'static str>,
        result: Result<WorkerOutput>,
    },
    DirectStreamStart {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        request_id: crate::ops::CompactToken,
        completion_token: crate::ops::CompactToken,
        dispatched_at: Instant,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
        ready: super::super::local_execution::StreamReplySender,
        transfer: super::super::direct::DirectInflightTransfer,
    },
    WaitUntilFinished {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        request_id: String,
        completion_token: String,
    },
    ResponseStart {
        worker_name: String,
        request_id: String,
        completion_token: String,
        status: u16,
        headers: Vec<(String, String)>,
        first_chunk: Option<Bytes>,
    },
    ResponseChunk {
        worker_name: String,
        request_id: String,
        completion_token: String,
        chunk: Bytes,
        reply: oneshot::Sender<Result<()>>,
    },
    CacheRevalidate {
        worker_name: String,
        generation: u64,
        payload: CacheRevalidatePayload,
    },
    MemorySocketClose(crate::ops::MemorySocketCloseEvent),
    IsolateReady {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
    },
    IsolateHibernated {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        bytes: usize,
    },
    IsolateWoken {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
    },
    IsolateFailed {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
        error: PlatformError,
    },
    IsolateExited {
        worker_name: String,
        generation: u64,
        isolate_id: u64,
    },
    MemoryOutboxDelivery {
        shard_index: usize,
        claims: Vec<MemoryOutboxClaim>,
        saturated: bool,
        reply: oneshot::Sender<Vec<MemoryOutboxDeliveryOutcome>>,
    },
    MemoryOutboxAckFailed {
        shard_index: usize,
    },
    MemoryOutboxWorkerStats {
        pending_shards: usize,
        in_flight_shards: usize,
        parallelism_limit: usize,
        parallelism_peak: usize,
        duplicate_schedule_coalesced_count: u64,
        task_failure_count: u64,
        shard_requeue_count: u64,
    },
}
