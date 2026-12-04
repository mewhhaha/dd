//! Worker invocation, response streams and WebSocket operations.

use super::*;

pub struct PendingDirectStream {
    cancel_sender: RuntimeCancellationSender,
    route: Option<PublicWorkerRoute>,
    runtime_request_id: crate::ops::CompactToken,
    ready_rx: super::super::local_execution::StreamReplyReceiver,
    direct_isolate: Option<Arc<super::super::direct::DirectIsolate>>,
    armed: bool,
}

impl std::future::Future for PendingDirectStream {
    type Output = Result<WorkerStreamOutput>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        match std::pin::Pin::new(&mut this.ready_rx).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(())) => {
                this.armed = false;
                std::task::Poll::Ready(Err(PlatformError::internal(
                    "runtime stream channel closed",
                )))
            }
            std::task::Poll::Ready(Ok(Ok(mut output))) => {
                this.armed = false;
                if !output.body.is_completed()
                    && let Some(route) = this.route.take()
                {
                    output.body.attach_cancel_guard(InvokeCancelGuard::new(
                        this.cancel_sender.clone(),
                        route.worker_name().to_string(),
                        this.runtime_request_id.to_string(),
                    ));
                }
                std::task::Poll::Ready(Ok(output))
            }
            std::task::Poll::Ready(Ok(Err(error))) => {
                this.armed = false;
                std::task::Poll::Ready(Err(error))
            }
        }
    }
}

impl Drop for PendingDirectStream {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(direct_isolate) = self.direct_isolate.take() {
            let _ = direct_isolate.sender.try_send(IsolateCommand::Abort {
                runtime_request_id: self.runtime_request_id.to_string(),
            });
            return;
        }
        if let Some(route) = self.route.take() {
            let _ = self.cancel_sender.send(RuntimeCommand::Cancel {
                worker_name: route.worker_name().to_string(),
                runtime_request_id: self.runtime_request_id.to_string(),
            });
        }
    }
}

/// Zero-clone borrowed direct stream future used by the fast HTTP/1 loop where
/// both `&RuntimeService` and `&PublicWorkerRoute` outlive the request await.
pub struct BorrowedDirectStream<'a> {
    cancel_sender: &'a RuntimeCancellationSender,
    route: Option<&'a PublicWorkerRoute>,
    runtime_request_id: crate::ops::CompactToken,
    ready_rx: super::super::local_execution::StreamReplyReceiver,
    direct_isolate: Option<Arc<super::super::direct::DirectIsolate>>,
    armed: bool,
}

impl std::future::Future for BorrowedDirectStream<'_> {
    type Output = Result<WorkerStreamOutput>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        match std::pin::Pin::new(&mut this.ready_rx).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(())) => {
                this.armed = false;
                std::task::Poll::Ready(Err(PlatformError::internal(
                    "runtime stream channel closed",
                )))
            }
            std::task::Poll::Ready(Ok(Ok(mut output))) => {
                this.armed = false;
                if !output.body.is_completed()
                    && let Some(route) = this.route.take()
                {
                    output.body.attach_cancel_guard(InvokeCancelGuard::new(
                        this.cancel_sender.clone(),
                        route.worker_name().to_string(),
                        this.runtime_request_id.to_string(),
                    ));
                }
                std::task::Poll::Ready(Ok(output))
            }
            std::task::Poll::Ready(Ok(Err(error))) => {
                this.armed = false;
                std::task::Poll::Ready(Err(error))
            }
        }
    }
}

impl Drop for BorrowedDirectStream<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(direct_isolate) = self.direct_isolate.take() {
            let _ = direct_isolate.sender.try_send(IsolateCommand::Abort {
                runtime_request_id: self.runtime_request_id.to_string(),
            });
            return;
        }
        if let Some(route) = self.route.take() {
            let _ = self.cancel_sender.send(RuntimeCommand::Cancel {
                worker_name: route.worker_name().to_string(),
                runtime_request_id: self.runtime_request_id.to_string(),
            });
        }
    }
}

impl RuntimeService {
    pub async fn invoke(
        &self,
        worker_name: String,
        request: WorkerInvocation,
    ) -> Result<WorkerOutput> {
        self.invoke_with_request_body(worker_name, request, None)
            .await
    }

    pub async fn invoke_with_request_body(
        &self,
        worker_name: String,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
    ) -> Result<WorkerOutput> {
        self.invoke_target(InvocationTarget::Worker(worker_name), request, request_body)
            .await
    }

    pub async fn invoke_target(
        &self,
        target: InvocationTarget,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
    ) -> Result<WorkerOutput> {
        let worker_name = target.worker_name().to_string();
        let runtime_request_id = next_runtime_token("req");
        let invoke_span = if tracing::enabled!(Level::DEBUG) {
            let span = tracing::debug_span!(
                "runtime.invoke",
                worker.name = %worker_name,
                runtime.request_id = %runtime_request_id,
                request.id = %request.request_id
            );
            set_span_parent_from_traceparent(&span, traceparent_from_headers(&request.headers));
            Some(span)
        } else {
            None
        };
        async move {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.sender
                .send(RuntimeCommand::Invoke {
                    target,
                    runtime_request_id: runtime_request_id.clone(),
                    request,
                    request_body,
                    reply: reply_tx,
                })
                .await
                .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

            let mut cancel_guard =
                InvokeCancelGuard::new(self.cancel_sender.clone(), worker_name, runtime_request_id);
            let reply = reply_rx.await;
            cancel_guard.disarm();
            reply.map_err(|_| PlatformError::internal("runtime invoke channel closed"))?
        }
        .instrument(invoke_span.unwrap_or_else(tracing::Span::none))
        .await
    }

    pub async fn invoke_stream(
        &self,
        worker_name: String,
        request: WorkerInvocation,
    ) -> Result<WorkerStreamOutput> {
        self.invoke_stream_with_request_body(worker_name, request, None)
            .await
    }

    pub async fn invoke_stream_with_request_body(
        &self,
        worker_name: String,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
    ) -> Result<WorkerStreamOutput> {
        let mut output = self
            .invoke_stream_target(InvocationTarget::Worker(worker_name), request, request_body)
            .await?;
        if let Some(content_type) = output.known_content_type.take() {
            output
                .headers
                .push(("content-type".to_owned(), content_type.to_owned()));
        }
        if let Some(shared) = output.shared_headers.take() {
            output.headers.extend(shared.iter().cloned());
        }
        Ok(output)
    }

    /// Synchronously dispatches a bodyless public GET/HEAD invocation onto an
    /// idle direct isolate and returns a flat `PendingDirectStream` future.
    /// Falls back cleanly to `(route, request)` if debug tracing is active or
    /// the direct isolate path cannot accept the request synchronously.
    #[allow(clippy::result_large_err)]
    pub fn try_start_direct_public_stream(
        &self,
        route: PublicWorkerRoute,
        request: WorkerInvocation,
    ) -> std::result::Result<PendingDirectStream, (PublicWorkerRoute, WorkerInvocation)> {
        if tracing::enabled!(Level::DEBUG) {
            return Err((route, request));
        }
        match self
            .sender
            .try_dispatch_direct_public_stream(&route, request)
        {
            Ok((runtime_request_id, ready_rx, direct_isolate)) => Ok(PendingDirectStream {
                cancel_sender: self.cancel_sender.clone(),
                route: Some(route),
                runtime_request_id,
                ready_rx,
                direct_isolate,
                armed: true,
            }),
            Err(request) => Err((route, request)),
        }
    }

    #[allow(clippy::result_large_err)]
    pub fn try_start_direct_public_stream_ref<'a>(
        &'a self,
        route: &'a PublicWorkerRoute,
        request: WorkerInvocation,
    ) -> std::result::Result<BorrowedDirectStream<'a>, WorkerInvocation> {
        if tracing::enabled!(Level::DEBUG) {
            return Err(request);
        }
        match self
            .sender
            .try_dispatch_direct_public_stream(route, request)
        {
            Ok((runtime_request_id, ready_rx, direct_isolate)) => Ok(BorrowedDirectStream {
                cancel_sender: &self.cancel_sender,
                route: Some(route),
                runtime_request_id,
                ready_rx,
                direct_isolate,
                armed: true,
            }),
            Err(request) => Err(request),
        }
    }

    pub async fn invoke_stream_target(
        &self,
        target: InvocationTarget,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
    ) -> Result<WorkerStreamOutput> {
        enum CancelWorker {
            Public(PublicWorkerRoute),
            Owned(String),
        }

        impl CancelWorker {
            fn into_string(self) -> String {
                match self {
                    Self::Public(route) => route.worker_name().to_string(),
                    Self::Owned(name) => name,
                }
            }
        }

        struct PendingStreamCancelGuard<'a> {
            cancel_sender: &'a RuntimeCancellationSender,
            worker: Option<CancelWorker>,
            runtime_request_id: crate::ops::CompactToken,
            armed: bool,
        }

        impl PendingStreamCancelGuard<'_> {
            fn disarm(&mut self) {
                self.armed = false;
            }

            fn into_owned(mut self) -> InvokeCancelGuard {
                self.armed = false;
                let worker_name = self
                    .worker
                    .take()
                    .expect("armed cancel guard has worker")
                    .into_string();
                InvokeCancelGuard::new(
                    self.cancel_sender.clone(),
                    worker_name,
                    self.runtime_request_id.to_string(),
                )
            }
        }

        impl Drop for PendingStreamCancelGuard<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                if let Some(worker) = self.worker.take() {
                    let _ = self.cancel_sender.send(RuntimeCommand::Cancel {
                        worker_name: worker.into_string(),
                        runtime_request_id: self.runtime_request_id.to_string(),
                    });
                }
            }
        }

        let cancel_worker = match &target {
            InvocationTarget::Public(route) => CancelWorker::Public(route.clone()),
            InvocationTarget::Worker(name) => CancelWorker::Owned(name.clone()),
        };
        let runtime_request_id = next_runtime_token_compact("req");
        let stream_span = if tracing::enabled!(Level::DEBUG) {
            let span = tracing::debug_span!(
                "runtime.invoke_stream",
                worker.name = %target.worker_name(),
                runtime.request_id = %runtime_request_id,
                request.id = %request.request_id
            );
            set_span_parent_from_traceparent(&span, traceparent_from_headers(&request.headers));
            Some(span)
        } else {
            None
        };
        let run = async move {
            let (ready_tx, ready_rx) = super::super::local_execution::stream_reply_channel();
            self.sender
                .send(RuntimeCommand::InvokeStream {
                    target,
                    runtime_request_id: runtime_request_id.clone(),
                    request,
                    request_body,
                    ready: ready_tx,
                })
                .await
                .map_err(|_| PlatformError::internal("runtime thread is not available"))?;
            let mut cancel_guard = PendingStreamCancelGuard {
                cancel_sender: &self.cancel_sender,
                worker: Some(cancel_worker),
                runtime_request_id,
                armed: true,
            };

            let ready = ready_rx
                .await
                .map_err(|_| PlatformError::internal("runtime stream channel closed"))?;
            match ready {
                Ok(mut output) => {
                    if output.body.is_completed() {
                        cancel_guard.disarm();
                    } else {
                        output.body.attach_cancel_guard(cancel_guard.into_owned());
                    }
                    Ok(output)
                }
                Err(error) => {
                    cancel_guard.disarm();
                    Err(error)
                }
            }
        };
        if let Some(span) = stream_span {
            run.instrument(span).await
        } else {
            run.await
        }
    }

    pub async fn open_websocket(
        &self,
        worker_name: String,
        request: WorkerInvocation,
        request_body: Option<InvokeRequestBodyReceiver>,
    ) -> Result<WebSocketOpen> {
        let runtime_request_id = next_runtime_token("ws");
        let session_id = Uuid::new_v4().to_string();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RuntimeCommand::OpenWebsocket {
                worker_name: worker_name.clone(),
                runtime_request_id: runtime_request_id.clone(),
                request,
                request_body,
                session_id: session_id.clone(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

        let mut cancel_guard =
            InvokeCancelGuard::new(self.cancel_sender.clone(), worker_name, runtime_request_id);
        let reply = reply_rx.await;
        cancel_guard.disarm();
        let mut opened = reply
            .map_err(|_| PlatformError::internal("runtime open websocket channel closed"))??;
        opened.session_id = session_id;
        Ok(opened)
    }

    pub async fn websocket_send_frame(
        &self,
        worker_name: String,
        session_id: String,
        frame: Vec<u8>,
        is_binary: bool,
    ) -> Result<WebSocketFrameOutput> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RuntimeCommand::SendWebsocketFrame {
                worker_name,
                session_id,
                frame,
                is_binary,
                reply: reply_tx,
            })
            .await
            .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

        reply_rx.await.unwrap_or_else(|_| {
            Err(PlatformError::internal(
                "runtime websocket send channel closed",
            ))
        })
    }

    pub async fn websocket_wait_frame(
        &self,
        worker_name: String,
        session_id: String,
    ) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RuntimeCommand::WaitWebsocketFrame {
                worker_name,
                session_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

        reply_rx.await.unwrap_or_else(|_| {
            Err(PlatformError::internal(
                "runtime websocket wait channel closed",
            ))
        })
    }

    pub async fn websocket_drain_frame(
        &self,
        worker_name: String,
        session_id: String,
    ) -> Result<Option<WebSocketFrameOutput>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RuntimeCommand::DrainWebsocketFrame {
                worker_name,
                session_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

        reply_rx.await.unwrap_or_else(|_| {
            Err(PlatformError::internal(
                "runtime websocket drain channel closed",
            ))
        })
    }

    pub async fn websocket_close(
        &self,
        worker_name: String,
        session_id: String,
        close_code: u16,
        close_reason: String,
    ) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RuntimeCommand::CloseWebsocket {
                worker_name,
                session_id,
                close_code,
                close_reason,
                reply: reply_tx,
            })
            .await
            .map_err(|_| PlatformError::internal("runtime thread is not available"))?;

        reply_rx.await.unwrap_or_else(|_| {
            Err(PlatformError::internal(
                "runtime websocket close channel closed",
            ))
        })
    }
}
