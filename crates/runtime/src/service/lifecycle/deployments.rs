//! Worker deployment and source registration.

use super::*;

impl WorkerManager {
    pub(crate) fn deploy(
        &mut self,
        prepared: &PreparedWorkerDeployment,
        deployment_id: String,
        expires_at_ms: Option<i64>,
        stage_attempt: Option<Uuid>,
    ) -> Result<String> {
        if let Some(attempt) = stage_attempt {
            let candidate = self
                .staged_deployment
                .as_ref()
                .filter(|candidate| {
                    candidate.attempt == attempt
                        && candidate.pool.deployment_id == deployment_id
                        && candidate.ready.is_none()
                        && !candidate.activate.is_closed()
                })
                .ok_or_else(|| {
                    PlatformError::runtime("staged deployment isolate is unavailable")
                })?;
            debug_assert!(candidate.pool.isolates[0].startup.is_ready());
            let StagedDeployment {
                mut pool, activate, ..
            } = self
                .staged_deployment
                .take()
                .expect("checked staged deployment");
            pool.expires_at_ms = expires_at_ms;
            pool.isolates[0].last_used_at = Instant::now();
            let id = self.publish_deployment(pool);
            let _ = activate.send(());
            return Ok(id);
        }
        let pool = self.build_deployment(prepared, deployment_id, expires_at_ms)?;
        Ok(self.publish_deployment(pool))
    }

    pub(crate) fn stage_deployment(
        &mut self,
        prepared: &PreparedWorkerDeployment,
        deployment_id: String,
        attempt: Uuid,
        reply: oneshot::Sender<Result<bool>>,
        event_tx: &RuntimeEventSender,
    ) {
        if reply.is_closed() {
            return;
        }
        if self.staged_deployment.is_some() {
            let _ = reply.send(Err(PlatformError::conflict(
                "another deployment is staging",
            )));
            return;
        }
        // Start-on-request debuggers must be attachable after deployment returns.
        if self
            .inspector
            .as_ref()
            .is_some_and(InspectorRegistry::wait_for_debugger)
        {
            let _ = reply.send(Ok(false));
            return;
        }
        let Some(admission) = self
            .admission
            .reserve_isolate(&self.config, IsolateSpawnPolicy::WithinGlobalBudget)
        else {
            let _ = reply.send(Ok(false));
            return;
        };
        let mut pool = match self.build_deployment(prepared, deployment_id, None) {
            Ok(staged) => staged,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        let (activate, activated) = oneshot::channel();
        let isolate_id = self.next_isolate_id;
        self.next_isolate_id += 1;
        let isolate = match self.launch_isolate(
            &pool,
            isolate_id,
            admission,
            event_tx.clone(),
            Some(activated),
        ) {
            Ok(isolate) => isolate,
            Err(error) => {
                release_worker_source_modules(&self.module_registry, &pool.source);
                let _ = reply.send(Err(error));
                return;
            }
        };
        pool.stats.spawn_count += 1;
        pool.push_isolate(isolate);
        self.staged_deployment = Some(StagedDeployment {
            attempt,
            pool,
            activate,
            ready: Some(reply),
        });
    }

    pub(crate) fn discard_staged_deployment(&mut self, attempt: Uuid) {
        if self
            .staged_deployment
            .as_ref()
            .is_some_and(|candidate| candidate.attempt == attempt)
        {
            self.abort_staged_deployment(PlatformError::runtime("staged deployment discarded"));
        }
    }

    pub(crate) fn abort_staged_deployment(&mut self, error: PlatformError) {
        if let Some(mut candidate) = self.staged_deployment.take() {
            let pool = &mut candidate.pool;
            let isolate = pool.isolates.pop().expect("staged isolate");
            isolate.request_shutdown();
            self.track_exiting_isolate_slot(
                &pool.worker_name,
                pool.generation,
                isolate.id,
                isolate.startup,
            );
            release_worker_source_modules(&self.module_registry, &pool.source);
            if let Some(ready) = candidate.ready {
                let _ = ready.send(Err(error));
            }
        }
    }

    fn build_deployment(
        &mut self,
        prepared: &PreparedWorkerDeployment,
        deployment_id: String,
        expires_at_ms: Option<i64>,
    ) -> Result<WorkerPool> {
        let PreparedWorkerDeployment {
            worker_name,
            source,
            config,
            server_modules,
            compiled_assets,
            bindings,
            ..
        } = prepared;
        let worker_source = deployed_worker_source(&self.module_registry, source, server_modules)?;
        let (snapshot, snapshot_preloaded) = (self.bootstrap_snapshot, false);
        let generation = self.next_generation;
        self.next_generation += 1;
        let service_bindings = bindings
            .service
            .iter()
            .map(|binding| crate::ops::WorkerServiceBindingPayload {
                binding: binding.binding.clone(),
                service: binding.service.clone(),
            })
            .collect::<Vec<_>>();
        let deployment_config = Arc::new(crate::ops::WorkerDeploymentPayload {
            kv_bindings: bindings.kv.clone(),
            memory_bindings: bindings.memory.clone(),
            service_bindings: service_bindings.clone(),
        });
        let request_context = RequestExecutionContext::new(RequestExecutionContextInit {
            worker_name: worker_name.clone(),
            generation,
            service_bindings,
            egress_allow_hosts: config.egress_allow_hosts.clone(),
        });
        let catalog_entry = Arc::new(AssetCatalogEntry {
            worker_name: worker_name.clone(),
            deployment_id: deployment_id.clone(),
            generation,
            assets: compiled_assets.clone(),
            public: config.public,
            cache_enabled: config.cache.enabled,
        });
        let pool =
            WorkerPool {
                catalog_entry,
                worker_name: worker_name.clone(),
                generation,
                deployment_id: deployment_id.clone(),
                internal_trace: config.internal.trace.as_ref().map(|trace| {
                    InternalTraceDestination {
                        worker: trace.worker.trim().to_string(),
                        path: normalize_trace_path(&trace.path),
                    }
                }),
                is_public: config.public,
                expires_at_ms,
                retired_at: None,
                snapshot,
                snapshot_preloaded,
                worker_snapshot: Arc::new(ArcSwapOption::empty()),
                source: worker_source,
                memory_bindings: bindings.memory.clone(),
                deployment_config,
                request_context,
                strict_request_isolation: false,
                memory_entity_leases: HashMap::new(),
                memory_shard_affinity: HashMap::new(),
                queue: PendingInvokeQueue::new(),
                isolates: Vec::new(),
                isolate_indices: HashMap::new(),
                stats: PoolStats::default(),
                queue_warn_level: 0,
                last_scale_up_at: None,
            };

        Ok(pool)
    }

    fn publish_deployment(&mut self, pool: WorkerPool) -> String {
        let worker_name = pool.worker_name.clone();
        let generation = pool.generation;
        let deployment_id = pool.deployment_id.clone();
        let expires_at_ms = pool.expires_at_ms;
        let catalog_entry = pool.catalog_entry.clone();
        let entry = self
            .workers
            .entry(worker_name.clone())
            .or_insert_with(|| WorkerEntry {
                current_generation: generation,
                pools: HashMap::new(),
            });
        if let Some(previous) = entry.pools.get_mut(&entry.current_generation) {
            previous.retired_at = Some(Instant::now());
        }
        let has_memory_bindings = !pool.memory_bindings.is_empty();
        entry.current_generation = generation;
        entry.pools.insert(generation, pool);
        self.admission
            .set_outbox_subscriber(&worker_name, has_memory_bindings);
        self.asset_catalog
            .insert(worker_name.clone(), catalog_entry);
        let retiring_sessions = self
            .websocket_sessions
            .iter()
            .filter(|(_, session)| {
                session.worker_name == worker_name && session.generation != generation
            })
            .map(|(session_id, _)| session_id.clone())
            .collect::<Vec<_>>();
        for session_id in retiring_sessions {
            self.websocket_close_signals.insert(
                session_id.clone(),
                SocketCloseEvent {
                    code: 1012,
                    reason: "worker redeployed".to_string(),
                },
            );
            self.flush_pending_websocket_frame_replies(&session_id);
            self.notify_websocket_frame_waiters(&session_id);
        }
        self.cleanup_drained_generations_for(&worker_name);
        info!(
            worker = %worker_name,
            generation,
            deployment_id = %deployment_id,
            temporary = expires_at_ms.is_some(),
            expires_at_ms,
            "deployed worker"
        );
        deployment_id
    }

    pub(in crate::service) fn current_worker_is_permanent(&self, worker_name: &str) -> bool {
        self.workers
            .get(worker_name)
            .and_then(|entry| entry.pools.get(&entry.current_generation))
            .is_some_and(|pool| pool.expires_at_ms.is_none())
    }

    pub(crate) fn expire_temporary_workers(&mut self) {
        let now_ms = match epoch_ms_i64() {
            Ok(now_ms) => now_ms,
            Err(error) => {
                warn!(error = %error, "failed to read clock while expiring temporary workers");
                return;
            }
        };
        let expired = self
            .workers
            .iter()
            .filter_map(|(worker_name, entry)| {
                let pool = entry.pools.get(&entry.current_generation)?;
                let expires_at_ms = pool.expires_at_ms?;
                (expires_at_ms <= now_ms).then(|| (worker_name.clone(), pool.deployment_id.clone()))
            })
            .collect::<Vec<_>>();

        for (worker_name, deployment_id) in expired {
            self.retire_worker_completely_with_error(
                &worker_name,
                PlatformError::not_found("temporary worker expired"),
            );
            info!(worker = %worker_name, "expired temporary worker");
            let control_store = self.control_store.clone();
            tokio::spawn(async move {
                if let Err(error) = control_store
                    .deactivate_deployment(&worker_name, &deployment_id)
                    .await
                {
                    warn!(worker = %worker_name, deployment_id, error = %error,
                        "failed to remove expired deployment from local store");
                }
            });
        }
    }
}

const MAX_PURE_WASM_MODULE_BYTES: usize = 16 * 1024 * 1024;

pub(in crate::service) fn deployed_worker_source(
    module_registry: &crate::module_registry::ModuleRegistry,
    source: &str,
    server_modules: &[DeployServerModule],
) -> Result<crate::ops::WorkerSource> {
    if source.trim().is_empty()
        && server_modules.len() == 1
        && server_modules[0].kind == common::DeployServerModuleKind::CompiledWasm
    {
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(server_modules[0].content_base64.as_bytes())
            .map_err(|error| {
                PlatformError::bad_request(format!(
                    "invalid pure-Wasm module base64 for {}: {error}",
                    server_modules[0].path
                ))
            })?;
        if bytes.len() > MAX_PURE_WASM_MODULE_BYTES {
            return Err(PlatformError::bad_request(format!(
                "pure-Wasm worker exceeds {MAX_PURE_WASM_MODULE_BYTES} bytes"
            )));
        }
        if bytes.len() < 8 || &bytes[..4] != b"\0asm" {
            return Err(PlatformError::bad_request(
                "pure-Wasm worker must be a valid WebAssembly binary",
            ));
        }
        return Ok(crate::ops::WorkerSource::Wasm(Arc::from(
            bytes.into_boxed_slice(),
        )));
    }
    if let Some(module) = server_modules
        .iter()
        .find(|module| module.kind == common::DeployServerModuleKind::PrecompiledWorker)
    {
        use base64::Engine as _;
        use dd_v8::{MAX_PRECOMPILED_WORKER_BYTES, PRECOMPILED_WORKER_MAGIC};
        if !source.trim().is_empty() || server_modules.len() != 1 {
            return Err(PlatformError::bad_request(
                "a precompiled worker bundle must be the sole server module with no JavaScript source",
            ));
        }
        let size_error = || {
            PlatformError::bad_request(format!(
                "precompiled worker exceeds {MAX_PRECOMPILED_WORKER_BYTES} bytes"
            ))
        };
        if module.content_base64.len() > MAX_PRECOMPILED_WORKER_BYTES.div_ceil(3) * 4 {
            return Err(size_error());
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&module.content_base64)
            .map_err(|error| {
                PlatformError::bad_request(format!(
                    "invalid precompiled worker base64 for {}: {error}",
                    module.path,
                ))
            })?;
        if bytes.len() > MAX_PRECOMPILED_WORKER_BYTES {
            return Err(size_error());
        }
        if !bytes.starts_with(PRECOMPILED_WORKER_MAGIC) {
            return Err(PlatformError::bad_request(
                "expected DDPW0001 precompiled worker bundle",
            ));
        }
        dd_v8::prepare_precompiled_worker(&bytes)
            .map_err(|error| PlatformError::bad_request(error.to_string()))?;
        return Ok(crate::ops::WorkerSource::PrecompiledWorker(Arc::from(
            bytes,
        )));
    }

    if !cfg!(feature = "js-compiler") {
        return Err(PlatformError::bad_request(
            "raw JavaScript source deploys require a server built with js-compiler; deploy a precompiled worker bundle with `dd deploy`",
        ));
    }
    if server_modules.is_empty() {
        return Ok(crate::ops::WorkerSource::inline(source.to_string()));
    }
    let (graph_id, entrypoint) = module_registry.register_server_module_graph(
        "worker.js",
        source.to_string(),
        server_modules.to_vec(),
    )?;
    Ok(crate::ops::WorkerSource::Module {
        graph_id,
        entrypoint,
    })
}

pub(super) fn release_worker_source_modules(
    module_registry: &crate::module_registry::ModuleRegistry,
    source: &crate::ops::WorkerSource,
) {
    if let crate::ops::WorkerSource::Module { graph_id, .. } = source {
        module_registry.release(graph_id);
    }
}
