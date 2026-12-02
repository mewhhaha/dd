use super::*;

#[tokio::test]
#[serial]
async fn wait_until_cpu_loop_releases_global_capacity_at_native_deadline() {
    let service = test_service(RuntimeConfig {
        max_global_isolates: 1,
        max_isolates_per_worker: 1,
        request_wall_timeout: Duration::from_millis(200),
        scale_tick: Duration::from_millis(10),
        idle_ttl: Duration::from_secs(3600),
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "background-loop".into(),
            r#"
export default {
  fetch(_request, _env, ctx) {
    ctx.waitUntil(__dd_internals.core.ops.op_time_sleep(50).then(() => { while (true) {} }));
    return new Response("returned");
  },
};
"#
            .into(),
        )
        .await
        .expect("background worker deploys");
    service
        .deploy(
            "healthy-after-background".into(),
            "export default { fetch() { return new Response('healthy'); } };".into(),
        )
        .await
        .expect("healthy worker deploys");
    let first = timeout(
        Duration::from_secs(2),
        service.invoke("background-loop".into(), test_invocation()),
    )
    .await
    .expect("response arrives before background CPU loop")
    .expect("response succeeds");
    assert_eq!(first.body, b"returned");
    let recovered = timeout(
        Duration::from_secs(3),
        service.invoke("healthy-after-background".into(), test_invocation()),
    )
    .await;
    // Stop the looping isolate even if the regression assertion fails.
    service.shutdown().await.expect("runtime shuts down");
    assert_eq!(
        recovered
            .expect("native deadline releases the global isolate permit")
            .expect("another worker receives capacity")
            .body,
        b"healthy"
    );
}

#[tokio::test]
#[serial]
async fn a_service_call_to_its_own_worker_can_use_reserved_capacity() {
    let service = test_service(RuntimeConfig {
        max_global_isolates: 1,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 1,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy_with_config(
            "self-service".into(),
            r#"
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === '/inner') return new Response('inner');
    return env.SELF.fetch('http://self-service/inner');
  }
};
"#
            .into(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "SELF".into(),
                    service: "self-service".into(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("self service should deploy");
    let output = timeout(
        Duration::from_secs(2),
        service.invoke("self-service".into(), test_invocation()),
    )
    .await
    .expect("a full regular worker must leave capacity for its own service call")
    .expect("self service call should succeed");
    assert_eq!(output.body, b"inner");
    let stats = service
        .stats("self-service".into())
        .await
        .expect("worker stats should exist");
    assert_eq!(stats.global_isolates_total, 2);
    assert_eq!(stats.global_internal_rescue_isolates, 1);
    service.shutdown().await.expect("runtime should shut down");
}

#[tokio::test]
#[serial]
async fn canceling_a_queued_body_releases_the_global_budget_for_another_worker() {
    let service = test_service(RuntimeConfig {
        max_global_isolates: 2,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 1,
        max_global_queued_bytes: 4096,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "queued-body".into(),
            r#"
export default { async fetch() {
  await new Promise(resolve => setTimeout(resolve, 500));
  return new Response('finished');
} };
"#
            .into(),
        )
        .await
        .expect("slow worker should deploy");
    service
        .deploy(
            "other-body".into(),
            "export default { fetch() { return new Response('other'); } };".into(),
        )
        .await
        .expect("other worker should deploy");
    let first_service = service.clone();
    let first = tokio::spawn(async move {
        first_service
            .invoke("queued-body".into(), test_invocation())
            .await
    });
    timeout(Duration::from_secs(2), async {
        while service
            .stats("queued-body".into())
            .await
            .expect("stats")
            .inflight_total
            == 0
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("first request should start");
    let queued_service = service.clone();
    let queued = tokio::spawn(async move {
        let mut request = test_invocation();
        request.method = "POST".into();
        request.body = vec![1; 3000];
        queued_service.invoke("queued-body".into(), request).await
    });
    timeout(Duration::from_secs(2), async {
        while service
            .stats("queued-body".into())
            .await
            .expect("stats")
            .queued
            == 0
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("second request should queue");
    let mut other_request = test_invocation();
    other_request.method = "POST".into();
    other_request.body = vec![2; 3000];
    let error = service
        .invoke("other-body".into(), other_request.clone())
        .await
        .expect_err("another worker must share the queued body byte limit");
    assert_eq!(error.kind(), ErrorKind::Overloaded);
    queued.abort();
    let _ = queued.await;
    timeout(Duration::from_secs(2), async {
        while service
            .stats("queued-body".into())
            .await
            .expect("stats")
            .queued
            != 0
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("canceled queued request should release its admission");
    let output = service
        .invoke("other-body".into(), other_request)
        .await
        .expect("released bytes must admit another worker");
    assert_eq!(output.body, b"other");
    first
        .await
        .expect("first task should join")
        .expect("first request should complete");
    service.shutdown().await.expect("runtime should stop");
}

#[tokio::test]
#[serial]
async fn undeployed_worker_names_release_their_schedulers() {
    let service = test_service(RuntimeConfig::default()).await;
    for index in 0..24 {
        let name = format!("retire-{index}");
        service
            .deploy(
                name.clone(),
                "export default { fetch() { return new Response('ready'); } };".into(),
            )
            .await
            .expect("worker should deploy");
        service
            .undeploy(name)
            .await
            .expect("worker should undeploy");
    }
    timeout(Duration::from_secs(2), async {
        while service.admin_snapshot().await.worker_schedulers != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("undeployed names must release their routes and scheduler tasks");
    service.shutdown().await.expect("runtime should stop");
}

#[tokio::test]
#[serial]
async fn redeployment_survives_the_previous_scheduler_retiring() {
    let store = TestStoreDir::new("dd-scheduler-redeploy");
    let service = test_service_with_store(RuntimeConfig::default(), store.clone(), true).await;
    for index in 0..12 {
        service
            .deploy(
                "replace-scheduler".into(),
                format!("export default {{ fetch() {{ return new Response('{index}'); }} }};"),
            )
            .await
            .expect("deployment must publish across scheduler retirement");
        let output = service
            .invoke("replace-scheduler".into(), test_invocation())
            .await
            .expect("replacement scheduler must accept requests");
        assert_eq!(output.body, index.to_string().as_bytes());
        service
            .undeploy("replace-scheduler".into())
            .await
            .expect("worker should undeploy");
    }
    service.shutdown().await.expect("runtime should stop");
}

#[tokio::test]
#[serial]
async fn internal_service_calls_make_progress_when_frontends_fill_the_global_isolate_budget() {
    let service = test_service(RuntimeConfig {
        min_isolates: 0,
        max_global_isolates: 2,
        max_isolates_per_worker: 2,
        max_inflight_per_isolate: 4,
        idle_ttl: Duration::from_secs(5),
        scale_tick: Duration::from_millis(20),
        queue_warn_thresholds: vec![10],
        ..RuntimeConfig::default()
    })
    .await;

    service
        .deploy_with_config(
            "budget-auth".to_string(),
            r#"
export default {
  fetch() {
    return new Response("authorized");
  },
};
"#
            .to_string(),
            DeployConfig {
                public: false,
                cache: Default::default(),
                ..DeployConfig::default()
            },
        )
        .await
        .expect("auth deploy should succeed");

    service
        .deploy_with_config(
            "budget-app".to_string(),
            r#"
export default {
  async fetch(_request, env) {
    await new Promise((resolve) => setTimeout(resolve, 50));
    return env.AUTH.fetch("/session");
  },
};
"#
            .to_string(),
            DeployConfig {
                public: false,
                cache: Default::default(),
                bindings: vec![DeployBinding::Service {
                    binding: "AUTH".to_string(),
                    service: "budget-auth".to_string(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("app deploy should succeed");

    let requests = (0..8).map(|index| {
        let service = service.clone();
        async move {
            let request = test_invocation_with_path("/", &format!("budget-service-{index}"));
            service.invoke("budget-app".to_string(), request).await
        }
    });
    let outputs = timeout(
        Duration::from_secs(5),
        futures_util::future::join_all(requests),
    )
    .await
    .expect("internal calls should not deadlock");
    for output in outputs {
        let output = output.expect("request should succeed");
        assert_eq!(output.status, 200);
        assert_eq!(output.body, b"authorized");
    }

    let stats = service
        .stats("budget-app".to_string())
        .await
        .expect("app stats should exist");
    assert_eq!(stats.global_isolate_budget, 2);
    assert!(stats.global_isolates_total <= 4);
    assert!((1..=2).contains(&stats.global_internal_rescue_isolates));
}

#[tokio::test]
#[serial]
async fn direct_dispatch_handles_concurrent_inflight_promotion_cancellation_streaming_and_rollover()
{
    use crate::InvocationTarget;
    let service = test_service(RuntimeConfig {
        max_global_isolates: 2,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 4,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy_with_config(
            "direct-multi".into(),
            r#"
export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/slow") {
      await new Promise((resolve) => setTimeout(resolve, 60));
      return new Response("slow-ok");
    }
    if (path === "/stream") {
      return new Response(new ReadableStream({
        async start(controller) {
          controller.enqueue("chunk-1-");
          await new Promise((resolve) => setTimeout(resolve, 15));
          controller.enqueue("chunk-2");
          controller.close();
        }
      }));
    }
    if (path === "/json") {
      return Response.json({ ok: true, path });
    }
    return new Response("v1:" + path);
  }
};
"#
            .into(),
            DeployConfig {
                public: true,
                ..DeployConfig::default()
            },
        )
        .await
        .expect("deploy v1");

    // Warm the isolate so the scheduler parks with direct dispatch ready.
    let warm = service
        .invoke_stream_target(
            InvocationTarget::Public(service.public_worker_route("direct-multi").expect("route")),
            test_invocation_with_path("/warm", "warm"),
            None,
        )
        .await
        .expect("warm invoke");
    assert_eq!(warm.status, 200);
    // Allow the scheduler a brief moment to settle if warm finished before parking.
    tokio::time::sleep(Duration::from_millis(15)).await;

    let route = service.public_worker_route("direct-multi").expect("route");

    // 1. Dispatch 4 concurrent bodyless GETs directly (1st uses local_reply,
    // 2nd promotes local_reply to pending maps, 3rd & 4th dispatch directly).
    let mut direct_streams = Vec::new();
    for i in 0..4 {
        let pending = service
            .try_start_direct_public_stream(
                route.clone(),
                test_invocation_with_path("/slow", &format!("slow-{i}")),
            )
            .ok()
            .expect("up to max_inflight_per_isolate should dispatch directly");
        direct_streams.push(pending);
    }

    // 2. While 4 requests are in-flight, a 5th request must fail direct dispatch
    // immediately (atomic hint cleared) and succeed via the queued fallback.
    let overflow = service
        .try_start_direct_public_stream(
            route.clone(),
            test_invocation_with_path("/overflow", "overflow-5"),
        )
        .err()
        .expect("saturated isolate must fall back cleanly");
    let overflow_task = tokio::spawn({
        let service = service.clone();
        async move {
            let mut out = service
                .invoke_stream_target(InvocationTarget::Public(overflow.0), overflow.1, None)
                .await
                .expect("queued overflow succeeds");
            let mut body = Vec::new();
            while let Some(chunk) = out.body.recv().await {
                body.extend_from_slice(&chunk.expect("chunk"));
            }
            body
        }
    });

    // 3. Cancel one of the in-flight direct requests by dropping its PendingDirectStream.
    let canceled = direct_streams.pop().expect("4th stream");
    drop(canceled);

    for stream in direct_streams {
        let mut out = timeout(Duration::from_secs(2), stream)
            .await
            .expect("direct stream completes")
            .expect("direct stream ok");
        let mut body = Vec::new();
        while let Some(chunk) = out.body.recv().await {
            body.extend_from_slice(&chunk.expect("chunk"));
        }
        assert_eq!(body, b"slow-ok");
    }
    let overflow_body = timeout(Duration::from_secs(2), overflow_task)
        .await
        .expect("overflow finishes")
        .expect("overflow join");
    assert_eq!(overflow_body, b"v1:/overflow");

    // 4. Cancel a single-inflight local_reply direct request by dropping it.
    let single_cancel = service
        .try_start_direct_public_stream(
            route.clone(),
            test_invocation_with_path("/slow", "single-cancel"),
        )
        .ok()
        .expect("single direct dispatch");
    drop(single_cancel);

    // 5. Streamed ReadableStream response started through direct dispatch must
    // promote cleanly when ResponseStart arrives.
    let mut streamed = timeout(
        Duration::from_secs(2),
        service.invoke_stream_target(
            InvocationTarget::Public(route.clone()),
            test_invocation_with_path("/stream", "direct-stream"),
            None,
        ),
    )
    .await
    .expect("streamed response starts")
    .expect("streamed ok");
    let mut stream_body = Vec::new();
    while let Some(chunk) = streamed.body.recv().await {
        stream_body.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(stream_body, b"chunk-1-chunk-2");

    // 6. Redeploy generation 2 and verify old route never direct-dispatches to v2
    // and only ever hits v1 or returns NotFound, while the new route serves v2.
    service
        .deploy_with_config(
            "direct-multi".into(),
            "export default { fetch() { return new Response('v2-ok'); } };".into(),
            DeployConfig {
                public: true,
                ..DeployConfig::default()
            },
        )
        .await
        .expect("deploy v2");
    assert!(
        service
            .try_start_direct_public_stream(
                route.clone(),
                test_invocation_with_path("/stale", "stale-direct"),
            )
            .is_err(),
        "stale generation route must not direct-dispatch to generation 2"
    );
    match service
        .invoke_stream_target(
            InvocationTarget::Public(route),
            test_invocation_with_path("/stale", "stale"),
            None,
        )
        .await
    {
        Ok(mut out) => {
            let mut body = Vec::new();
            while let Some(chunk) = out.body.recv().await {
                body.extend_from_slice(&chunk.expect("chunk"));
            }
            assert_eq!(body, b"v1:/stale");
        }
        Err(error) => assert_eq!(error.kind(), ErrorKind::NotFound),
    }

    let route_v2 = service
        .public_worker_route("direct-multi")
        .expect("route v2");
    let mut v2_out = service
        .invoke_stream_target(
            InvocationTarget::Public(route_v2),
            test_invocation_with_path("/fresh", "v2"),
            None,
        )
        .await
        .expect("v2 invoke");
    let mut v2_body = Vec::new();
    while let Some(chunk) = v2_out.body.recv().await {
        v2_body.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(v2_body, b"v2-ok");

    service.shutdown().await.expect("shutdown");
}
