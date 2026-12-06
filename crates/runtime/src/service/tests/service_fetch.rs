use super::*;

async fn service_fetch_workers(child: &str, parent: &str) -> TestRuntime {
    let service = test_service(RuntimeConfig {
        max_global_isolates: 2,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 2,
        max_response_body_bytes: 1024,
        max_request_body_bytes: 1024,
        request_wall_timeout: Duration::from_secs(5),
        scale_tick: Duration::from_millis(10),
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy("fetch-child".into(), child.into())
        .await
        .unwrap();
    service
        .deploy_with_config(
            "fetch-parent".into(),
            parent.into(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "CHILD".into(),
                    service: "fetch-child".into(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .unwrap();
    service
}

#[tokio::test]
#[serial]
async fn service_fetch_preserves_null_body_statuses_and_cancels_head_producers() {
    let service = service_fetch_workers(
        r#"
let headCanceled = false;
export default {
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === '/state') return Response.json({ headCanceled });
    if (request.method === 'HEAD') {
      return new Response(new ReadableStream({
        pull(controller) { controller.enqueue(new Uint8Array(4096)); },
        cancel() { headCanceled = true; },
      }), { headers: { 'x-child': 'head' } });
    }
    return new Response(null, { status: Number(path.slice(1)), headers: { 'x-child': path.slice(1) } });
  },
};
"#,
        r#"
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    const input = new Request('http://child' + path, { method: path === '/head' ? 'HEAD' : 'GET' });
    const response = await env.CHILD.fetch(input);
    return Response.json({ status: response.status, nullBody: response.body === null, body: await response.text(), child: response.headers.get('x-child') });
  },
};
"#,
    ).await;
    for status in [204, 205, 304] {
        let output = service
            .invoke(
                "fetch-parent".into(),
                test_invocation_with_path(&format!("/{status}"), "null-body"),
            )
            .await
            .unwrap();
        let response: Value = serde_json::from_slice(&output.body).unwrap();
        assert_eq!(
            response,
            serde_json::json!({ "status": status, "nullBody": true, "body": "", "child": status.to_string() })
        );
    }
    let output = timeout(
        Duration::from_secs(2),
        service.invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/head", "head"),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output.body).unwrap(),
        serde_json::json!({ "status": 200, "nullBody": true, "body": "", "child": "head" })
    );
    let state = service
        .invoke(
            "fetch-child".into(),
            test_invocation_with_path("/state", "head-state"),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&state.body).unwrap(),
        serde_json::json!({ "headCanceled": true })
    );
    service.shutdown().await.unwrap();
}

const ABORT_CHILD: &str = r#"
let calls = 0;
let aborted = 0;
export default {
  async fetch(request) {
    if (new URL(request.url).pathname === '/state') return Response.json({ calls, aborted });
    calls++;
    await new Promise((resolve, reject) => {
      const abort = () => { aborted++; reject(request.signal.reason); };
      request.signal.addEventListener('abort', abort, { once: true });
      if (request.signal.aborted) abort();
    });
    return new Response('unreachable');
  },
};
"#;

async fn wait_for_child_state(service: &RuntimeService, calls: usize, aborted: usize) {
    poll_until(
        Duration::from_secs(2),
        Duration::from_millis(10),
        || async {
            let stats = service.stats("fetch-child".into()).await.unwrap();
            // Wait for the canceled request to release its dispatch slot.
            if stats.inflight_total != 0 {
                return false;
            }
            let output = service
                .invoke(
                    "fetch-child".into(),
                    test_invocation_with_path("/state", "abort-state"),
                )
                .await
                .unwrap();
            let state: Value = serde_json::from_slice(&output.body).unwrap();
            state == serde_json::json!({ "calls": calls, "aborted": aborted })
        },
    )
    .await
    .expect("child cancellation releases its scope and capacity before wall timeout");
}

#[tokio::test]
#[serial]
async fn service_fetch_rejects_pre_aborted_signal_without_dispatch() {
    let service = service_fetch_workers(ABORT_CHILD, r#"
export default {
  async fetch(_request, env) {
    const control = new AbortController();
    control.abort(new Error('pre-abort-marker'));
    try { await env.CHILD.fetch(new Request('http://child/hold', { signal: control.signal })); return new Response('unexpected'); }
    catch (error) { return new Response(String(error)); }
  },
};
"#).await;
    let output = service
        .invoke("fetch-parent".into(), test_invocation())
        .await
        .unwrap();
    assert!(
        String::from_utf8(output.body)
            .unwrap()
            .contains("pre-abort-marker")
    );
    wait_for_child_state(&service, 0, 0).await;
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn service_fetch_midflight_abort_cancels_child_and_releases_capacity() {
    let service = service_fetch_workers(
        ABORT_CHILD,
        r#"
let control;
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === '/abort') {
      control.abort(new Error('mid-abort-marker'));
      return new Response('aborted');
    }
    control = new AbortController();
    const pending = env.CHILD.fetch('http://child/hold', { signal: control.signal });
    try { await pending; return new Response('unexpected'); }
    catch (error) { return new Response(String(error)); }
  },
};
"#,
    )
    .await;
    let invoke = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .invoke("fetch-parent".into(), test_invocation())
                .await
        })
    };
    wait_for_child_inflight(&service).await;
    service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/abort", "abort-child"),
        )
        .await
        .unwrap();
    let output = timeout(Duration::from_secs(2), invoke)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8(output.body)
            .unwrap()
            .contains("mid-abort-marker")
    );
    wait_for_child_state(&service, 1, 1).await;
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn dropping_parent_request_cancels_its_service_child() {
    let service = service_fetch_workers(
        ABORT_CHILD,
        r#"
export default { async fetch(_request, env) { return env.CHILD.fetch('http://child/hold'); } };
"#,
    )
    .await;
    let invoke = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .invoke("fetch-parent".into(), test_invocation())
                .await
        })
    };
    wait_for_child_inflight(&service).await;
    invoke.abort();
    let _ = invoke.await;
    wait_for_child_state(&service, 1, 1).await;
    service.shutdown().await.unwrap();
}

async fn wait_for_child_inflight(service: &RuntimeService) {
    poll_until(
        Duration::from_secs(2),
        Duration::from_millis(10),
        || async {
            service
                .stats("fetch-child".into())
                .await
                .unwrap()
                .inflight_total
                == 1
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
#[serial]
async fn service_fetch_abort_cancels_pending_request_body_before_dispatch() {
    let service = service_fetch_workers(
        ABORT_CHILD,
        r#"
let control;
let bodyPulling = false;
let bodyCanceled = false;
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === '/state') return Response.json({ bodyPulling, bodyCanceled });
    if (path === '/abort') { control.abort(new Error('body-abort-marker')); return new Response('aborted'); }
    control = new AbortController();
    const body = new ReadableStream({
      pull() { bodyPulling = true; return new Promise(() => {}); },
      cancel() { bodyCanceled = true; return new Promise(() => {}); },
    });
    try { await env.CHILD.fetch('http://child/hold', { method: 'POST', body, signal: control.signal }); return new Response('unexpected'); }
    catch (error) { return new Response(String(error)); }
  },
};
"#,
    ).await;
    let invoke = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .invoke("fetch-parent".into(), test_invocation())
                .await
        })
    };
    timeout(Duration::from_secs(2), async {
        loop {
            let state = service
                .invoke(
                    "fetch-parent".into(),
                    test_invocation_with_path("/state", "body-state"),
                )
                .await
                .unwrap();
            if serde_json::from_slice::<Value>(&state.body).unwrap()["bodyPulling"] == true {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/abort", "abort-body"),
        )
        .await
        .unwrap();
    let output = timeout(Duration::from_secs(2), invoke)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8(output.body)
            .unwrap()
            .contains("body-abort-marker")
    );
    let state = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/state", "body-canceled-state"),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&state.body).unwrap(),
        serde_json::json!({ "bodyPulling": true, "bodyCanceled": true })
    );
    wait_for_child_state(&service, 0, 0).await;
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn service_fetch_rejects_oversized_request_body_and_cancels_producer() {
    let service = service_fetch_workers(
        ABORT_CHILD,
        r#"
let canceled = false;
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === '/state') return Response.json({ canceled });
    const body = new ReadableStream({
      pull(controller) { controller.enqueue(new Uint8Array(2048)); },
      cancel() { canceled = true; },
    });
    try { await env.CHILD.fetch('http://child/hold', { method: 'POST', body }); return new Response('unexpected'); }
    catch (error) { return new Response(String(error)); }
  },
};
"#,
    ).await;
    // The producer never closes. The configured per-request cap must end it.
    let output = timeout(
        Duration::from_secs(2),
        service.invoke("fetch-parent".into(), test_invocation()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        String::from_utf8(output.body)
            .unwrap()
            .contains("max_request_body_bytes")
    );
    let state = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/state", "body-limit-state"),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&state.body).unwrap(),
        serde_json::json!({ "canceled": true })
    );
    wait_for_child_state(&service, 0, 0).await;
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn private_worker_can_call_private_service_binding() {
    let service = test_service(test_pool_config(0, 2, 2)).await;

    service
        .deploy_with_config(
            "private-auth".to_string(),
            r#"
export default {
  async fetch(request) {
    const url = new URL(request.url);
    const body = await request.text();
    return new Response(
      JSON.stringify({
        method: request.method,
        path: url.pathname,
        service: request.headers.get("x-service"),
        body,
      }),
      { status: 201, headers: { "x-target-worker": "private-auth" } },
    );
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
        .expect("target deploy should succeed");

    service
        .deploy_with_config(
            "private-app".to_string(),
            r#"
export default {
  async fetch(_request, env) {
    const response = await env.AUTH.fetch("/session", {
      method: "POST",
      headers: { "x-service": "app" },
      body: "hello",
    });
    return new Response(
      `${response.status}|${response.headers.get("x-target-worker")}|${await response.text()}`,
    );
  },
};
"#
            .to_string(),
            DeployConfig {
                public: false,
                cache: Default::default(),
                bindings: vec![DeployBinding::Service {
                    binding: "AUTH".to_string(),
                    service: "private-auth".to_string(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("caller deploy should succeed");

    assert!(!service.worker_is_public("private-auth"));
    let public_lookup = service
        .resolve_public_asset("private-auth", "GET", Some("auth.example.com"), "/", &[])
        .expect("public lookup should not fail");
    assert!(public_lookup.is_none());

    let output = invoke_with_timeout_and_dump(
        &service,
        "private-app",
        test_invocation_with_path("/", "service-binding-private"),
        "service binding invoke",
    )
    .await;
    assert_eq!(output.status, 200);
    let body = String::from_utf8(output.body).expect("utf8");
    assert!(body.starts_with("201|private-auth|"), "body was {body}");
    assert!(body.contains("\"method\":\"POST\""), "body was {body}");
    assert!(body.contains("\"path\":\"/session\""), "body was {body}");
    assert!(body.contains("\"service\":\"app\""), "body was {body}");
    assert!(body.contains("\"body\":\"hello\""), "body was {body}");
}

#[tokio::test]
#[serial]
async fn zero_copy_native_forwarding_across_cache_service_blob_and_incoming() {
    let service = service_fetch_workers(
        r#"
export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/echo") {
      return new Response(request.body, {
        status: 201,
        headers: { "x-echo": "ok" },
      });
    }
    if (path === "/big") {
      return new Response("x".repeat(512), {
        headers: { "x-big": "yes" },
      });
    }
    return new Response("from-child:" + path, {
      headers: { "x-source": "child" },
    });
  },
};
"#,
        r#"
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/blob") {
      const blob = new Blob(["part-1:", new Uint8Array([65, 66, 67]), ":part-2"], {
        type: "text/plain",
      });
      return new Response(blob, { headers: { "x-kind": "blob" } });
    }
    if (path === "/blob-oversize") {
      const blob = new Blob(["z".repeat(2048)]);
      return new Response(blob);
    }
    if (path === "/echo-incoming") {
      return new Response(request.body, { headers: { "x-kind": "incoming" } });
    }
    if (path === "/service-pass") {
      return await env.CHILD.fetch("http://child/hello");
    }
    if (path === "/service-clone") {
      const res = await env.CHILD.fetch("http://child/cloned");
      const copy = res.clone();
      return Response.json({
        a: await res.text(),
        b: await copy.text(),
      });
    }
    if (path === "/cache-roundtrip") {
      const key = new Request("https://cache.test/item");
      const svcRes = await env.CHILD.fetch("http://child/cached-via-service");
      await caches.default.put(key, svcRes);
      const hit = await caches.default.match(key);
      // Forward the untouched Cache.match prepared response directly as the reply.
      return hit;
    }
    if (path === "/cache-to-service") {
      const key = new Request("https://cache.test/blob-item");
      await caches.default.put(key, new Response(new Blob(["cached-blob-payload"])));
      const hit = await caches.default.match(key);
      // Forward Cache.match prepared body directly as outbound service request body.
      return await env.CHILD.fetch("http://child/echo", {
        method: "POST",
        body: hit.body,
      });
    }
    return new Response("unknown", { status: 404 });
  },
};
"#,
    )
    .await;

    // 1. Composite Blob -> buffered Response
    let out = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/blob", "zc-blob"),
        )
        .await
        .unwrap();
    assert_eq!(out.status, 200);
    assert_eq!(String::from_utf8(out.body).unwrap(), "part-1:ABC:part-2");

    // 2. Composite Blob -> streaming Response
    let mut stream_out = service
        .invoke_stream(
            "fetch-parent".into(),
            test_invocation_with_path("/blob", "zc-blob-stream"),
        )
        .await
        .unwrap();
    let mut streamed = Vec::new();
    while let Some(chunk) = stream_out.body.recv().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(String::from_utf8(streamed).unwrap(), "part-1:ABC:part-2");

    // 3. Oversized Blob enforces max_response_body_bytes before collecting
    let err = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/blob-oversize", "zc-blob-over"),
        )
        .await
        .expect_err("oversized blob should fail");
    assert!(err.to_string().contains("max_response_body_bytes"), "{err}");

    // 4. Streaming incoming request body -> streaming Response (zero-copy Rust->Rust)
    let (body_tx, body_rx) = mpsc::channel(4);
    body_tx
        .send(Ok(Bytes::from_static(b"stream-in-1-")))
        .await
        .unwrap();
    body_tx
        .send(Ok(Bytes::from_static(b"stream-in-2")))
        .await
        .unwrap();
    drop(body_tx);
    let mut req = test_invocation_with_path("/echo-incoming", "zc-incoming");
    req.method = "POST".to_string();
    let mut stream_in = service
        .invoke_stream_with_request_body("fetch-parent".into(), req, Some(body_rx))
        .await
        .unwrap();
    let mut echoed = Vec::new();
    while let Some(chunk) = stream_in.body.recv().await {
        echoed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(
        String::from_utf8(echoed).unwrap(),
        "stream-in-1-stream-in-2"
    );

    // 5. Service binding response direct passthrough (prepared -> response) + clone
    let svc_out = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/service-pass", "zc-svc-pass"),
        )
        .await
        .unwrap();
    assert_eq!(svc_out.status, 200);
    assert_eq!(
        String::from_utf8(svc_out.body).unwrap(),
        "from-child:/hello"
    );

    let clone_out = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/service-clone", "zc-svc-clone"),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&clone_out.body).unwrap(),
        serde_json::json!({ "a": "from-child:/cloned", "b": "from-child:/cloned" })
    );

    // 6. Service -> Cache.put -> Cache.match -> direct Response passthrough (both buffered & streaming)
    let cache_out = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/cache-roundtrip", "zc-cache-rt"),
        )
        .await
        .unwrap();
    assert_eq!(cache_out.status, 200);
    assert_eq!(
        String::from_utf8(cache_out.body).unwrap(),
        "from-child:/cached-via-service"
    );

    let mut cache_stream = service
        .invoke_stream(
            "fetch-parent".into(),
            test_invocation_with_path("/cache-roundtrip", "zc-cache-stream"),
        )
        .await
        .unwrap();
    let mut cache_streamed = Vec::new();
    while let Some(chunk) = cache_stream.body.recv().await {
        cache_streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(
        String::from_utf8(cache_streamed).unwrap(),
        "from-child:/cached-via-service"
    );

    // 7. Blob -> Cache.put -> Cache.match -> outbound env.CHILD.fetch request body -> Response
    let cache_svc = service
        .invoke(
            "fetch-parent".into(),
            test_invocation_with_path("/cache-to-service", "zc-cache-svc"),
        )
        .await
        .unwrap();
    assert_eq!(cache_svc.status, 201);
    assert_eq!(
        String::from_utf8(cache_svc.body).unwrap(),
        "cached-blob-payload"
    );

    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn service_fetch_hibernates_and_wakes_with_response_body() {
    let service = test_service(RuntimeConfig {
        max_global_isolates: 2,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 2,
        request_wall_timeout: Duration::from_secs(5),
        scale_tick: Duration::from_millis(10),
        io_hibernate_after: Some(Duration::from_millis(40)),
        io_hibernate_storage: crate::IoHibernationStorage::Memory,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "hib-child".into(),
            r#"
export default {
  async fetch(_request, _env, ctx) {
    await ctx.sleep(160);
    return new Response("woken-from-service-fetch", {
      headers: { "x-from": "hib-child" },
    });
  },
};
"#
            .into(),
        )
        .await
        .unwrap();
    service
        .deploy_with_config(
            "hib-parent".into(),
            r#"
export default {
  async fetch(_request, env) {
    return await env.CHILD.fetch("http://child/slow");
  },
};
"#
            .into(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "CHILD".into(),
                    service: "hib-child".into(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .unwrap();

    let invoke = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .invoke(
                    "hib-parent".into(),
                    test_invocation_with_path("/", "hib-svc"),
                )
                .await
        })
    };

    poll_until(
        Duration::from_secs(2),
        Duration::from_millis(10),
        || async {
            service
                .stats("hib-parent".into())
                .await
                .unwrap()
                .hibernated_isolates
                >= 1
        },
    )
    .await
    .expect("parent isolate should hibernate while awaiting native async service binding fetch");

    let output = timeout(Duration::from_secs(3), invoke)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(output.status, 200);
    assert_eq!(
        String::from_utf8(output.body).unwrap(),
        "woken-from-service-fetch"
    );
    assert!(
        output
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("x-from") && v == "hib-child"),
        "headers should survive hibernation: {:?}",
        output.headers
    );
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn cache_rejection_releases_prepared_handles_and_response_stream_has_one_owner() {
    let service = service_fetch_workers("export default {fetch(){return new Response()}}", r#"
export default {async fetch() {
    const counts = __dd_internals.core.ops.op_test_host_handle_counts;
    const before = counts();
    const key = new Request("https://local/item", {headers: {"x-key": "a"}});
    const headers = new Headers({"x-test": "yes"});
    for (const status of [-1, 65536]) {
        try { await caches.default.put(key, {headers, status, async arrayBuffer(){return new Uint8Array([1,2,3]).buffer}}); }
        catch (_) { continue; }
        throw Error("accepted invalid status");
    }
    const original = new Response("hello");
    const proxy = new Response(original.body);
    const same = proxy.body === original.body;
    const text = await proxy.text();
    return Response.json({before, after: counts(), same, used: original.bodyUsed, text});
}};"#).await;
    let output = service
        .invoke("fetch-parent".into(), test_invocation())
        .await
        .unwrap();
    let probe: Value = serde_json::from_slice(&output.body).unwrap();
    assert_eq!(probe["before"], probe["after"]);
    assert_eq!(probe["text"], "hello");
    assert_eq!(probe["used"], true);
    assert_eq!(probe["same"], true);
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn service_binding_callee_pairs_alongside_scaling_caller() {
    let service = test_service(RuntimeConfig {
        min_isolates: 0,
        max_isolates_per_worker: 4,
        max_global_isolates: 16,
        max_inflight_per_isolate: 8,
        idle_ttl: Duration::from_secs(30),
        ..RuntimeConfig::default()
    })
    .await;

    service
        .deploy(
            "pair-backend".into(),
            "export default { fetch(req) { return new Response('ok:' + new URL(req.url).pathname); } };"
                .into(),
        )
        .await
        .unwrap();
    service
        .deploy_with_config(
            "pair-front".into(),
            r#"export default {
                async fetch(req, env) {
                    const res = await env.BACKEND.fetch("http://backend/ping");
                    const text = await res.text();
                    return new Response("front:" + text);
                }
            };"#
            .into(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "BACKEND".into(),
                    service: "pair-backend".into(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .unwrap();

    // Warm both workers with 1 isolate each.
    let first = service
        .invoke("pair-front".into(), test_invocation_with_path("/", "warm"))
        .await
        .unwrap();
    assert_eq!(String::from_utf8(first.body).unwrap(), "front:ok:/ping");

    // Drive concurrent service-binding traffic so pair-front scales up and
    // proactively pairs pair-backend across cores.
    let mut handles = Vec::new();
    for round in 0..8 {
        for client in 0..8 {
            let svc = service.clone();
            handles.push(tokio::spawn(async move {
                let out = svc
                    .invoke(
                        "pair-front".into(),
                        test_invocation_with_path("/go", &format!("pair-{round}-{client}")),
                    )
                    .await
                    .unwrap();
                assert_eq!(String::from_utf8(out.body).unwrap(), "front:ok:/ping");
            }));
        }
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let front_stats = service.stats("pair-front".into()).await.unwrap();
    assert!(
        front_stats.isolates_total >= 2,
        "expected pair-front to scale up under concurrency, got {:?}",
        front_stats
    );
    poll_until(
        Duration::from_secs(2),
        Duration::from_millis(10),
        || async {
            service
                .stats("pair-backend".into())
                .await
                .unwrap()
                .isolates_total
                >= 2
        },
    )
    .await
    .unwrap_or_else(|_| {
        panic!("expected pair-backend to pair alongside scaling caller");
    });

    service.shutdown().await.unwrap();
}
