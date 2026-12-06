use super::*;

#[tokio::test]
#[serial]
async fn response_paths_preserve_canonical_urls_and_repeated_headers() {
    let service = test_service(test_pool_config(0, 1, 1)).await;
    let worker = "response-headers";
    service
        .deploy(
            worker.into(),
            r#"
        export default {
          fetch(request) {
            const bytes = new TextEncoder().encode(request.url);
            const body = request.url.endsWith("/inline") ? bytes : new ReadableStream({
              start(controller) {
                controller.enqueue(bytes);
                controller.close();
              }
            });
            return new Response(body, { headers: [
              ["X-Test", "one"], ["Set-Cookie", "a=1"], ["x-test", "two"], ["set-cookie", "b=2"],
              ["x-seen", request.headers.get("x-input") ?? "absent"],
            ] });
          }
        };
    "#
            .into(),
        )
        .await
        .expect("deploy");
    let expected_headers = vec![
        ("set-cookie".into(), "a=1".into()),
        ("set-cookie".into(), "b=2".into()),
        ("x-seen".into(), "absent".into()),
        ("x-test".into(), "one, two".into()),
    ];
    let request = |path: &str| WorkerInvocation {
        url: format!("https://EXAMPLE.org:443/a/../{path}"),
        ..test_invocation()
    };
    for path in ["inline", "buffered"] {
        let output = service
            .invoke(worker.into(), request(path))
            .await
            .expect("buffered response");
        assert_eq!(output.headers, expected_headers);
        assert_eq!(
            output.body,
            format!("https://example.org/{path}").as_bytes()
        );
    }
    for path in ["inline", "stream"] {
        let mut invocation = request(path);
        invocation.headers = vec![
            ("X-Input".into(), " one ".into()),
            ("x-input".into(), "two".into()),
        ];
        let mut stream = service
            .invoke_stream(worker.into(), invocation)
            .await
            .expect("stream response");
        let mut expected_stream_headers = expected_headers.clone();
        expected_stream_headers[2].1 = "one, two".into();
        assert_eq!(stream.headers, expected_stream_headers);
        let mut body = Vec::new();
        while let Some(chunk) = stream.body.recv().await {
            body.extend_from_slice(&chunk.expect("body chunk"));
        }
        assert_eq!(body, format!("https://example.org/{path}").as_bytes());
    }
}

#[tokio::test]
#[serial]
async fn default_response_headers_survive_cloning_and_stream_fallback() {
    let service = test_service(test_pool_config(0, 1, 1)).await;
    let worker = "response-default-headers";
    service
        .deploy(
            worker.into(),
            r#"
export default {
  fetch(request) {
    if (request.url.endsWith("/large")) return new Response("a".repeat(65537));
    const response = Response.json({ ok: true });
    if (request.url.endsWith("/mutated")) {
      const copy = response.clone();
      copy.headers.set("content-type", "application/custom");
      copy.headers.set("x-original-type", response.headers.get("content-type"));
      return copy;
    }
    return response.clone();
  }
};
"#
            .into(),
        )
        .await
        .expect("deploy");

    for (path, content_type, original_type, expected_body) in [
        (
            "/large",
            "text/plain;charset=UTF-8",
            None,
            vec![b'a'; 65537],
        ),
        (
            "/json",
            "application/json",
            None,
            br#"{"ok":true}"#.to_vec(),
        ),
        (
            "/mutated",
            "application/custom",
            Some("application/json"),
            br#"{"ok":true}"#.to_vec(),
        ),
    ] {
        let mut result = service
            .invoke_stream(worker.into(), test_invocation_with_path(path, path))
            .await
            .expect("stream response");
        assert_eq!(result.status, 200);
        let mut headers = vec![("content-type".into(), content_type.into())];
        if let Some(original) = original_type {
            headers.push(("x-original-type".into(), original.into()));
        }
        assert_eq!(result.headers, headers);
        let mut body = Vec::new();
        while let Some(chunk) = result.body.recv().await {
            body.extend_from_slice(&chunk.expect("response chunk"));
        }
        assert_eq!(body, expected_body);
    }
}

#[tokio::test]
#[serial]
async fn inline_stream_finishes_before_pending_wait_until_work() {
    let service = test_service(test_pool_config(1, 1, 8)).await;
    let worker = "inline-stream-wait-until";
    service
        .deploy(
            worker.into(),
            r#"
let release;
let state = "pending";
export default {
  fetch(request, _env, ctx) {
    if (request.url.endsWith("/start")) {
      ctx.waitUntil(new Promise((resolve) => {
        release = () => { state = "released"; resolve(); };
      }));
      return new Response("queued");
    }
    if (request.url.endsWith("/release")) release();
    return new Response(state);
  }
};
"#
            .into(),
        )
        .await
        .expect("deploy");
    let mut stream = service
        .invoke_stream(worker.into(), test_invocation_with_path("/start", "start"))
        .await
        .expect("response starts");
    timeout(Duration::from_secs(2), async {
        assert_eq!(
            stream.body.recv().await.unwrap().unwrap().as_ref(),
            b"queued"
        );
        assert!(stream.body.recv().await.is_none());
    })
    .await
    .expect("response ends while waitUntil is pending");
    let output = service
        .invoke(
            worker.into(),
            test_invocation_with_path("/release", "release"),
        )
        .await
        .expect("background work can be released");
    assert_eq!(output.body, b"released");
}

#[tokio::test]
#[serial]
async fn buffered_response_limit_cancels_endless_producer_before_completion() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_response_body_bytes: 4,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "buffered-endless".into(),
            r#"
let canceled = false;
let pulls = 0;
export default {
  fetch(request) {
    if (new URL(request.url).pathname === '/state') {
      return new Response(canceled ? 'yes' : 'no', { headers: { 'x-pulls': String(pulls) } });
    }
    return new Response(new ReadableStream({
      pull(controller) { pulls++; controller.enqueue(new Uint8Array(3)); },
      cancel() { canceled = true; },
    }));
  },
};
"#
            .into(),
        )
        .await
        .expect("endless producer deploys");
    let error = timeout(
        Duration::from_secs(2),
        service.invoke("buffered-endless".into(), test_invocation()),
    )
    .await
    .expect("size bound rejects before request wall timeout")
    .expect_err("oversized response fails");
    assert!(
        error.to_string().contains("max_response_body_bytes"),
        "{error}"
    );
    let state = service
        .invoke(
            "buffered-endless".into(),
            test_invocation_with_path("/state", "after-body-limit"),
        )
        .await
        .expect("isolate remains usable");
    assert_eq!(state.body, b"yes");
    let pulls: usize = state
        .headers
        .iter()
        .find(|(name, _)| name == "x-pulls")
        .expect("pull count is returned")
        .1
        .parse()
        .unwrap();
    assert!(
        pulls <= 3,
        "producer must stop on its second consumed chunk: {pulls}"
    );
    service.shutdown().await.expect("runtime shuts down");
}

#[tokio::test]
#[serial]
async fn an_unread_response_does_not_block_other_workers_or_cancellation() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_global_isolates: 2,
        max_buffered_response_bytes: 2 * 1024 * 1024,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "slow".into(),
            r#"
export default {
  fetch() {
    return new Response(new ReadableStream({
      pull(controller) { controller.enqueue(new Uint8Array(4096)); }
    }));
  }
};
"#
            .into(),
        )
        .await
        .expect("slow worker should deploy");
    service
        .deploy(
            "healthy".into(),
            "export default { fetch() { return new Response('healthy'); } };".into(),
        )
        .await
        .expect("healthy worker should deploy");
    let unread = service
        .invoke_stream("slow".into(), test_invocation())
        .await
        .expect("stream should start");
    sleep(Duration::from_millis(100)).await;
    let healthy = timeout(
        Duration::from_secs(2),
        service.invoke("healthy".into(), test_invocation()),
    )
    .await
    .expect("an unread stream must not block another worker")
    .expect("healthy request should succeed");
    assert_eq!(healthy.body, b"healthy");
    let stats = timeout(Duration::from_secs(1), service.stats("slow".into()))
        .await
        .expect("stats must remain responsive")
        .expect("slow worker stats should exist");
    assert_eq!(stats.inflight_total, 1);
    drop(unread);
    timeout(Duration::from_secs(2), async {
        loop {
            let stats = service
                .stats("slow".into())
                .await
                .expect("slow worker stats should exist");
            if stats.inflight_total == 0 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dropping a blocked stream must cancel its producer");
}

#[tokio::test]
#[serial]
async fn response_byte_budget_bounds_production_and_cancels_waiting_copies() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_buffered_response_bytes: 4096,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "budget".into(),
            r#"
let produced = 0;
export default {
  fetch(request) {
    if (new URL(request.url).pathname === "/produced") return Response.json(produced);
    return new Response(new ReadableStream({
      pull(controller) { produced++; controller.enqueue(new Uint8Array(1024)); }
    }));
  }
};
"#
            .into(),
        )
        .await
        .expect("worker should deploy");
    let unread = service
        .invoke_stream("budget".into(), test_invocation())
        .await
        .expect("stream should start");
    sleep(Duration::from_millis(100)).await;
    let output = timeout(
        Duration::from_secs(2),
        service.invoke(
            "budget".into(),
            test_invocation_with_path("/produced", "progress"),
        ),
    )
    .await
    .expect("byte admission must not block the scheduler")
    .expect("progress should succeed");
    let produced: usize = serde_json::from_slice(&output.body).expect("counter must be JSON");
    assert!(
        (4..=6).contains(&produced),
        "4096 retained bytes plus producer prefetch must bound 1024-byte chunks, got {produced}"
    );
    drop(unread);
    timeout(Duration::from_secs(2), async {
        loop {
            if service
                .stats("budget".into())
                .await
                .expect("stats")
                .inflight_total
                == 0
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancel must wake a producer waiting for byte permits");
    let mut next = service
        .invoke_stream("budget".into(), test_invocation())
        .await
        .expect("next stream should start");
    let chunk = timeout(Duration::from_secs(2), next.body.recv())
        .await
        .expect("canceled stream must release its byte permits")
        .expect("next stream must produce a chunk")
        .expect("chunk must succeed");
    assert_eq!(chunk.len(), 1024);
}

#[tokio::test]
#[serial]
async fn split_response_keeps_its_backing_charged_until_the_last_view_drops() {
    let budget = 96 * 1024;
    let service = test_service(RuntimeConfig {
        max_buffered_response_bytes: budget,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "split-budget".into(),
            r#"
export default {
  fetch(request) {
    if (request.url.endsWith("/small")) return new Response(new Uint8Array([42]));
    return new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array(96 * 1024));
        controller.close();
      }
    }));
  }
};
"#
            .into(),
        )
        .await
        .expect("deploy split producer");

    let mut first = service
        .invoke_stream("split-budget".into(), test_invocation())
        .await
        .expect("headers");
    assert_eq!(first.body.recv().await.unwrap().unwrap().len(), 64 * 1024);
    let tail = first.body.recv().await.unwrap().unwrap();
    assert_eq!(tail.len(), 32 * 1024);
    assert!(first.body.recv().await.is_none());

    let mut second = service
        .invoke_stream(
            "split-budget".into(),
            test_invocation_with_path("/small", "after-split"),
        )
        .await
        .expect("pending admission should allow headers");
    assert!(
        timeout(Duration::from_millis(50), second.body.recv())
            .await
            .is_err()
    );
    drop(tail);
    let body = timeout(Duration::from_secs(2), second.body.recv())
        .await
        .expect("the final view releases the full allocation charge")
        .unwrap()
        .unwrap();
    assert_eq!(body.as_ref(), &[42]);
}

#[tokio::test]
#[serial]
async fn a_full_response_queue_delivers_its_terminal_error_without_blocking_stats() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "error".into(),
            r#"
export default {
  fetch() {
    let next = 0;
    return new Response(new ReadableStream({
      pull(controller) {
        if (next === 16) { controller.error(new Error("terminal failure")); return; }
        controller.enqueue(new Uint8Array([next++]));
      }
    }));
  }
};
"#
            .into(),
        )
        .await
        .expect("worker should deploy");
    let mut output = service
        .invoke_stream("error".into(), test_invocation())
        .await
        .expect("stream should start");
    timeout(Duration::from_secs(2), async {
        loop {
            if service
                .stats("error".into())
                .await
                .expect("stats")
                .inflight_total
                == 0
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("terminal error must finish even while the body queue is full");
    for expected in 0..16_u8 {
        let chunk = output
            .body
            .recv()
            .await
            .expect("buffered chunk")
            .expect("buffered bytes precede error");
        assert_eq!(chunk.as_ref(), &[expected]);
    }
    let error = output
        .body
        .recv()
        .await
        .expect("terminal error must be delivered")
        .expect_err("body must fail");
    assert!(
        error.to_string().contains("terminal failure"),
        "original stream error must survive: {error}"
    );
    assert!(output.body.recv().await.is_none());
}

#[tokio::test]
#[serial]
async fn dropping_a_completed_undrained_body_releases_the_shared_byte_budget() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_buffered_response_bytes: 4,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "completed".into(),
            "export default { fetch() { return new Response('done'); } };".into(),
        )
        .await
        .expect("worker should deploy");
    let completed = service
        .invoke_stream("completed".into(), test_invocation())
        .await
        .expect("first stream should start");
    timeout(Duration::from_secs(2), async {
        loop {
            if service
                .stats("completed".into())
                .await
                .expect("stats")
                .inflight_total
                == 0
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first producer should finish before the body is read");
    let mut waiting = service
        .invoke_stream("completed".into(), test_invocation())
        .await
        .expect("second response headers should arrive");
    assert!(
        timeout(Duration::from_millis(50), waiting.body.recv())
            .await
            .is_err(),
        "completed but retained bytes must still consume the budget"
    );
    drop(completed);
    let chunk = timeout(Duration::from_secs(2), waiting.body.recv())
        .await
        .expect("dropping completed body must release permits")
        .expect("second body chunk")
        .expect("second body must succeed");
    assert_eq!(chunk.as_ref(), b"done");
    drop(chunk);
    assert!(waiting.body.recv().await.is_none());
}

#[tokio::test]
#[serial]
async fn aborting_one_stream_leaves_concurrent_streams_and_the_isolate_alone() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 4,
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy(
            "streams".into(),
            r#"
let canceled = false;
export default {
  fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/state") {
      return new Response(canceled ? "canceled" : "running");
    }
    if (pathname === "/idle") {
      // One chunk, then nothing: a producer waiting for events.
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(new TextEncoder().encode("idle")); },
        cancel() { canceled = true; },
      }));
    }
    let sent = 0;
    return new Response(new ReadableStream({
      async pull(controller) {
        await new Promise((resolve) => setTimeout(resolve, 100));
        controller.enqueue(new TextEncoder().encode(String(sent)));
        if (++sent === 3) controller.close();
      },
    }));
  },
};
"#
            .into(),
        )
        .await
        .expect("streaming worker deploys");

    let mut idle = service
        .invoke_stream("streams".into(), test_invocation_with_path("/idle", "idle"))
        .await
        .expect("idle stream starts");
    let first = timeout(Duration::from_secs(2), idle.body.recv())
        .await
        .expect("idle stream sends its first chunk")
        .expect("idle stream is open")
        .expect("first chunk is ok");
    assert_eq!(first.as_ref(), b"idle");
    let mut sibling = service
        .invoke_stream(
            "streams".into(),
            test_invocation_with_path("/count", "sibling"),
        )
        .await
        .expect("sibling stream starts");

    drop(idle);

    let mut body = Vec::new();
    while let Some(chunk) = timeout(Duration::from_secs(2), sibling.body.recv())
        .await
        .expect("sibling keeps streaming")
    {
        body.extend_from_slice(&chunk.expect("sibling chunk is ok"));
    }
    assert_eq!(body, b"012");

    timeout(Duration::from_secs(2), async {
        loop {
            let state = service
                .invoke(
                    "streams".into(),
                    test_invocation_with_path("/state", "state"),
                )
                .await
                .expect("state request succeeds");
            if state.body == b"canceled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the aborted stream's producer is cancelled");
    let stats = service
        .stats("streams".into())
        .await
        .expect("worker stats exist");
    assert_eq!(stats.isolates_total, 1, "the isolate is not retired");
    service.shutdown().await.expect("runtime shuts down");
}

#[tokio::test]
#[serial]
async fn invoke_stream_delivers_chunked_response_body() {
    let service = test_service(test_pool_config(1, 1, 4)).await;

    service
        .deploy(
            "streaming".to_string(),
            r#"
export default {
  async fetch() {
    return new Response(new ReadableStream({
      start(controller) {
        controller.enqueue("hel");
        controller.enqueue("lo");
        controller.close();
      }
    }), { status: 201, headers: [["x-mode", "stream"]] });
  },
};
"#
            .to_string(),
        )
        .await
        .expect("deploy should succeed");

    let mut output = service
        .invoke_stream("streaming".to_string(), test_invocation())
        .await
        .expect("invoke stream should succeed");
    assert_eq!(output.status, 201);
    assert!(
        output
            .headers
            .iter()
            .any(|(name, value)| name == "x-mode" && value == "stream")
    );

    let mut body = Vec::new();
    while let Some(chunk) = output.body.recv().await {
        body.extend_from_slice(&chunk.expect("chunk should be ok"));
    }
    assert_eq!(String::from_utf8(body).expect("utf8"), "hello");
}

#[tokio::test]
#[serial]
async fn invoke_stream_delivers_binary_response_chunks() {
    let service = test_service(test_pool_config(1, 1, 4)).await;

    service
        .deploy(
            "binary-streaming".to_string(),
            r#"
export default {
  async fetch() {
    return new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array([0, 255, 1]));
        controller.enqueue(new Uint8Array([2, 128, 3]));
        controller.close();
      }
    }), { status: 206, headers: [["content-type", "application/octet-stream"]] });
  },
};
"#
            .to_string(),
        )
        .await
        .expect("deploy should succeed");

    let mut output = service
        .invoke_stream("binary-streaming".to_string(), test_invocation())
        .await
        .expect("invoke stream should succeed");
    assert_eq!(output.status, 206);

    let mut body = Vec::new();
    while let Some(chunk) = output.body.recv().await {
        body.extend_from_slice(&chunk.expect("chunk should be ok"));
    }
    assert_eq!(body, vec![0, 255, 1, 2, 128, 3]);
}

#[tokio::test]
#[serial]
async fn invoke_stream_body_drop_cancels_running_request() {
    let service = test_service(RuntimeConfig {
        min_isolates: 1,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 1,
        max_queue_wait: Duration::from_secs(5),
        idle_ttl: Duration::from_secs(5),
        scale_tick: Duration::from_millis(20),
        queue_warn_thresholds: vec![10],
        ..RuntimeConfig::default()
    })
    .await;

    service
        .deploy(
            "drop-stream".to_string(),
            r#"
export default {
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/stream") {
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue("first");
        }
      }));
    }
    return new Response("ok");
  },
};
"#
            .to_string(),
        )
        .await
        .expect("deploy should succeed");

    let mut output = service
        .invoke_stream(
            "drop-stream".to_string(),
            test_invocation_with_path("/stream", "drop-stream-start"),
        )
        .await
        .expect("stream should start");
    let first = timeout(Duration::from_secs(2), output.body.recv())
        .await
        .expect("first chunk should arrive")
        .expect("body should still be open")
        .expect("first chunk should be ok");
    assert_eq!(String::from_utf8(first.to_vec()).expect("utf8"), "first");

    drop(output);

    let followup = timeout(
        Duration::from_secs(3),
        service.invoke(
            "drop-stream".to_string(),
            test_invocation_with_path("/ok", "drop-stream-followup"),
        ),
    )
    .await
    .expect("body drop should cancel the stream and free the isolate")
    .expect("followup invoke should succeed");
    assert_eq!(String::from_utf8(followup.body).expect("utf8"), "ok");
}

#[tokio::test]
#[serial]
async fn invoke_stream_propagates_response_body_error() {
    let service = test_service(test_pool_config(1, 1, 1)).await;

    service
        .deploy(
            "error-stream".to_string(),
            r#"
export default {
  async fetch() {
    let count = 0;
    return new Response(new ReadableStream({
      pull(controller) {
        if (count === 0) {
          count++;
          controller.enqueue("first");
          return;
        }
        controller.error(new Error("stream failed"));
      }
    }));
  },
};
"#
            .to_string(),
        )
        .await
        .expect("deploy should succeed");

    let mut output = service
        .invoke_stream("error-stream".to_string(), test_invocation())
        .await
        .expect("stream should start");
    let first = timeout(Duration::from_secs(2), output.body.recv())
        .await
        .expect("first chunk should arrive")
        .expect("body should still be open")
        .expect("first chunk should be ok");
    assert_eq!(String::from_utf8(first.to_vec()).expect("utf8"), "first");

    let error = timeout(Duration::from_secs(2), output.body.recv())
        .await
        .expect("stream error should arrive")
        .expect("body should deliver an error")
        .expect_err("second body item should be an error");
    assert!(
        error.to_string().contains("stream failed"),
        "stream error should include original message: {error}"
    );
}

#[tokio::test]
#[serial]
async fn invoke_with_request_body_stream_delivers_chunks_to_worker() {
    let service = test_service(test_pool_config(1, 1, 1)).await;

    service
        .deploy(
            "streaming-body".to_string(),
            streaming_request_body_worker(),
        )
        .await
        .expect("deploy should succeed");

    let (tx, rx) = mpsc::channel(4);
    let mut request = test_invocation();
    request.method = "POST".to_string();
    request.request_id = "streaming-body-request".to_string();

    let invoke_task = {
        let service = service.clone();
        tokio::spawn(async move {
            service
                .invoke_with_request_body("streaming-body".to_string(), request, Some(rx))
                .await
        })
    };

    tx.send(Ok(Bytes::from_static(b"hel")))
        .await
        .expect("first body chunk should send");
    tx.send(Ok(Bytes::from_static(b"lo")))
        .await
        .expect("second body chunk should send");
    drop(tx);

    let output = invoke_task
        .await
        .expect("join")
        .expect("invoke should succeed");
    assert_eq!(String::from_utf8(output.body).expect("utf8"), "hello");
}

#[tokio::test]
#[serial]
async fn blob_url_reads_are_local_to_the_creating_isolate() {
    let service = test_service(test_pool_config(1, 1, 1)).await;
    service
        .deploy(
            "blob-owner".into(),
            r#"
        export default { fetch() {
          return new Response(URL.createObjectURL(new Blob(["local"])));
        } };
    "#
            .into(),
        )
        .await
        .unwrap();
    let url = service
        .invoke("blob-owner".into(), test_invocation())
        .await
        .unwrap()
        .body;
    service
        .deploy(
            "blob-reader".into(),
            r#"
        export default { async fetch(request) {
          const url = await request.text();
          try { return new Response(await (await fetch(url)).text()); }
          catch (e) { return new Response(e.name); }
        } };
    "#
            .into(),
        )
        .await
        .unwrap();
    let request = WorkerInvocation {
        method: "POST".into(),
        body: url,
        ..test_invocation()
    };
    let result = service.invoke("blob-reader".into(), request).await.unwrap();
    assert_eq!(result.body, b"TypeError");
}

#[tokio::test]
async fn packed_post_bodies_handle_inline_utf8_empty_bom_binary_and_large_payloads() {
    let service = test_service(RuntimeConfig::default()).await;
    service
        .deploy(
            "post-echo".into(),
            r#"
        export default {
          async fetch(request) {
            const url = new URL(request.url);
            if (url.pathname === "/json") {
              const copy = request.clone();
              const data = await request.json();
              const rawBytes = await copy.bytes();
              return Response.json({ data, byteLen: rawBytes.byteLength });
            }
            if (url.pathname === "/text-and-bytes") {
              const copy = request.clone();
              const text = await request.text();
              const bytes = Array.from(await copy.bytes());
              return Response.json({ text, bytes });
            }
            if (url.pathname === "/empty") {
              return Response.json({ hasBody: request.body !== null, text: await request.text() });
            }
            if (url.pathname === "/stream") {
              const reader = request.body.getReader();
              let total = 0;
              while (true) {
                const { done, value } = await reader.read();
                if (done) break;
                total += value.byteLength;
              }
              return Response.json({ total });
            }
            return new Response("not found", { status: 404 });
          }
        };
    "#
            .into(),
        )
        .await
        .unwrap();

    // 1. Small UTF-8 JSON body (inline fast path) + clone + bytes()
    let json_payload = "{\"id\":42,\"name\":\"café\"}".as_bytes().to_vec();
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/json".into(),
                body: json_payload.clone(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(parsed["data"]["id"], 42);
    assert_eq!(parsed["data"]["name"], "café");
    assert_eq!(parsed["byteLen"], json_payload.len());

    // 2. Empty POST body
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/empty".into(),
                body: Vec::new(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(parsed["hasBody"], false);
    assert_eq!(parsed["text"], "");

    // 3. UTF-8 BOM body: text() strips BOM while bytes() preserves exact bytes
    let bom_body = b"\xEF\xBB\xBFhello".to_vec();
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/text-and-bytes".into(),
                body: bom_body.clone(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(parsed["text"], "hello");
    assert_eq!(parsed["bytes"].as_array().unwrap().len(), bom_body.len());

    // 4. Invalid UTF-8 binary body (falls back to prepared bytes handle)
    let bin_body = vec![0xff, 0xfe, 0x00, 0x80];
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/text-and-bytes".into(),
                body: bin_body.clone(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(
        parsed["bytes"].as_array().unwrap(),
        &vec![
            serde_json::json!(255),
            serde_json::json!(254),
            serde_json::json!(0),
            serde_json::json!(128)
        ]
    );

    // 5. Large (> 16 KiB) UTF-8 body + ReadableStream consumption on inline UTF-8 body
    let large_body = "x".repeat(24 * 1024).into_bytes();
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/stream".into(),
                body: large_body.clone(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(parsed["total"], large_body.len());

    let small_stream_body = "hello-stream-body".as_bytes().to_vec();
    let res = service
        .invoke(
            "post-echo".into(),
            WorkerInvocation {
                method: "POST".into(),
                url: "http://post-echo.test/stream".into(),
                body: small_stream_body.clone(),
                ..test_invocation()
            },
        )
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&res.body).unwrap();
    assert_eq!(parsed["total"], small_stream_body.len());

    service.shutdown().await.unwrap();
}
