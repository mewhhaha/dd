//! The Cache API: the default cache, named caches kept apart per worker, and the
//! capacity they share.
use super::*;

#[tokio::test]
#[serial]
async fn cache_default_reuses_response() {
    let service = test_service(test_pool_config(1, 1, 1)).await;

    service
        .deploy("cache".to_string(), cache_worker("default", "cache"))
        .await
        .expect("deploy should succeed");

    let one = service
        .invoke(
            "cache".to_string(),
            test_invocation_with_path("/", "cache-one"),
        )
        .await
        .expect("first invoke should succeed");
    let two = service
        .invoke(
            "cache".to_string(),
            test_invocation_with_path("/", "cache-two"),
        )
        .await
        .expect("second invoke should succeed");

    assert_eq!(String::from_utf8(one.body).expect("utf8"), "cache:1");
    assert_eq!(String::from_utf8(two.body).expect("utf8"), "cache:1");
}

#[tokio::test]
#[serial]
async fn cache_names_are_isolated_by_worker() {
    let service = test_service(serial_runtime_config()).await;

    service
        .deploy("cache-owner-a".to_string(), cache_worker("shared", "A"))
        .await
        .expect("deploy a should succeed");
    service
        .deploy("cache-owner-b".to_string(), cache_worker("shared", "B"))
        .await
        .expect("deploy b should succeed");

    let a = service
        .invoke(
            "cache-owner-a".to_string(),
            test_invocation_with_path("/", "cache-owner-a-1"),
        )
        .await
        .expect("worker a should succeed");
    let b = service
        .invoke(
            "cache-owner-b".to_string(),
            test_invocation_with_path("/", "cache-owner-b-1"),
        )
        .await
        .expect("worker b should succeed");

    assert_eq!(String::from_utf8(a.body).expect("utf8"), "A:1");
    assert_eq!(String::from_utf8(b.body).expect("utf8"), "B:1");
}

#[tokio::test]
#[serial]
async fn named_caches_share_global_capacity_budget() {
    let service = test_service(RuntimeConfig {
        min_isolates: 1,
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 1,
        idle_ttl: Duration::from_secs(5),
        scale_tick: Duration::from_millis(50),
        queue_warn_thresholds: vec![10],
        cache_max_entries: 1,
        ..RuntimeConfig::default()
    })
    .await;

    service
        .deploy("worker-a".to_string(), cache_worker("cache-a", "A"))
        .await
        .expect("deploy a should succeed");
    service
        .deploy("worker-b".to_string(), cache_worker("cache-b", "B"))
        .await
        .expect("deploy b should succeed");

    let a1 = service
        .invoke(
            "worker-a".to_string(),
            test_invocation_with_path("/", "a-1"),
        )
        .await
        .expect("a1 should succeed");
    let b1 = service
        .invoke(
            "worker-b".to_string(),
            test_invocation_with_path("/", "b-1"),
        )
        .await
        .expect("b1 should succeed");
    let a2 = service
        .invoke(
            "worker-a".to_string(),
            test_invocation_with_path("/", "a-2"),
        )
        .await
        .expect("a2 should succeed");

    assert_eq!(String::from_utf8(a1.body).expect("utf8"), "A:1");
    assert_eq!(String::from_utf8(b1.body).expect("utf8"), "B:1");
    assert_eq!(String::from_utf8(a2.body).expect("utf8"), "A:2");
}

#[tokio::test]
#[serial]
async fn hot_cache_request_keeps_headers_lazy_and_materializes_escaped_response() {
    let service = test_service(test_pool_config(1, 1, 1)).await;
    let worker = "cache-hot-request";
    service
        .deploy(
            worker.to_owned(),
            r#"
let saved;
export default {
  async fetch(request) {
    const cache = caches.default;
    const key = "https://example.com/cached";
    if (request.url.endsWith("/seed")) {
      await cache.put(key, new Response("cached", {
        status: 201,
        headers: { "cache-control": "max-age=3600", "x-test": "present" },
      }));
      await (await cache.match(key)).text();
      return new Response("seeded");
    }
    if (request.url.endsWith("/hold")) {
      saved = await cache.match(new Request(key));
      const hit = __dd_internals.dd.tryPeekCachedPreparedResponse(saved);
      const bypass = await cache.match(new Request(key, {
        headers: { "cache-control": "no-cache" },
      }));
      return Response.json({ prepared: hit?.cacheHitHandle > 0, bypass: bypass === undefined });
    }
    const copy = saved.clone();
    return Response.json([saved.status, copy.headers.get("x-test"), await copy.text()]);
  },
};
"#
            .to_owned(),
        )
        .await
        .expect("deploy hot cache worker");
    for (path, expected) in [
        ("/seed", "seeded"),
        ("/hold", r#"{"prepared":true,"bypass":true}"#),
        ("/inspect", r#"[201,"present","cached"]"#),
    ] {
        let response = service
            .invoke(worker.to_owned(), test_invocation_with_path(path, path))
            .await
            .expect("invoke hot cache worker");
        assert_eq!(response.status, 200);
        assert_eq!(response.body, expected.as_bytes());
    }
}
