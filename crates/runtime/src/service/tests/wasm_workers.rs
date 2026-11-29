use super::*;
use crate::IoHibernationStorage;

fn test_store_dir(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("dd-{tag}-{}", Uuid::new_v4()))
}

fn push_leb_u32(out: &mut Vec<u8>, mut val: u32) {
    loop {
        let mut byte = (val & 0x7f) as u8;
        val >>= 7;
        if val != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if val == 0 {
            break;
        }
    }
}

fn push_section(wasm: &mut Vec<u8>, id: u8, payload: &[u8]) {
    wasm.push(id);
    push_leb_u32(wasm, payload.len() as u32);
    wasm.extend_from_slice(payload);
}

fn push_name(out: &mut Vec<u8>, name: &str) {
    push_leb_u32(out, name.len() as u32);
    out.extend_from_slice(name.as_bytes());
}

/// Pure-Wasm `dd_handle` worker:
/// - imports `dd::log`
/// - maintains persistent mutable `i32` hit counter `g0`
/// - if the request body starts with `b'S'`, computes a long, finite checksum in registers
/// - otherwise logs request body and returns `[b'0' + hits, b':', ...body]`
fn pure_wasm_handle_worker() -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    let types = [
        3, 0x60, 2, 0x7f, 0x7f, 0, // 0: (i32, i32) -> ()
        0x60, 1, 0x7f, 1, 0x7f, // 1: (i32) -> (i32)
        0x60, 2, 0x7f, 0x7f, 1, 0x7e, // 2: (i32, i32) -> (i64)
    ];
    push_section(&mut wasm, 1, &types);

    let mut imports = vec![1];
    push_name(&mut imports, "dd");
    push_name(&mut imports, "log");
    imports.extend_from_slice(&[0x00, 0]);
    push_section(&mut wasm, 2, &imports);

    // fn 1 = dd_alloc, fn 2 = dd_handle
    push_section(&mut wasm, 3, &[2, 1, 2]);
    push_section(&mut wasm, 5, &[1, 0x01, 1, 4]);
    push_section(&mut wasm, 6, &[1, 0x7f, 0x01, 0x41, 0, 0x0b]);

    let mut exports = vec![3];
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0]);
    push_name(&mut exports, "dd_alloc");
    exports.extend_from_slice(&[0x00, 1]);
    push_name(&mut exports, "dd_handle");
    exports.extend_from_slice(&[0x00, 2]);
    push_section(&mut wasm, 7, &exports);

    let fn_alloc = [0, 0x41, 0x80, 0x02, 0x0b];
    let mut fn_handle = vec![1, 2, 0x7f]; // i=2, out_len=3
    fn_handle.extend_from_slice(&[
        0x20, 1, 0x41, 0, 0x4b, 0x04, 0x40, 0x20, 0, 0x2d, 0, 0, 0x41, 0xd3, 0x00, 0x46, 0x04,
        0x40, 0x41, // if the first byte is 'S': i32.const 2^30
    ]);
    push_leb_u32(&mut fn_handle, 1 << 30);
    fn_handle.extend_from_slice(&[
        0x21, 2, 0x03, 0x40, // local.set counter; loop
        0x20, 3, 0x41, 33, 0x6c, 0x20, 2, 0x73, 0x21, 3, // hash = hash * 33 ^ counter
        0x20, 2, 0x41, 1, 0x6b, 0x22, 2, 0x0d, 0, 0x0b, // br_if loop (--counter)
        0x41, 0, 0x20, 3, 0x36, 2, 0, // store the checksum after the loop
        0x0b, 0x0b,
    ]);
    fn_handle.extend_from_slice(&[0x23, 0, 0x41, 1, 0x6a, 0x24, 0]);
    fn_handle.extend_from_slice(&[0x20, 0, 0x20, 1, 0x10, 0]);
    fn_handle.extend_from_slice(&[0x41, 0x80, 0x20, 0x41, 48, 0x23, 0, 0x6a, 0x3a, 0, 0]);
    fn_handle.extend_from_slice(&[0x41, 0x81, 0x20, 0x41, 58, 0x3a, 0, 0]);
    fn_handle.extend_from_slice(&[
        0x02, 0x40, 0x03, 0x40, 0x20, 2, 0x20, 1, 0x4f, 0x0d, 1, 0x41, 0x82, 0x20, 0x20, 2, 0x6a,
        0x20, 0, 0x20, 2, 0x6a, 0x2d, 0, 0, 0x3a, 0, 0, 0x20, 2, 0x41, 1, 0x6a, 0x21, 2, 0x0c, 0,
        0x0b, 0x0b,
    ]);
    fn_handle.extend_from_slice(&[0x20, 1, 0x41, 2, 0x6a, 0x21, 3]);
    fn_handle.extend_from_slice(&[0x42, 0x80, 0x20, 0x20, 3, 0xad, 0x42, 32, 0x86, 0x84, 0x0b]);

    let mut code = vec![2];
    push_leb_u32(&mut code, fn_alloc.len() as u32);
    code.extend_from_slice(&fn_alloc);
    push_leb_u32(&mut code, fn_handle.len() as u32);
    code.extend_from_slice(&fn_handle);
    push_section(&mut wasm, 10, &code);
    wasm
}

/// Pure-Wasm `dd_fetch` HTTP worker:
/// returns HTTP 201 with header `x-engine: pure-wasm` and body `wasm:<body_len_digit>`.
fn pure_wasm_fetch_worker(status: u32) -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    let types = [
        2, 0x60, 1, 0x7f, 1, 0x7f, // 0: dd_alloc
        0x60, 2, 0x7f, 0x7f, 1, 0x7e, // 1: dd_fetch
    ];
    push_section(&mut wasm, 1, &types);
    push_section(&mut wasm, 3, &[2, 0, 1]);
    push_section(&mut wasm, 5, &[1, 0x01, 1, 4]);

    let mut exports = vec![3];
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0]);
    push_name(&mut exports, "dd_alloc");
    exports.extend_from_slice(&[0x00, 0]);
    push_name(&mut exports, "dd_fetch");
    exports.extend_from_slice(&[0x00, 1]);
    push_section(&mut wasm, 7, &exports);

    // Pre-seed response frame at offset 4096 via data segment:
    // status=201, headers_count=1, body_len=6
    // header 0: key="x-engine"(8), val="pure-wasm"(9)
    // body: "wasm:0" (byte at 4096+37+5 is patched with '0' + req_body_len)
    let mut frame = Vec::new();
    frame.extend_from_slice(&status.to_le_bytes());
    frame.extend_from_slice(&1u32.to_le_bytes());
    frame.extend_from_slice(&6u32.to_le_bytes());
    frame.extend_from_slice(&8u32.to_le_bytes());
    frame.extend_from_slice(&9u32.to_le_bytes());
    frame.extend_from_slice(b"x-engine");
    frame.extend_from_slice(b"pure-wasm");
    let body_digit_offset = 4096 + frame.len() + 5;
    frame.extend_from_slice(b"wasm:0");
    let frame_len = frame.len() as u32;

    let fn_alloc = [0, 0x41, 0x80, 0x02, 0x0b];
    // fn_fetch(req_ptr=0, req_len=1):
    // patch mem[body_digit_offset] = '0' + i32.load(req_ptr + 12)
    let mut fn_fetch = vec![0];
    fn_fetch.push(0x41);
    push_leb_i32(&mut fn_fetch, body_digit_offset as i32);
    fn_fetch.extend_from_slice(&[0x41, 48, 0x20, 0, 0x28, 2, 12, 0x6a, 0x3a, 0, 0]);
    // return 4096 | (frame_len << 32)
    fn_fetch.extend_from_slice(&[0x42, 0x80, 0x20, 0x42]);
    push_leb_i64(&mut fn_fetch, i64::from(frame_len));
    fn_fetch.extend_from_slice(&[0x42, 32, 0x86, 0x84, 0x0b]);

    let mut code = vec![2];
    push_leb_u32(&mut code, fn_alloc.len() as u32);
    code.extend_from_slice(&fn_alloc);
    push_leb_u32(&mut code, fn_fetch.len() as u32);
    code.extend_from_slice(&fn_fetch);
    push_section(&mut wasm, 10, &code);

    // Data section: active segment at memory 0 offset 4096
    let mut data_sec = vec![1, 0x00, 0x41, 0x80, 0x20, 0x0b];
    push_leb_u32(&mut data_sec, frame.len() as u32);
    data_sec.extend_from_slice(&frame);
    push_section(&mut wasm, 11, &data_sec);
    wasm
}

fn push_leb_i32(out: &mut Vec<u8>, mut val: i32) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        let done = (val == 0 && (byte & 0x40) == 0) || (val == -1 && (byte & 0x40) != 0);
        out.push(if done { byte } else { byte | 0x80 });
        if done {
            break;
        }
    }
}

fn push_leb_i64(out: &mut Vec<u8>, mut val: i64) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        let done = (val == 0 && (byte & 0x40) == 0) || (val == -1 && (byte & 0x40) != 0);
        out.push(if done { byte } else { byte | 0x80 });
        if done {
            break;
        }
    }
}

/// Stateful guest Wasm module for JS `CompiledWasm` server-module + AOT memory test.
fn js_guest_adder_wasm() -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
    push_section(&mut wasm, 1, &[1, 0x60, 1, 0x7f, 1, 0x7f]);
    push_section(&mut wasm, 3, &[1, 0]);
    push_section(&mut wasm, 5, &[1, 0x01, 1, 4]);
    push_section(&mut wasm, 6, &[1, 0x7f, 0x01, 0x41, 5, 0x0b]);
    let mut exports = vec![3];
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0]);
    push_name(&mut exports, "acc");
    exports.extend_from_slice(&[0x03, 0]);
    push_name(&mut exports, "add");
    exports.extend_from_slice(&[0x00, 0]);
    push_section(&mut wasm, 7, &exports);
    let fn0 = [0, 0x23, 0, 0x20, 0, 0x6a, 0x24, 0, 0x23, 0, 0x0b];
    let mut code = vec![1];
    push_leb_u32(&mut code, fn0.len() as u32);
    code.extend_from_slice(&fn0);
    push_section(&mut wasm, 10, &code);
    wasm
}

#[tokio::test]
async fn pure_wasm_handle_worker_deploy_stream_console_and_hibernate() {
    let store_dir = test_store_dir("pure-wasm-handle");
    let service = RuntimeService::start(RuntimeServiceConfig {
        runtime: RuntimeConfig {
            min_isolates: 0,
            prewarm_workers: vec!["wasm-echo".into()],
            max_isolates_per_worker: 1,
            max_inflight_per_isolate: 1,
            io_hibernate_after: Some(Duration::from_millis(80)),
            io_hibernate_storage: IoHibernationStorage::Memory,
            ..RuntimeConfig::default()
        },
        storage: RuntimeStorageConfig {
            store_dir: store_dir.clone(),
            ..RuntimeStorageConfig::default()
        },
    })
    .await
    .expect("start service");

    let mut console_rx = service.subscribe_console();
    service
        .deploy_wasm("wasm-echo".to_string(), pure_wasm_handle_worker())
        .await
        .expect("deploy pure wasm worker");
    assert_eq!(
        service
            .stats("wasm-echo".to_string())
            .await
            .unwrap()
            .isolates_total,
        1
    );

    // 1. Buffered invoke
    let out1 = service
        .invoke(
            "wasm-echo".to_string(),
            WorkerInvocation {
                method: "POST".to_string(),
                url: "https://example.com/compute".to_string(),
                headers: vec![],
                body: b"ping".to_vec(),
                request_id: "pw-1".to_string(),
            },
        )
        .await
        .expect("invoke 1");
    assert_eq!(out1.status, 200);
    assert_eq!(out1.body, b"1:ping");

    let logged = timeout(Duration::from_secs(2), console_rx.recv())
        .await
        .expect("console recv timeout")
        .expect("console line");
    assert_eq!(logged.worker, "wasm-echo");
    assert_eq!(logged.message, "ping");

    // 2. Wait for automatic idle zstd hibernation of the pure-Wasm isolate!
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let stats = service.stats("wasm-echo".to_string()).await.expect("stats");
        if stats.hibernated_isolates == 1 {
            assert!(
                stats.hibernated_bytes > 0 && stats.hibernated_bytes < 16 * 1024,
                "expected tiny pure-Wasm hibernation image, got {} bytes",
                stats.hibernated_bytes
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "pure-Wasm isolate did not hibernate"
        );
        sleep(Duration::from_millis(20)).await;
    }

    // 3. Streaming invoke wakes the hibernated pure-Wasm isolate & preserves hit counter!
    let mut stream = service
        .invoke_stream(
            "wasm-echo".to_string(),
            WorkerInvocation {
                method: "POST".to_string(),
                url: "https://example.com/stream".to_string(),
                headers: vec![],
                body: b"pong".to_vec(),
                request_id: "pw-2".to_string(),
            },
        )
        .await
        .expect("invoke_stream 2");
    assert_eq!(stream.status, 200);
    let mut body = Vec::new();
    while let Some(chunk) = stream.body.recv().await {
        body.extend_from_slice(&chunk.expect("chunk"));
    }
    assert_eq!(body, b"2:pong");

    let stats = service.stats("wasm-echo".to_string()).await.expect("stats");
    assert_eq!(stats.hibernated_isolates, 0);
    assert!(stats.hibernate_count >= 1);
    assert!(stats.wake_count >= 1);

    let _ = std::fs::remove_dir_all(&store_dir);
}

#[tokio::test]
async fn pure_wasm_fetch_worker_service_binding_and_restore_from_disk() {
    let store_dir = test_store_dir("pure-wasm-fetch");
    let storage = RuntimeStorageConfig {
        store_dir: store_dir.clone(),
        worker_store_enabled: true,
        ..RuntimeStorageConfig::default()
    };
    let runtime_cfg = RuntimeConfig {
        min_isolates: 0,
        max_isolates_per_worker: 2,
        io_hibernate_after: None,
        ..RuntimeConfig::default()
    };

    let service = RuntimeService::start(RuntimeServiceConfig {
        runtime: runtime_cfg.clone(),
        storage: storage.clone(),
    })
    .await
    .expect("start service 1");

    service
        .deploy_wasm_with_config(
            "wasm-compute".to_string(),
            pure_wasm_fetch_worker(201),
            DeployConfig {
                public: true,
                ..DeployConfig::default()
            },
        )
        .await
        .expect("deploy pure wasm fetch worker");

    // JS gateway worker calls the pure-Wasm worker via zero-network in-process Service binding!
    service
        .deploy_with_config(
            "js-gateway".to_string(),
            r#"
            export default {
              async fetch(req, env) {
                const res = await env.COMPUTE.fetch("http://compute/run", {
                  method: "POST",
                  body: "hello",
                });
                const text = await res.text();
                return new Response(`${res.status}|${res.headers.get("x-engine")}|${text}`);
              }
            };
            "#
            .to_string(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "COMPUTE".to_string(),
                    service: "wasm-compute".to_string(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("deploy js gateway");

    let out = service
        .invoke(
            "js-gateway".to_string(),
            WorkerInvocation {
                method: "GET".to_string(),
                url: "https://example.com/".to_string(),
                headers: vec![],
                body: vec![],
                request_id: "gw-1".to_string(),
            },
        )
        .await
        .expect("invoke js gateway");
    assert_eq!(out.status, 200);
    assert_eq!(String::from_utf8_lossy(&out.body), "201|pure-wasm|wasm:5");

    // Restart RuntimeService from SQLite ControlStore and verify the pure-Wasm worker restores!
    drop(service);
    let restored = RuntimeService::start(RuntimeServiceConfig {
        runtime: runtime_cfg,
        storage,
    })
    .await
    .expect("restart service");

    let out2 = restored
        .invoke(
            "wasm-compute".to_string(),
            WorkerInvocation {
                method: "POST".to_string(),
                url: "https://example.com/".to_string(),
                headers: vec![],
                body: b"abc".to_vec(),
                request_id: "pw-restored".to_string(),
            },
        )
        .await
        .expect("invoke restored pure wasm");
    assert_eq!(out2.status, 201);
    assert!(
        out2.headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("x-engine") && v == "pure-wasm")
    );
    assert_eq!(String::from_utf8_lossy(&out2.body), "wasm:3");

    let _ = std::fs::remove_dir_all(&store_dir);
}

#[tokio::test]
async fn pure_wasm_worker_timeout_terminates_and_recovers() {
    let store_dir = test_store_dir("pure-wasm-timeout");
    let service = RuntimeService::start(RuntimeServiceConfig {
        runtime: RuntimeConfig {
            min_isolates: 0,
            max_isolates_per_worker: 1,
            max_inflight_per_isolate: 1,
            request_wall_timeout: Duration::from_millis(120),
            scale_tick: Duration::from_secs(10),
            io_hibernate_after: None,
            ..RuntimeConfig::default()
        },
        storage: RuntimeStorageConfig {
            store_dir: store_dir.clone(),
            ..RuntimeStorageConfig::default()
        },
    })
    .await
    .expect("start service");

    service
        .deploy_wasm("wasm-spin".to_string(), pure_wasm_handle_worker())
        .await
        .expect("deploy spin worker");

    let err = timeout(
        Duration::from_secs(3),
        service.invoke(
            "wasm-spin".to_string(),
            WorkerInvocation {
                method: "POST".to_string(),
                url: "https://example.com/".to_string(),
                headers: vec![],
                body: b"SPIN".to_vec(),
                request_id: "spin-1".to_string(),
            },
        ),
    )
    .await
    .expect("the request deadline must fire before the scaling tick")
    .expect_err("spin request must time out");
    assert_eq!(err.kind(), ErrorKind::Runtime, "unexpected error: {err:?}");

    // Next normal request spawns a fresh pure-Wasm isolate and succeeds!
    let ok = service
        .invoke(
            "wasm-spin".to_string(),
            WorkerInvocation {
                method: "POST".to_string(),
                url: "https://example.com/".to_string(),
                headers: vec![],
                body: b"alive".to_vec(),
                request_id: "spin-2".to_string(),
            },
        )
        .await
        .expect("recovery request must succeed");
    assert_eq!(ok.status, 200);
    assert_eq!(ok.body, b"1:alive");

    let _ = std::fs::remove_dir_all(&store_dir);
}

#[tokio::test]
async fn js_worker_aot_webassembly_survives_automatic_io_hibernation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut req_buf = [0u8; 512];
            let _ = stream.read(&mut req_buf).await;
            let _ = gate_rx.await;
            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n7777";
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let store_dir = test_store_dir("js-aot-wasm-hib");
    let service = RuntimeService::start(RuntimeServiceConfig {
        runtime: RuntimeConfig {
            min_isolates: 0,
            max_isolates_per_worker: 1,
            max_inflight_per_isolate: 1,
            io_hibernate_after: Some(Duration::from_millis(80)),
            io_hibernate_storage: IoHibernationStorage::Memory,
            ..RuntimeConfig::default()
        },
        storage: RuntimeStorageConfig {
            store_dir: store_dir.clone(),
            ..RuntimeStorageConfig::default()
        },
    })
    .await
    .expect("start service");

    let wasm_b64 = base64::engine::general_purpose::STANDARD.encode(js_guest_adder_wasm());
    let worker_src = format!(
        r#"
        import wasmMod from "./adder.wasm";
        const inst = new WebAssembly.Instance(wasmMod);
        export default {{
          async fetch() {{
            const before = inst.exports.add(10); // 5 -> 15
            inst.exports.memory.write(16, new Uint8Array([9, 8, 7]));
            const res = await fetch("http://{addr}/slow");
            const body = await res.text();
            const after = inst.exports.add(20); // 15 -> 35
            const mem = Array.from(inst.exports.memory.read(16, 3)).join(",");
            return new Response(`${{before}}|${{body}}|${{after}}|${{mem}}`);
          }}
        }};
        "#
    );

    service
        .deploy_with_bundle_config_lifecycle_and_server_modules(
            "js-wasm-hib".to_string(),
            worker_src,
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{addr}")],
                ..DeployConfig::default()
            },
            vec![],
            vec![DeployServerModule {
                path: "adder.wasm".to_string(),
                kind: DeployServerModuleKind::CompiledWasm,
                content_base64: wasm_b64,
            }],
            None,
            false,
        )
        .await
        .expect("deploy js worker with CompiledWasm");

    let svc = service.clone();
    let invoke_task = tokio::spawn(async move {
        svc.invoke(
            "js-wasm-hib".to_string(),
            WorkerInvocation {
                method: "GET".to_string(),
                url: "https://example.com/".to_string(),
                headers: vec![],
                body: vec![],
                request_id: "jsw-1".to_string(),
            },
        )
        .await
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let stats = service
            .stats("js-wasm-hib".to_string())
            .await
            .expect("stats");
        if stats.hibernated_isolates == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "JS worker with AOT WebAssembly instance did not hibernate"
        );
        sleep(Duration::from_millis(20)).await;
    }

    let _ = gate_tx.send(());
    let out = invoke_task
        .await
        .expect("join")
        .expect("invoke must succeed after wake");
    assert_eq!(out.status, 200);
    assert_eq!(String::from_utf8_lossy(&out.body), "15|7777|35|9,8,7");

    let _ = server.await;
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[tokio::test]
#[serial]
async fn pure_wasm_suppresses_head_and_null_status_bytes_on_both_outputs() {
    let service = test_service(RuntimeConfig {
        max_response_body_bytes: 1,
        ..RuntimeConfig::default()
    })
    .await;
    for (status, method) in [
        (201, "HEAD"),
        (101, "GET"),
        (204, "GET"),
        (205, "GET"),
        (304, "GET"),
    ] {
        let worker = format!("wasm-{status}");
        service
            .deploy_wasm(worker.clone(), pure_wasm_fetch_worker(status))
            .await
            .unwrap();
        let req = WorkerInvocation {
            method: method.into(),
            ..test_invocation()
        };
        let output = service.invoke(worker.clone(), req.clone()).await.unwrap();
        assert_eq!(u32::from(output.status), status);
        assert!(output.body.is_empty());
        let mut output = service.invoke_stream(worker, req).await.unwrap();
        assert_eq!(u32::from(output.status), status);
        assert!(output.body.recv().await.is_none());
    }
    let oversized = service
        .invoke("wasm-201".into(), test_invocation())
        .await
        .unwrap_err();
    assert!(
        oversized.to_string().contains("exceeds limit"),
        "{oversized}"
    );
    service.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn canceling_a_service_invocation_releases_the_wasm_child() {
    let service = test_service(RuntimeConfig {
        max_isolates_per_worker: 1,
        max_inflight_per_isolate: 1,
        request_wall_timeout: Duration::from_secs(20),
        ..RuntimeConfig::default()
    })
    .await;
    service
        .deploy_wasm("child".into(), pure_wasm_handle_worker())
        .await
        .unwrap();
    service
        .deploy_with_config(
            "parent".into(),
            r#"export default {
                fetch(_, env) {
                    return env.CHILD.fetch("http://child/", { method: "POST", body: "SPIN" });
                }
            }"#
            .into(),
            DeployConfig {
                bindings: vec![DeployBinding::Service {
                    binding: "CHILD".into(),
                    service: "child".into(),
                }],
                ..DeployConfig::default()
            },
        )
        .await
        .unwrap();
    let caller = service.clone();
    let pending =
        tokio::spawn(async move { caller.invoke("parent".into(), test_invocation()).await });
    poll_until(
        Duration::from_secs(4),
        Duration::from_millis(10),
        || async { service.stats("child".into()).await.unwrap().inflight_total == 1 },
    )
    .await
    .unwrap();
    pending.abort();
    let _ = pending.await;
    let recovered = timeout(
        Duration::from_secs(4),
        service.invoke(
            "child".into(),
            WorkerInvocation {
                method: "POST".into(),
                body: b"ok".to_vec(),
                ..test_invocation()
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(recovered.body, b"1:ok");
    service.shutdown().await.unwrap();
}
