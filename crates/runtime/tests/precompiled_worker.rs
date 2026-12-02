//! Two-phase test. Build `cargo build --locked -p cli` first, then run
//! `cargo test --locked -p runtime --no-default-features --features embed-bootstrap
//! --test precompiled_worker` using the same target directory.
//! Set DD_TEST_CLI to use a compiler-enabled CLI built elsewhere.

#![cfg(not(feature = "js-compiler"))]

use base64::{Engine as _, engine::general_purpose::STANDARD};
use common::{DeployRequest, DeployServerModuleKind, ErrorKind, WorkerInvocation, WorkerOutput};
use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(30);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dd-precompiled-{}", Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, content: impl AsRef<[u8]>) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn package(name: &str, script: &Path, args: &[&str]) -> DeployRequest {
    let cli = std::env::var_os("DD_TEST_CLI")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            // The integration binary is in the profile's deps directory.
            std::env::current_exe()
                .unwrap()
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("cli")
                .with_extension(std::env::consts::EXE_EXTENSION)
        });
    let output = Command::new(&cli)
        .arg("--server")
        .arg("http://127.0.0.1:8080")
        .args(["package-deploy", name])
        .arg(script)
        .args(args)
        .output()
        .unwrap_or_else(|error| {
            panic!(
                "run {}: {error}; build with cargo build --locked -p cli",
                cli.display()
            )
        });
    assert!(
        output.status.success(),
        "CLI packaging failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("CLI deploy payload")
}

async fn deploy(service: &RuntimeService, request: DeployRequest) -> common::Result<String> {
    service
        .deploy_with_bundle_config_lifecycle_and_server_modules(
            request.name,
            request.source,
            request.config,
            request.assets,
            request.server_modules,
            request.asset_headers,
            true,
        )
        .await
}

async fn invoke(service: &RuntimeService, worker: &str, path: &str) -> WorkerOutput {
    let output = timeout(
        WAIT,
        service.invoke(
            worker.to_string(),
            WorkerInvocation {
                method: "GET".to_string(),
                url: format!("https://example.test{path}"),
                headers: vec![],
                body: vec![],
                request_id: format!("{worker}-{path}"),
            },
        ),
    )
    .await
    .expect("invoke timed out")
    .expect("invoke worker");
    assert_eq!(
        output.status,
        200,
        "{}",
        String::from_utf8_lossy(&output.body)
    );
    output
}

#[tokio::test]
async fn deploy_invoke_and_wake_precompiled_workers() {
    let dir = TestDir::new();
    let service = RuntimeService::start(RuntimeServiceConfig {
        runtime: RuntimeConfig {
            min_isolates: 1,
            max_isolates_per_worker: 1,
            io_hibernate_after: Some(Duration::from_millis(40)),
            debug_code_generation: true,
            ..RuntimeConfig::default()
        },
        storage: RuntimeStorageConfig {
            store_dir: dir.0.join("store"),
            worker_store_enabled: false,
            ..RuntimeStorageConfig::default()
        },
    })
    .await
    .expect("start service with embedded bootstrap");

    let benchmark =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks/worker-http/worker.js");
    let request = package("http-bench", &benchmark, &[]);
    assert!(request.source.is_empty());
    assert_eq!(request.server_modules.len(), 1);
    let module = &request.server_modules[0];
    assert_eq!(module.kind, DeployServerModuleKind::PrecompiledWorker);
    let bundle = STANDARD.decode(&module.content_base64).unwrap();
    let compiled = dd_v8::prepare_precompiled_worker(&bundle).expect("prepare benchmark");
    assert!(std::sync::Arc::ptr_eq(
        &compiled,
        &dd_v8::prepare_precompiled_worker(&bundle).unwrap()
    ));
    let mut broken = request.clone();
    broken.server_modules[0].content_base64 = STANDARD.encode(b"DDPW0001garbage");
    let error = deploy(&service, broken)
        .await
        .expect_err("malformed bundle must be rejected");
    assert_eq!(error.kind(), ErrorKind::BadRequest);
    deploy(&service, request).await.expect("deploy benchmark");
    assert_eq!(invoke(&service, "http-bench", "/text").await.body, b"hello");
    let json: serde_json::Value =
        serde_json::from_slice(&invoke(&service, "http-bench", "/json").await.body).unwrap();
    assert_eq!(json, serde_json::json!({"count": 128, "total": 2709}));

    let raw = package("raw", &benchmark, &["--raw-source"]);
    let error = deploy(&service, raw)
        .await
        .expect_err("raw source must be rejected");
    assert_eq!(error.kind(), ErrorKind::BadRequest);
    assert!(
        error.to_string().contains("server built with js-compiler"),
        "{error}"
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let (arrived, wait_for_fetch) = oneshot::channel();
    let (release_fetch, release) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 1024];
        assert_ne!(stream.read(&mut bytes).await.unwrap(), 0);
        arrived.send(()).unwrap();
        release.await.unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
    });

    let entry = dir.write("worker.js", r#"
        import { store } from "./storage.js";
        import * as counter from "./lib/reexport.js";
        import json from "./data.json" with { type: "json" };
        import text from "./data.txt" with { type: "text" };
        import bytes from "/data.bin" with { type: "bytes" };
        import wasm from "./empty.wasm";
        export default {
          async fetch(request) {
            if (request.url.endsWith("/codegen")) {
              const results = [];
              for (const fn of [() => eval("2 + 2"), () => new Function("return 4")()]) {
                try { fn(); results.push("allowed"); }
                catch (error) { results.push(error.name); }
              }
              return Response.json(results);
            }
            const response = await fetch("http://UPSTREAM/hold");
            const dynamic = "./dynamic.js";
            const { value } = await store.run("async-context", () => import(dynamic));
            const { default: again } = await import("./data.json", { with: { type: "json" } });
            counter.bump();
            return Response.json({
              n: counter.n, value, same: json === again, json, text, bytes: Array.from(bytes),
              wasm: wasm instanceof WebAssembly.Module,
              url: counter.url.endsWith("/lib/counter.js"), body: await response.text(),
              year: new Intl.DateTimeFormat("en-US", {year: "numeric", timeZone: "UTC"}).format(new Date(0)),
            });
          }
        };
    "#.replace("UPSTREAM", &upstream.to_string()));
    let modules = [
        ("esm:lib/reexport.js", dir.write("reexport.js", "export * from './counter.js';")),
        ("esm:lib/counter.js", dir.write("counter.js", "export let n = 1; export function bump() { ++n; } export const url = import.meta.url;")),
        (
            "esm:storage.js",
            dir.write(
                "storage.js",
                r#"import { AsyncLocalStorage } from "node:async_hooks"; export const store = new AsyncLocalStorage();"#,
            ),
        ),
        ("esm:dynamic.js", dir.write("dynamic.js", r#"
            import { store } from "./storage.js";
            import txt from "./data.txt" with { type: "text" };
            export const value = store.getStore() + ":" + txt;
        "#)),
        ("json:data.json", dir.write("data.json", r#"{"answer":42}"#)),
        ("text:data.txt", dir.write("data.txt", "hello")),
        ("bytes:data.bin", dir.write("data.bin", [0, 128, 255])),
        ("wasm:empty.wasm", dir.write("empty.wasm", b"\0asm\x01\0\0\0")),
    ];
    let specs: Vec<_> = modules
        .iter()
        .map(|(spec, file)| format!("{spec}={}", file.display()))
        .collect();
    let args: Vec<_> = specs
        .iter()
        .flat_map(|spec| ["--server-module", spec.as_str()])
        .collect();
    let mut request = package("graph", &entry, &args);
    request.config.egress_allow_hosts = vec![format!("private:{upstream}")];
    deploy(&service, request)
        .await
        .expect("deploy multi-module worker");

    let output: serde_json::Value =
        serde_json::from_slice(&invoke(&service, "graph", "/codegen").await.body).unwrap();
    assert_eq!(output.as_array().unwrap().len(), 2);
    assert!(
        output
            .as_array()
            .unwrap()
            .iter()
            .all(|result| result.as_str().unwrap().ends_with("Error")),
        "{output}"
    );

    let cloned = service.clone();
    let invocation = tokio::spawn(async move { invoke(&cloned, "graph", "/hibernate").await });
    timeout(WAIT, wait_for_fetch)
        .await
        .expect("upstream fetch timed out")
        .unwrap();
    timeout(WAIT, async {
        while service
            .stats("graph".to_string())
            .await
            .unwrap()
            .hibernated_isolates
            == 0
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker should hibernate while suspended on its upstream fetch");
    release_fetch.send(()).unwrap();
    let response: serde_json::Value =
        serde_json::from_slice(&invocation.await.unwrap().body).unwrap();
    assert_eq!(
        response,
        serde_json::json!({
            "n": 2, "value": "async-context:hello", "same": true, "json": {"answer": 42},
            "text": "hello", "bytes": [0, 128, 255], "wasm": true, "url": true,
            "body": "ok", "year": "1970",
        })
    );
    assert_eq!(
        service.stats("graph".to_string()).await.unwrap().wake_count,
        1
    );
    server.await.unwrap();
    service.shutdown().await.unwrap();
}
