#![cfg(all(
    feature = "external-assets",
    feature = "js-compiler",
    not(feature = "embed-bootstrap")
))]

use common::{Result, WorkerInvocation};
use runtime::{
    BOOTSTRAP_ASSET_FILENAME, INTL_DATA_ASSET_FILENAME, RUNTIME_NATIVE_ASSET_FILENAME,
    RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig, configure_external_assets_dir,
};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::PathBuf;
use std::process::Command;
use uuid::Uuid;

const CHILD_STORE_ENV: &str = "DD_EXTERNAL_ASSETS_TEST_STORE";

#[tokio::test]
async fn loads_companion_assets_and_runs_intl_worker() {
    let Some(service) = start_isolated(
        "loads_companion_assets_and_runs_intl_worker",
        Bootstrap::Original,
    )
    .await
    else {
        return;
    };
    let service = service.expect("start runtime using companion assets");
    let assets_dir = PathBuf::from(env::var_os("DD_ASSETS_DIR").expect("child asset directory"));
    configure_external_assets_dir(&assets_dir).expect("reuse the configured directory");
    let error = configure_external_assets_dir(assets_dir.join("other"))
        .expect_err("reject a different directory after configuration");
    assert!(error.to_string().contains("already configured"), "{error}");

    service
        .deploy(
            "intl".into(),
            r#"export default {
                fetch() {
                    return new Response(new Intl.DateTimeFormat('en-US', {
                        timeZone: 'UTC',
                        dateStyle: 'short',
                    }).format(new Date(0)));
                }
            }"#
            .into(),
        )
        .await
        .expect("deploy Intl worker");
    let output = service
        .invoke(
            "intl".into(),
            WorkerInvocation {
                method: "GET".into(),
                url: "https://intl.example.com/".into(),
                headers: Vec::new(),
                body: Vec::new(),
                request_id: "external-assets-intl".into(),
            },
        )
        .await
        .expect("invoke Intl worker");
    assert_eq!(output.status, 200);
    assert_eq!(output.body, b"1/1/70");
    service.shutdown().await.expect("shut down test runtime");
}

#[tokio::test]
async fn rejects_corrupted_bootstrap() {
    let Some(service) = start_isolated("rejects_corrupted_bootstrap", Bootstrap::Corrupted).await
    else {
        return;
    };
    let Err(error) = service else {
        panic!("runtime started with a corrupted bootstrap");
    };
    let message = error.to_string();
    assert!(message.contains(BOOTSTRAP_ASSET_FILENAME), "{message}");
    assert!(message.contains("failed SHA-256 verification"), "{message}");
}

#[tokio::test]
async fn reports_missing_bootstrap() {
    let Some(service) = start_isolated("reports_missing_bootstrap", Bootstrap::Missing).await
    else {
        return;
    };
    let Err(error) = service else {
        panic!("runtime started without a bootstrap file");
    };
    let message = error.to_string();
    assert!(message.contains(BOOTSTRAP_ASSET_FILENAME), "{message}");
    assert!(message.contains("missing"), "{message}");
    assert!(message.contains("DD_ASSETS_DIR"), "{message}");
}

enum Bootstrap {
    Original,
    Corrupted,
    Missing,
}

async fn start_isolated(test_name: &str, bootstrap: Bootstrap) -> Option<Result<RuntimeService>> {
    if let Some(store_dir) = env::var_os(CHILD_STORE_ENV) {
        return Some(
            RuntimeService::start(RuntimeServiceConfig {
                storage: RuntimeStorageConfig {
                    store_dir: PathBuf::from(store_dir),
                    worker_store_enabled: false,
                    ..RuntimeStorageConfig::default()
                },
                ..RuntimeServiceConfig::default()
            })
            .await,
        );
    }

    let exported_dir = env::var_os("DD_ASSETS_DIR")
        .or_else(|| env::var_os("DD_EXPORT_ASSETS_DIR"))
        .map(PathBuf::from)
        .expect("set DD_ASSETS_DIR to the directory containing the exported runtime assets");
    let temp_dir = env::temp_dir().join(format!("dd-external-assets-{}", Uuid::new_v4()));
    fs::create_dir(&temp_dir).expect("create test directory");
    let temp_dir = TestDir(temp_dir);

    let assets_dir = if matches!(bootstrap, Bootstrap::Original) {
        exported_dir
    } else {
        let assets_dir = temp_dir.0.join("assets");
        fs::create_dir(&assets_dir).expect("create test assets directory");
        for name in [RUNTIME_NATIVE_ASSET_FILENAME, INTL_DATA_ASSET_FILENAME] {
            fs::copy(exported_dir.join(name), assets_dir.join(name)).expect("copy companion asset");
        }
        if matches!(bootstrap, Bootstrap::Corrupted) {
            let path = assets_dir.join(BOOTSTRAP_ASSET_FILENAME);
            fs::copy(exported_dir.join(BOOTSTRAP_ASSET_FILENAME), &path).expect("copy bootstrap");
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .expect("open copied bootstrap");
            let mut byte = [0];
            file.read_exact(&mut byte)
                .expect("read first bootstrap byte");
            file.rewind().expect("rewind bootstrap");
            byte[0] ^= 1;
            file.write_all(&byte).expect("flip one bit in bootstrap");
        }
        assets_dir
    };

    let output = Command::new(env::current_exe().expect("find test executable"))
        .args(["--exact", test_name, "--nocapture"])
        .env("DD_ASSETS_DIR", assets_dir)
        .env_remove("DD_BOOTSTRAP_PATH")
        .env_remove("SCRIPTW_RUNTIME_NATIVE_PATH")
        .env_remove("SCRIPTW_INTL_DATA_PATH")
        .env(CHILD_STORE_ENV, temp_dir.0.join("store"))
        .output()
        .expect("run test in a fresh process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{test_name} subprocess failed with {}\n{}\n{}",
        output.status,
        stdout,
        String::from_utf8_lossy(&output.stderr),
    );
    None
}

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!(
                "failed to remove test directory {}: {error}",
                self.0.display()
            );
        }
    }
}
