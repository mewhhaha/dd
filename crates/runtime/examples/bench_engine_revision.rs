//! Compare wtime revisions inside the same release build of dd on Linux.
use common::{DeployConfig, WorkerInvocation};
use runtime::{RuntimeConfig, RuntimeService, RuntimeServiceConfig, RuntimeStorageConfig};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const WORKER: &str = include_str!("../../../benchmarks/worker-http/worker.js");
const EXPECTED: &[u8] = br#"{"count":128,"total":2709}"#;
const IDLE_WORKERS: usize = 24;

fn rss_kib() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|line| line.split_whitespace().next())
        .unwrap()
        .parse()
        .unwrap()
}

fn request(id: usize) -> WorkerInvocation {
    WorkerInvocation {
        url: "http://worker/json".into(),
        method: "GET".into(),
        body: vec![],
        headers: vec![],
        request_id: id.to_string(),
    }
}

async fn wake_after_io(svc: &RuntimeService) {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();
    svc.deploy_with_config("waiting".into(),
        format!(r#"export default {{ async fetch() {{ const response = await fetch("http://{addr}/"); return new Response(await response.text()); }} }};"#),
        DeployConfig { egress_allow_hosts: vec![format!("private:{addr}")], ..Default::default() }).await.unwrap();
    let serve = async {
        let (stream, _) = upstream.accept().await.unwrap();
        let mut connection = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(connection.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        loop {
            let stats = svc.stats("waiting".into()).await.unwrap();
            if stats.hibernated_isolates == 1 {
                println!("image_bytes {}", stats.hibernated_bytes);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let start = Instant::now();
        connection
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
        start
    };
    let (released, finished) = tokio::join!(serve, async {
        let out = svc.invoke("waiting".into(), request(0)).await.unwrap();
        let end = Instant::now();
        assert_eq!((out.status, out.body.as_slice()), (200, b"ok".as_slice()));
        end
    });
    println!("wake_us {}", finished.duration_since(released).as_micros());
    assert_eq!(svc.stats("waiting".into()).await.unwrap().wake_count, 1);
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    let store_dir = std::env::temp_dir().join(format!("dd-engine-bench-{}", std::process::id()));
    let svc = RuntimeService::start(RuntimeServiceConfig {
        runtime: RuntimeConfig {
            min_isolates: 0,
            max_global_isolates: IDLE_WORKERS + 3,
            max_isolates_per_worker: 1,
            idle_ttl: Duration::from_secs(300),
            io_hibernate_after: Some(Duration::from_millis(100)),
            ..Default::default()
        },
        storage: RuntimeStorageConfig {
            store_dir: store_dir.clone(),
            ..Default::default()
        },
    })
    .await
    .unwrap();
    svc.deploy("worker".into(), WORKER.into()).await.unwrap();
    let mut samples = Vec::new();
    for i in 0..351 {
        let req = request(i);
        let start = Instant::now();
        let out = svc.invoke("worker".into(), req).await.unwrap();
        let duration = start.elapsed().as_micros();
        assert_eq!(out.status, 200);
        assert_eq!(out.body, EXPECTED);
        if i == 0 {
            println!("first_request_us {duration}");
        } else if i > 50 {
            samples.push(duration);
        }
    }
    samples.sort_unstable();
    println!("warm_p50_us {}", samples[samples.len() / 2]);
    // Deploy before sampling so deployment metadata doesn't count as isolate memory.
    for i in 0..IDLE_WORKERS {
        svc.deploy(format!("idle-{i}"), WORKER.into())
            .await
            .unwrap();
    }
    let before = rss_kib();
    for i in 0..IDLE_WORKERS {
        let out = svc.invoke(format!("idle-{i}"), request(i)).await.unwrap();
        assert_eq!(out.body, EXPECTED);
    }
    for i in 0..IDLE_WORKERS {
        let stats = svc.stats(format!("idle-{i}")).await.unwrap();
        assert_eq!(
            (stats.isolates_total, stats.busy, stats.hibernated_isolates),
            (1, 0, 0)
        );
    }
    println!(
        "idle_worker_rss_kib {}",
        rss_kib().saturating_sub(before) / IDLE_WORKERS
    );
    tokio::time::timeout(Duration::from_secs(30), wake_after_io(&svc))
        .await
        .expect("worker did not hibernate and wake");
    svc.shutdown().await.unwrap();
    std::fs::remove_dir_all(store_dir).unwrap();
}
