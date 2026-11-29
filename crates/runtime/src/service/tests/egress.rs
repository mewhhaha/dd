use super::*;

#[tokio::test]
#[serial]
async fn static_deployment_rejects_malformed_egress_hosts() {
    let service = test_service(RuntimeConfig::default()).await;
    let error = service
        .deploy_with_config(
            "invalid-egress".to_string(),
            "export default { fetch() { return new Response('ok'); } };".to_string(),
            DeployConfig {
                egress_allow_hosts: vec!["https://api.example.com/path".to_string()],
                ..DeployConfig::default()
            },
        )
        .await
        .expect_err("deployment must reject a URL where an egress host is required");
    assert_eq!(error.kind(), ErrorKind::BadRequest);
    assert!(error.to_string().contains("https://api.example.com/path"));
}

#[tokio::test]
#[serial]
async fn static_worker_fetch_uses_allowlist_and_preserves_headers() {
    let service = test_service(test_pool_config(1, 2, 4)).await;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let address = listener.local_addr().expect("listener should have addr");
    let (request_tx, request_rx) = tokio::sync::oneshot::channel::<String>();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept should succeed");
        let mut buffer = vec![0_u8; 8192];
        let bytes_read = socket
            .read(&mut buffer)
            .await
            .expect("server read should succeed");
        request_tx
            .send(String::from_utf8_lossy(&buffer[..bytes_read]).to_string())
            .expect("request should be captured");
        socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                )
                .await
                .expect("server write should succeed");
    });

    let worker_name = "outbound-fetch".to_string();
    service
        .deploy_with_config(
            worker_name.clone(),
            fetch_probe_worker(&format!("http://{address}/fetch-probe")),
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{address}")],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("static deploy should succeed");

    let output = service
        .invoke(worker_name, test_invocation())
        .await
        .expect("outbound fetch invoke should succeed");
    assert_eq!(output.status, 200);
    assert_eq!(String::from_utf8(output.body).expect("utf8"), "ok");

    let raw_request = request_rx.await.expect("request should arrive");
    assert!(
        raw_request.starts_with("GET /fetch-probe?token=secret-value HTTP/1.1\r\n"),
        "raw request was {raw_request}"
    );
    assert!(
        raw_request.contains("\r\nauthorization: Bearer secret-value\r\n"),
        "raw request was {raw_request}"
    );
    assert!(
        raw_request.contains("\r\nx-dd-secret: secret-value\r\n"),
        "raw request was {raw_request}"
    );
}

#[tokio::test]
#[serial]
async fn static_worker_fetch_revalidates_redirect_and_strips_cross_origin_credentials() {
    let service = test_service(test_pool_config(1, 2, 4)).await;

    let destination = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("destination listener should bind");
    let destination_address = destination.local_addr().expect("destination address");
    let (request_tx, request_rx) = tokio::sync::oneshot::channel::<String>();
    tokio::spawn(async move {
        let (mut socket, _) = destination.accept().await.expect("destination accept");
        let mut buffer = vec![0_u8; 8192];
        let bytes_read = socket.read(&mut buffer).await.expect("destination read");
        request_tx
            .send(String::from_utf8_lossy(&buffer[..bytes_read]).to_string())
            .expect("request should be captured");
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
            )
            .await
            .expect("destination write");
    });

    let redirect = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("redirect listener should bind");
    let redirect_address = redirect.local_addr().expect("redirect address");
    tokio::spawn(async move {
        let (mut socket, _) = redirect.accept().await.expect("redirect accept");
        let mut buffer = vec![0_u8; 4096];
        let _ = socket.read(&mut buffer).await.expect("redirect read");
        let response = format!(
            "HTTP/1.1 302 Found\r\nlocation: http://{destination_address}/final\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        );
        socket
            .write_all(response.as_bytes())
            .await
            .expect("redirect write");
    });

    let worker_name = "outbound-fetch".to_string();
    service
        .deploy_with_config(
            worker_name.clone(),
            fetch_probe_worker(&format!("http://{redirect_address}/start")),
            DeployConfig {
                egress_allow_hosts: vec![
                    format!("private:{redirect_address}"),
                    format!("private:{destination_address}"),
                ],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("static deploy should succeed");

    let output = service
        .invoke(worker_name, test_invocation())
        .await
        .expect("redirected fetch should succeed");
    assert_eq!(output.status, 200);
    assert_eq!(String::from_utf8(output.body).expect("utf8"), "ok");

    let redirected_request = request_rx.await.expect("redirected request should arrive");
    assert!(redirected_request.starts_with("GET /final HTTP/1.1\r\n"));
    assert!(
        !redirected_request
            .to_ascii_lowercase()
            .contains("\r\nauthorization:"),
        "cross-origin authorization leaked: {redirected_request}"
    );
}

#[tokio::test]
#[serial]
async fn prepared_post_replays_through_307_and_308_then_drops_body_on_303() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let service = test_service(test_pool_config(1, 2, 4)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for (hop, status) in [307, 308, 303, 200].into_iter().enumerate() {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(
                line,
                format!(
                    "{} /{hop} HTTP/1.1\r\n",
                    if hop == 3 { "GET" } else { "POST" }
                )
            );
            let mut length = 0;
            let mut typed = false;
            loop {
                line.clear();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.trim_end().split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
                if name.eq_ignore_ascii_case("content-type") {
                    typed = value.trim() == "application/octet-stream";
                }
            }
            assert_eq!(typed, hop != 3);
            let mut bytes = vec![0; length];
            reader.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, if hop == 3 { &[][..] } else { &[0, 255, 42] });
            let reply = format!(
                "HTTP/1.1 {status} Test\r\nLocation: /{}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                hop + 1
            );
            reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
        }
    });
    let worker = format!(
        r#"export default {{ async fetch() {{
      const response = await fetch("http://{address}/0", {{
        method: "POST", headers: {{ "content-type": "application/octet-stream" }},
        body: new Uint8Array([0, 255, 42])
      }});
      return new Response(response.redirected + "|" + response.url);
    }} }};"#
    );
    service
        .deploy_with_config(
            "replay".into(),
            worker,
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{address}")],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let response = service
        .invoke("replay".into(), test_invocation())
        .await
        .unwrap();
    server.await.unwrap();
    assert_eq!(response.body, format!("true|http://{address}/3").as_bytes());
}

#[tokio::test]
#[serial]
async fn static_worker_fetch_rejects_egress_hosts_outside_allowlist() {
    let service = test_service(test_pool_config(1, 2, 4)).await;

    let worker_name = "outbound-fetch".to_string();
    service
        .deploy_with_config(
            worker_name.clone(),
            fetch_probe_worker("http://127.0.0.1:9/blocked"),
            DeployConfig {
                egress_allow_hosts: vec!["example.com".to_string()],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("static deploy should succeed");

    let error = service
        .invoke(worker_name, test_invocation())
        .await
        .expect_err("outbound fetch invoke should fail");
    let body = error.to_string();
    assert!(
        body.contains("egress origin is not allowed: http://127.0.0.1:9"),
        "body was {body}"
    );
}

#[tokio::test]
#[serial]
async fn static_worker_fetch_abort_signal_cancels_outbound_request() {
    let service = test_service(test_pool_config(1, 2, 4)).await;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener should bind");
    let address = listener.local_addr().expect("listener should have addr");
    let (release_peer, released) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept should succeed");
        let mut buffer = vec![0_u8; 4096];
        let _ = socket.read(&mut buffer).await;
        // Keep the peer open until the worker has returned its abort reason.
        let _ = released.await;
        let _ = socket.shutdown().await;
    });

    let worker_name = "outbound-fetch".to_string();
    service
        .deploy_with_config(
            worker_name.clone(),
            fetch_abort_worker(&format!("http://{address}/abort-probe")),
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{address}")],
                ..DeployConfig::default()
            },
        )
        .await
        .expect("static deploy should succeed");

    let output = timeout(
        Duration::from_secs(2),
        service.invoke(worker_name, test_invocation()),
    )
    .await
    .expect("invoke should not hang")
    .expect("invoke should succeed");
    assert_eq!(output.status, 200);
    let body = String::from_utf8(output.body).expect("utf8");
    assert_eq!(body, "worker abort reason");
    let _ = release_peer.send(());
}

fn fetch_probe_worker(url: &str) -> String {
    format!(
        r#"
export default {{
  async fetch(_request, env) {{
    const response = await fetch("{url}?token=" + encodeURIComponent("secret-value"), {{
      headers: {{
        "authorization": "Bearer " + "secret-value",
        "x-dd-secret": "secret-value",
      }},
    }});
    return new Response(await response.text(), {{
      status: response.status,
      headers: response.headers,
    }});
  }},
}};
"#
    )
}

fn fetch_abort_worker(url: &str) -> String {
    format!(
        r#"
export default {{
  async fetch() {{
    const controller = new AbortController();
    const reason = new Error("stop");
    setTimeout(() => controller.abort(reason), 25);
    try {{
      await fetch("{url}", {{
        signal: controller.signal,
        headers: {{
          "x-abort-test": "true",
        }},
      }});
      return new Response("unexpected-success", {{ status: 500 }});
    }} catch (error) {{
      return new Response(error === reason ? "worker abort reason" : String(error));
    }}
  }},
}};
"#
    )
}

#[tokio::test]
#[serial]
async fn streamed_upload_and_forwarding_preserve_bytes_across_stream_branches() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let service = test_service(test_pool_config(0, 1, 2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            let mut len = 0;
            loop {
                line.clear();
                assert!(socket.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    len = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; len];
            socket.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, [1, 2, 3]);
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            socket.get_mut().write_all(&bytes).await.unwrap();
        }
    });
    let worker = format!(
        r#"export default {{ async fetch(req) {{
        const r=await fetch("http://{address}/",{{method:"POST",body:req.body}});
        if (req.url.endsWith("/tee")) {{
          const copy=r.clone();
          if ((await copy.bytes())[1]!==2) throw Error("clone");
        }} else if (req.url.endsWith("/transform")) {{
          return new Response(r.body.pipeThrough(new TransformStream({{ transform(c,d) {{c[0]+=10;d.enqueue(c)}} }})));
        }}
        return r;
    }} }};"#
    );
    service
        .deploy_with_config(
            "proxy".into(),
            worker,
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{address}")],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for path in ["direct", "tee", "transform"] {
        let req = WorkerInvocation {
            url: format!("http://worker/{path}"),
            method: "POST".into(),
            ..test_invocation()
        };
        if path == "direct" {
            let (tx, rx) = mpsc::channel(2);
            tx.send(Ok(Bytes::from_static(&[1]))).await.unwrap();
            tx.send(Ok(Bytes::from_static(&[2, 3]))).await.unwrap();
            drop(tx);
            let out = service
                .invoke_with_request_body("proxy".into(), req, Some(rx))
                .await
                .unwrap();
            assert_eq!(out.body, [1, 2, 3]);
        } else {
            let mut stream = service
                .invoke_stream(
                    "proxy".into(),
                    WorkerInvocation {
                        body: vec![1, 2, 3],
                        ..req
                    },
                )
                .await
                .unwrap();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.body.recv().await {
                bytes.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(bytes, [if path == "tee" { 1 } else { 11 }, 2, 3]);
        }
    }
    server.await.unwrap();
}

#[tokio::test]
#[serial]
async fn abort_after_fetch_headers_interrupts_native_and_js_body_reads() {
    let service = test_service(test_pool_config(0, 1, 2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let read = socket.read(&mut request).await.unwrap();
            assert!(read > 0);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")
                .await
                .unwrap();
            // The upstream never produces a byte. Abort must release its connection.
            let eof = timeout(Duration::from_secs(5), socket.read(&mut request))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(eof, 0);
        }
    });
    service
        .deploy_with_config(
            "cancel-body".into(),
            format!(
                r#"export default {{ async fetch(req) {{
        const c = new AbortController();
        const response = await fetch("http://{address}/", {{signal:c.signal}});
        setTimeout(() => c.abort("late abort"), 10);
        if (req.url.endsWith("/read")) {{
            try {{ await response.text(); }} catch(e) {{ return new Response(String(e)); }}
        }}
        return response;
    }} }};"#
            ),
            DeployConfig {
                egress_allow_hosts: vec![format!("private:{address}")],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let req = |p| WorkerInvocation {
        url: format!("http://worker/{p}"),
        ..test_invocation()
    };
    assert_eq!(
        service
            .invoke("cancel-body".into(), req("read"))
            .await
            .unwrap()
            .body,
        b"late abort"
    );
    let err = service
        .invoke("cancel-body".into(), req("forward"))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("canceled") || err.to_string().contains("late abort"),
        "{err}"
    );
    server.await.unwrap();
}
