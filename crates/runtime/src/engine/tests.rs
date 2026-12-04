//! Runtime bootstrap, loading and dispatch tests.

use super::*;
use serial_test::serial;

fn simple_worker_source() -> &'static str {
    r#"
    export default {
      async fetch(_request) {
        return new Response("ok");
      }
    };
    "#
}

/// Runs `source` as a function body with the runtime's internals as
/// `__bootstrap`, as the runtime's own scripts see them.
fn execute_internal(runtime: &mut JsRuntime, source: &str) -> JsValue {
    let internals = runtime.internals().expect("runtime internals");
    runtime
        .execute_function("<dd:test>", source, &["__bootstrap"], &[internals])
        .expect("internal script should run")
}

fn string(runtime: &mut JsRuntime, value: JsValue) -> String {
    runtime
        .value_to_string(&value)
        .expect("value should stringify")
}

#[tokio::test]
#[serial]
async fn bootstrap_snapshot_builds() {
    let _ = build_bootstrap_snapshot()
        .await
        .expect("bootstrap snapshot should build");
}

#[tokio::test]
#[serial]
async fn runtime_starts_from_bootstrap_snapshot() {
    let snapshot = build_bootstrap_snapshot()
        .await
        .expect("bootstrap snapshot should build");
    let _ = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
}

#[test]
#[serial]
fn fetch_classes_work_from_bootstrap_snapshot() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");

    js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            globalThis.__dd_test_request = new Request("http://example.com/test", {
              method: "POST",
              body: "hi",
            });
            globalThis.__dd_test_response = Response.json({ ok: true });
            globalThis.__dd_test_headers = new Headers([["x-dd", "ok"]]);
            globalThis.__dd_test_form_data = new FormData();
            globalThis.__dd_test_form_data.append("name", "value");
            "#,
        )
        .expect("fetch classes should construct");
    let ctor_match = execute_internal(
        &mut js_runtime,
        r#"
        const { web } = __bootstrap.dd;
        return JSON.stringify({
          fetch: typeof globalThis.fetch === "function" && globalThis.fetch === web.fetch,
          request: globalThis.Request === web.Request,
          headers: globalThis.Headers === web.Headers,
          response: globalThis.Response === web.Response,
          formData: globalThis.FormData === web.FormData,
        });
        "#,
    );
    assert_eq!(
        string(&mut js_runtime, ctor_match),
        r#"{"fetch":true,"request":true,"headers":true,"response":true,"formData":true}"#
    );

    let iteration = execute_internal(
        &mut js_runtime,
        r#"
        const h = __bootstrap.core.loadExtScript("ext:web/headers.js");
        const first = new Headers([["b", "old"], ["a", "first"]]);
        const alias = h.headersFromHeaderList(h.headerListFromHeaders(first), "request");
        const sorted = h.iterableHeaders(first);
        const shared = sorted === h.iterableHeaders(alias);
        const iter = first.entries();
        const a = iter.next().value;
        alias.set("b", "new");
        alias.append("set-cookie", "one");
        alias.append("set-cookie", "two");
        const b = iter.next().value;
        alias.delete("a");
        return JSON.stringify([shared, a, b, [...first]]);
    "#,
    );
    assert_eq!(
        string(&mut js_runtime, iteration),
        r#"[true,["a","first"],["b","new"],[["b","new"],["set-cookie","one"],["set-cookie","two"]]]"#
    );

    let mut eval = |source: &str| {
        let value = js_runtime
            .execute_script("<dd:test>", source)
            .expect("script should execute");
        let value = runtime
            .block_on(js_runtime.resolve(value))
            .expect("value should resolve");
        string(&mut js_runtime, value)
    };
    assert_eq!(
        eval("globalThis.__dd_test_request.url"),
        "http://example.com/test"
    );
    assert_eq!(
        eval(
            r#"(() => {
              const request = new Request("https://example.com/original");
              const slot = Object.getOwnPropertySymbols(request)
                .find(key => key.description === "request state");
              const events = [];
              request[slot].url = "live";
              const live = request.url;
              Object.defineProperty(request[slot], "url", {
                get() { events.push("accessor"); return "custom"; },
              });
              const proxy = new Proxy(request, {
                getPrototypeOf(target) {
                  events.push("prototype");
                  return Reflect.getPrototypeOf(target);
                },
              });
              return JSON.stringify([live, proxy.url, events]);
            })()"#,
        ),
        r#"["live","custom",["prototype","accessor"]]"#
    );
    assert_eq!(
        eval("globalThis.__dd_test_response.text()"),
        r#"{"ok":true}"#
    );
    assert_eq!(
        eval("globalThis.__dd_test_response.headers.get('content-type')"),
        "application/json"
    );
    assert_eq!(eval("globalThis.__dd_test_headers.get('x-dd')"), "ok");
    assert_eq!(eval("globalThis.__dd_test_form_data.get('name')"), "value");
    assert_eq!(
        eval(
            r#"(async () => {
          const fd = new FormData();
          fd.append("tag", "first");
          fd.append("tag", "two\nlines");
          fd.append("file", new Blob([new Uint8Array([0, 255])]), "a;=é.txt");
          const decoded = await new Response(fd).formData();
          const f = decoded.get("file");
          return JSON.stringify([decoded.getAll("tag"), f.name, f.type, [...await f.bytes()]]);
        })()"#
        ),
        r#"[["first","two\r\nlines"],"a;=é.txt","application/octet-stream",[0,255]]"#
    );
}

#[test]
#[serial]
fn teed_and_piped_streams_deliver_every_chunk() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    // Tee and pipe chunk steps run through the web layer's queueMicrotask.
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const bytes = new ReadableStream({
                type: "bytes",
                start(controller) {
                  controller.enqueue(new TextEncoder().encode("hello"));
                  controller.close();
                },
              });
              const [left, right] = bytes.tee();
              const teed = await Promise.all([new Response(left).text(), new Response(right).text()]);
              const [first, second] = new Response("plain").body.tee();
              const plain = await Promise.all([new Response(first).text(), new Response(second).text()]);
              const piped = await new Response(
                new Response("piped").body.pipeThrough(new TransformStream()),
              ).text();
              const queued = new ReadableStream({
                type: "bytes",
                start(controller) {
                  controller.enqueue(new Uint8Array([1]));
                  controller.enqueue(new Uint8Array([2, 3, 4, 5]));
                  controller.close();
                }
              });
              const reader = queued.getReader({ mode: "byob" });
              const target = new Uint16Array(6);
              const filled = (await reader.read(target, { min: 2 })).value;
              const tail = (await reader.read(new Uint8Array(3))).value;
              const end = await reader.read(new Uint8Array(1));
              if (target.byteLength || filled.byteLength !== 4 || !end.done) throw Error("BYOB state");
              const bytes = [...new Uint8Array(filled.buffer, 0, 4), ...tail];
              return [...teed, ...plain, piped, bytes.join("")].join(",");
            })()
            "#,
        )
        .expect("stream script should run");
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("streams should deliver");
    assert_eq!(
        string(&mut js_runtime, result),
        "hello,hello,plain,plain,piped,12345"
    );
}

#[test]
#[serial]
fn workers_get_self_and_every_stream_class() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let missing = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            [
              "ByteLengthQueuingStrategy", "CountQueuingStrategy",
              "ReadableByteStreamController", "ReadableStreamBYOBReader",
              "ReadableStreamBYOBRequest", "ReadableStreamDefaultController",
              "ReadableStreamDefaultReader", "TextDecoderStream", "TextEncoderStream",
              "TransformStreamDefaultController", "WritableStreamDefaultController",
              "WritableStreamDefaultWriter",
            ].filter((name) => typeof globalThis[name] !== "function")
              .concat(self === globalThis ? [] : ["self"])
              .join(",")
            "#,
        )
        .expect("globals probe should run");
    assert_eq!(string(&mut js_runtime, missing), "");
}

#[test]
#[serial]
fn worker_code_reaches_no_runtime_internals() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    let source = r#"
        const probes = {
          Deno: typeof Deno,
          __bootstrap: typeof __bootstrap,
          core: typeof core,
          ops: typeof ops,
          dd: typeof dd,
          primordials: typeof primordials,
          internals: typeof internals,
          RECORD: typeof RECORD,
          define: typeof define,
        };
        const leaked = Object.keys(probes).filter((name) => probes[name] !== "undefined");
        const ddGlobals = Object.getOwnPropertyNames(globalThis)
          .filter((name) => name.startsWith("__"));
        const asyncContext = Object.keys(globalThis.__dd_async_context).sort();
        export default {
          fetch() {
            return Response.json({ leaked, ddGlobals, asyncContext });
          },
        };
    "#;
    runtime
        .block_on(load_worker(&mut js_runtime, source))
        .expect("worker should load");
    let body = execute_internal(
        &mut js_runtime,
        "return Promise.resolve(__bootstrap.dd.worker.fetch(new Request('http://worker/'))).then((response) => response.text())",
    );
    let body = runtime
        .block_on(js_runtime.resolve(body))
        .expect("worker fetch should resolve");
    assert_eq!(
        string(&mut js_runtime, body),
        r#"{"leaked":[],"ddGlobals":["__dd_async_context"],"asyncContext":["disableAsyncLocalStore","enterWithAsyncLocalStore","getAsyncLocalStore","runWithAsyncLocalStore"]}"#
    );
}

/// Console methods are `op_call_console` bound to V8's method and dd's.
/// Bound functions hide their target and arguments, and no receiver or
/// extra argument changes which two functions the op calls.
#[test]
#[serial]
fn console_methods_hide_the_op_they_are_bound_to() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    let probe = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (() => {
              let called = false;
              const spy = () => { called = true; };
              console.log.call(spy, spy, spy);
              console.log.apply(spy, [spy, spy]);
              Reflect.apply(console.log, spy, [spy]);
              console.log.bind(spy, spy)(spy);
              let constructed;
              try {
                new console.log(spy);
                constructed = "constructed";
              } catch (error) {
                constructed = error.constructor.name;
              }
              return JSON.stringify({
                called,
                constructed,
                name: console.log.name,
                own: Object.getOwnPropertyNames(console.log).sort(),
                prototype: console.log.prototype === undefined,
                source: Function.prototype.toString.call(console.log),
                proto: Object.getPrototypeOf(console.log) === Function.prototype,
              });
            })()
            "#,
        )
        .expect("probe should run");
    assert_eq!(
        string(&mut js_runtime, probe),
        r#"{"called":false,"constructed":"TypeError","name":"log","own":["length","name"],"prototype":true,"source":"function () { [native code] }","proto":true}"#
    );
}

/// The runtime's scripts take built-ins from primordials, web methods
/// from `dd.webPrimordials`, ops from `core.ops` and each other's helpers
/// from `dd` by name; a misspelt name would stay undefined until the code
/// path using it runs.
#[test]
#[serial]
fn runtime_scripts_capture_only_names_that_exist() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    let sources = serde_json::to_string(&[
        include_str!("../../js/web/console.js"),
        WEB_INIT_JS,
        BOOTSTRAP_JS,
        EXECUTE_WORKER_JS,
    ])
    .expect("sources serialize");
    let missing = execute_internal(
        &mut js_runtime,
        &format!(
            r#"
            const {{ core, dd, primordials }} = __bootstrap;
            const capture = /const \{{([^}}]*)\}} = (primordials|dd\.webPrimordials|core\.ops|dd);/g;
            const targets = {{
              primordials,
              "dd.webPrimordials": dd.webPrimordials,
              "core.ops": core.ops,
              dd,
            }};
            const missing = [];
            let checked = 0;
            for (const source of {sources}) {{
              for (const [, list, from] of source.matchAll(capture)) {{
                const target = targets[from];
                for (const entry of list.split(",")) {{
                  const name = entry.split(":")[0].trim();
                  if (!name) continue;
                  checked++;
                  if (target[name] === undefined) missing.push(name);
                }}
              }}
            }}
            return JSON.stringify({{ missing, enough: checked > 200 }});
            "#
        ),
    );
    assert_eq!(
        string(&mut js_runtime, missing),
        r#"{"missing":[],"enough":true}"#
    );
}

#[test]
#[serial]
fn direct_worker_fetch_works_after_loading_worker_into_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime.block_on(async {
        let bootstrap = build_bootstrap_snapshot()
            .await
            .expect("bootstrap snapshot should build");
        validate_worker(bootstrap, simple_worker_source(), false)
            .await
            .expect("worker should validate");
        bootstrap
    });
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    runtime
        .block_on(load_worker(&mut js_runtime, simple_worker_source()))
        .expect("worker should load into runtime");

    let response_promise = execute_internal(
        &mut js_runtime,
        r#"
        return __bootstrap.dd.worker
          .fetch(new Request("http://worker/"), {}, { waitUntil() {} })
          .then((response) => String(response.status));
        "#,
    );
    let response_value = runtime
        .block_on(js_runtime.resolve(response_promise))
        .expect("response promise should resolve");
    assert_eq!(string(&mut js_runtime, response_value), "200");
}

#[test]
#[serial]
fn response_constructor_works_after_loading_worker_into_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime.block_on(async {
        let bootstrap = build_bootstrap_snapshot()
            .await
            .expect("bootstrap snapshot should build");
        validate_worker(bootstrap, simple_worker_source(), false)
            .await
            .expect("worker should validate");
        bootstrap
    });
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from bootstrap snapshot");
    runtime
        .block_on(load_worker(&mut js_runtime, simple_worker_source()))
        .expect("worker should load into runtime");

    let response_value = js_runtime
        .execute_script("<dd:test>", r#"String(new Response("ok").status)"#)
        .expect("response constructor should execute");
    assert_eq!(string(&mut js_runtime, response_value), "200");

    let consumed = execute_internal(
        &mut js_runtime,
        r#"
        const response = new Response("payload");
        if (__bootstrap.dd.tryTakeStaticResponseBody(response) !== "payload") return false;
        if (__bootstrap.dd.tryTakeStaticResponseBody(response) !== undefined) return false;
        try { response.clone(); return false; } catch (error) {
          if (!(error instanceof TypeError)) return false;
        }
        return response.bodyUsed && response.body !== null;
        "#,
    );
    assert_eq!(string(&mut js_runtime, consumed), "true");
}

#[test]
#[serial]
fn a_new_isolate_reads_the_current_time() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    // Let the snapshot's own clock reading fall well behind.
    std::thread::sleep(std::time::Duration::from_millis(1200));
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let wall_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis();
    let value = js_runtime
        .execute_script(
            "<dd:test>",
            &format!(
                "JSON.stringify([Math.abs(Date.now() - {wall_ms}) < 500, performance.now() > 0, \
                 performance.timeOrigin + performance.now() === Date.now()])"
            ),
        )
        .expect("clock script should run");
    assert_eq!(string(&mut js_runtime, value), "[true,true,true]");
    let value = execute_internal(
        &mut js_runtime,
        r#"
        const start = performance.now();
        const wall = Date.now();
        __bootstrap.dd.setTime(wall + 10, start + 10);
        __bootstrap.dd.setTime(wall, start);
        return Date.now() === wall && performance.now() === start + 10;
    "#,
    );
    assert_eq!(string(&mut js_runtime, value), "true");
}

#[test]
#[serial]
fn zero_delay_timers_are_tasks_and_base64_follows_html() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let _context = runtime.enter();
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const order = [];
              setTimeout(() => order.push("timeout"), 0);
              queueMicrotask(() => order.push("microtask"));
              Promise.resolve().then(() => order.push("then"));
              await new Promise((resolve) => setTimeout(resolve, 5));
              // A zero-delay interval must let the event loop turn.
              let ticks = 0;
              const interval = setInterval(() => ticks++, 0);
              await new Promise((resolve) => setTimeout(resolve, 20));
              clearInterval(interval);
              const error = (f) => { try { f(); return "none"; } catch (e) { return `${e.name}`; } };
              return JSON.stringify({
                order,
                intervalYields: ticks > 0 && ticks < 100,
                atob: [atob("aGk="), atob(" aG k "), atob("YQ")],
                btoa: [btoa("hi"), btoa("é")],
                errors: [error(() => atob("a")), error(() => atob("a=b")), error(() => btoa("€")), error(() => atob())],
              });
            })()
            "#,
        )
        .expect("timer script should run");
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("timers settle");
    assert_eq!(
        string(&mut js_runtime, result),
        r#"{"order":["microtask","then","timeout"],"intervalYields":true,"atob":["hi","hi","a"],"btoa":["aGk=","6Q=="],"errors":["InvalidCharacterError","InvalidCharacterError","InvalidCharacterError","TypeError"]}"#
    );
}

#[test]
#[serial]
fn native_base64_and_text_encoding_edge_cases() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let _context = runtime.enter();
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (() => {
              const enc = new TextEncoder();
              const dec = new TextDecoder();
              const decKeepBom = new TextDecoder("utf-8", { ignoreBOM: true });

              // Latin1 full-range round-trip & lone surrogate rejection
              let latin1 = "";
              for (let i = 0; i < 256; i++) latin1 += String.fromCharCode(i);
              const roundtripOk = atob(btoa(latin1)) === latin1;
              let loneSurrogateErr = "";
              try { btoa("\uD800"); } catch (e) { loneSurrogateErr = `${e instanceof DOMException}:${e.name}`; }
              let atobSurrogateErr = "";
              try { atob("\uD800"); } catch (e) { atobSurrogateErr = `${e instanceof DOMException}:${e.name}`; }

              // TextEncoder.encodeInto: ASCII, multi-byte, surrogate pairs, lone surrogates, tight buffer, non-zero byteOffset
              const backing = new Uint8Array(16).fill(0xaa);
              const slice = backing.subarray(2, 10); // 8 bytes
              const r1 = enc.encodeInto("aé€😀z", slice);
              // "a"(1) + "é"(2) + "€"(3) = 6 bytes (read=3); "😀" needs 4 bytes (won't fit in remaining 2)
              const r1Bytes = Array.from(slice.subarray(0, r1.written));
              const r1Sentinels = [backing[0], backing[1], backing[10]];

              const pairBuf = new Uint8Array(4);
              const rPair = enc.encodeInto("😀", pairBuf);
              const loneBuf = new Uint8Array(4);
              const rLone = enc.encodeInto("\uD800x", loneBuf);
              const asciiBuf = new Uint8Array(3);
              const rAscii = enc.encodeInto("hello", asciiBuf);
              for (const offset of [31, 32, 63, 64]) {
                const prefix = "a".repeat(offset);
                const buf = new Uint8Array(offset + 2);
                const { read, written } = enc.encodeInto(prefix + "éx", buf);
                if (read !== offset + 1 || written !== buf.length || dec.decode(buf) !== prefix + "é") {
                  throw Error("incorrect encoding at code unit " + offset);
                }
              }

              // TextDecoder("utf-8") BOM handling and non-zero byteOffset subarray
              const bomBacking = new Uint8Array([0x00, 0xef, 0xbb, 0xbf, 0x6f, 0x6b, 0x00]);
              const bomSlice = bomBacking.subarray(1, 6);

              return JSON.stringify({
                roundtripOk,
                loneSurrogateErr,
                atobSurrogateErr,
                r1,
                r1Bytes,
                r1Sentinels,
                rPair,
                pairBytes: Array.from(pairBuf),
                rLone,
                loneBytes: Array.from(loneBuf),
                rAscii,
                asciiBytes: Array.from(asciiBuf),
                decStripped: dec.decode(bomSlice),
                decKept: decKeepBom.decode(bomSlice).charCodeAt(0) === 0xfeff && decKeepBom.decode(bomSlice).slice(1) === "ok",
              });
            })()
            "#,
        )
        .expect("encoding script should run");
    let edge_cases = js_runtime.execute_script("<dd:encoding-options>", r#"
        (() => {
            const decoder = new TextDecoder();
            const shared = new Uint8Array(new SharedArrayBuffer(4), 1, 1);
            shared[0] = 65;
            if (decoder.decode(shared, {get stream(){shared[0] = 66; return false;}}) !== "B") return "early copy";
            let called = false;
            try { decoder.decode("invalid", { get stream(){ called = true; } }); } catch {}
            if (called) return "early options";
            const buffer = new ArrayBuffer(4);
            const view = new DataView(buffer, 1, 1);
            buffer.transfer();
            if (decoder.decode(view) !== "") return "detached";
            for (const fn of [btoa, atob]) {
                try { fn(Symbol()); return "symbol accepted"; }
                catch (error) { if (!(error instanceof TypeError)) return error.name; }
            }
            return "ok";
        })()
    "#).unwrap();
    assert_eq!(string(&mut js_runtime, edge_cases), "ok");
    assert_eq!(
        string(&mut js_runtime, result),
        r#"{"roundtripOk":true,"loneSurrogateErr":"true:InvalidCharacterError","atobSurrogateErr":"true:InvalidCharacterError","r1":{"read":3,"written":6},"r1Bytes":[97,195,169,226,130,172],"r1Sentinels":[170,170,170],"rPair":{"read":2,"written":4},"pairBytes":[240,159,152,128],"rLone":{"read":2,"written":4},"loneBytes":[239,191,189,120],"rAscii":{"read":3,"written":3},"asciiBytes":[104,101,108],"decStripped":"ok","decKept":true}"#
    );
}

#[test]
#[serial]
fn pbkdf2_work_is_bounded_before_it_starts() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let _context = runtime.enter();
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const subtle = crypto.subtle;
              const key = await subtle.importKey("raw", new Uint8Array(16), "PBKDF2", false, ["deriveBits"]);
              const derive = (iterations, length) => subtle
                .deriveBits({ name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(16), iterations }, key, length)
                .then((bits) => `ok:${bits.byteLength}`, (error) => `${error.name}`);
              return [
                await derive(600_000, 256),
                // -8 converts to 4294967288 bits: half a gigabyte.
                await derive(1, -8),
                await derive(1, 16 * 1024 * 1024),
                await derive(4_000_000_000, 256),
                // Four blocks, one iteration past the 50,000,000-round limit.
                await derive(12_500_001, 1024),
              ].join(",");
            })()
            "#,
        )
        .expect("derive script should run");
    let started = std::time::Instant::now();
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("derivations settle");
    assert_eq!(
        string(&mut js_runtime, result),
        "ok:32,OperationError,OperationError,OperationError,OperationError"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "refusals happen before any work: {:?}",
        started.elapsed()
    );
}

#[test]
#[serial]
fn web_crypto_verifies_ml_dsa_passkey_signatures() {
    use aws_lc_rs::signature::{KeyPair, ML_DSA_44_SIGNING, PqdsaKeyPair};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let key_pair = PqdsaKeyPair::generate(&ML_DSA_44_SIGNING).expect("generate ML-DSA-44 key");
    let mut signature = vec![0; 2420];
    let signature_len = key_pair
        .sign(b"passkey assertion", &mut signature)
        .expect("sign assertion");
    let public = URL_SAFE_NO_PAD.encode(key_pair.public_key().as_ref());
    let signature = URL_SAFE_NO_PAD.encode(&signature[..signature_len]);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("build snapshot");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("start runtime from snapshot");
    let source = format!(
        r#"
        (async () => {{
            const algorithm = "ML-DSA-44";
            const key = await crypto.subtle.importKey("jwk", {{
                kty: "AKP", alg: algorithm, pub: "{public}", ext: false,
            }}, algorithm, false, ["verify"]);
            const signature = Uint8Array.fromBase64("{signature}", {{ alphabet: "base64url" }});
            const data = new TextEncoder().encode("passkey assertion");
            const valid = await crypto.subtle.verify(algorithm, key, signature, data);
            const rawKey = Uint8Array.fromBase64("{public}", {{ alphabet: "base64url" }});
            const imported = await crypto.subtle.importKey("raw-public", rawKey, algorithm, true, ["verify"]);
            const exported = await crypto.subtle.exportKey("raw-public", imported);
            const roundTrip = new Uint8Array(exported).toBase64({{ alphabet: "base64url", omitPadding: true }}) === "{public}";
            data[0] ^= 1;
            return String(valid && roundTrip && !await crypto.subtle.verify(algorithm, imported, signature, data));
        }})()
    "#
    );
    let result = js_runtime
        .execute_script("<dd:test>", &source)
        .expect("run ML-DSA verifier");
    let value = runtime
        .block_on(js_runtime.resolve(result))
        .expect("verify ML-DSA assertion");
    assert_eq!(string(&mut js_runtime, value), "true");
}

#[test]
#[serial]
fn web_crypto_covers_common_algorithms() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const subtle = crypto.subtle;
              const data = new TextEncoder().encode("dd");
              const results = [];

              const ed = await subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"]);
              const edSignature = await subtle.sign("Ed25519", ed.privateKey, data);
              results.push(await subtle.verify("Ed25519", ed.publicKey, edSignature, data));
              const edSpki = await subtle.exportKey("spki", ed.publicKey);
              const edPublic = await subtle.importKey("spki", edSpki, "Ed25519", true, ["verify"]);
              results.push(await subtle.verify("Ed25519", edPublic, edSignature, data));
              const edPkcs8 = await subtle.exportKey("pkcs8", ed.privateKey);
              await subtle.importKey("pkcs8", edPkcs8, "Ed25519", true, ["sign"]);
              const edJwk = await subtle.exportKey("jwk", ed.privateKey);
              results.push(edJwk.crv === "Ed25519" && typeof edJwk.x === "string");

              const alice = await subtle.generateKey({ name: "X25519" }, true, ["deriveBits"]);
              const bob = await subtle.generateKey({ name: "X25519" }, true, ["deriveBits"]);
              const aliceShared = new Uint8Array(await subtle.deriveBits({ name: "X25519", public: bob.publicKey }, alice.privateKey, 256));
              const bobShared = new Uint8Array(await subtle.deriveBits({ name: "X25519", public: alice.publicKey }, bob.privateKey, 256));
              results.push(aliceShared.length === 32 && aliceShared.every((byte, index) => byte === bobShared[index]));
              const xSpki = await subtle.exportKey("spki", alice.publicKey);
              await subtle.importKey("spki", xSpki, { name: "X25519" }, true, []);

              const rsa = await subtle.generateKey(
                { name: "RSASSA-PKCS1-v1_5", modulusLength: 1024, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
                true,
                ["sign", "verify"],
              );
              const rsaSignature = await subtle.sign("RSASSA-PKCS1-v1_5", rsa.privateKey, data);
              results.push(await subtle.verify("RSASSA-PKCS1-v1_5", rsa.publicKey, rsaSignature, data));

              const password = await subtle.importKey("raw", data, "PBKDF2", false, ["deriveBits"]);
              const pbkdf2 = await subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", salt: data, iterations: 1000 }, password, 256);
              results.push(pbkdf2.byteLength === 32);
              const ikm = await subtle.importKey("raw", data, "HKDF", false, ["deriveBits"]);
              const hkdf = await subtle.deriveBits({ name: "HKDF", hash: "SHA-256", salt: data, info: data }, ikm, 128);
              results.push(hkdf.byteLength === 16);

              const kek = await subtle.generateKey({ name: "AES-KW", length: 128 }, true, ["wrapKey", "unwrapKey"]);
              const aes = await subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt", "decrypt"]);
              const wrapped = await subtle.wrapKey("raw", aes, kek, "AES-KW");
              const unwrapped = await subtle.unwrapKey("raw", wrapped, kek, "AES-KW", "AES-GCM", true, ["encrypt"]);
              results.push(unwrapped.algorithm.length === 256);

              const jwk = await subtle.exportKey("jwk", aes);
              const reimported = await subtle.importKey("jwk", jwk, "AES-GCM", true, ["decrypt"]);
              const iv = new Uint8Array(12);
              const ciphertext = await subtle.encrypt({ name: "AES-GCM", iv }, aes, data);
              results.push(new TextDecoder().decode(await subtle.decrypt({ name: "AES-GCM", iv }, reimported, ciphertext)) === "dd");

              const other = await subtle.generateKey({ name: "AES-GCM", length: 256 }, false, ["decrypt"]);
              try {
                await subtle.decrypt({ name: "AES-GCM", iv }, other, ciphertext);
                results.push("decrypt with the wrong key succeeded");
              } catch (error) {
                results.push(error instanceof DOMException && error.name === "OperationError");
              }

              const cloned = structuredClone(other);
              if (cloned.extractable || cloned.usages.join() !== "decrypt") throw Error("cloned permissions");
              cloned.algorithm.name = "HMAC";
              try {
                await subtle.exportKey("raw", cloned);
                throw Error("export succeeded");
              } catch (error) {
                if (error.name !== "InvalidAccessError") throw error;
              }
              const rsaAlgorithm = { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" };
              for (const format of ["jwk", "spki"]) {
                const encoded = await subtle.exportKey(format, rsa.publicKey);
                const key = await subtle.importKey(format, encoded, rsaAlgorithm, true, ["verify"]);
                if (!await subtle.verify(rsaAlgorithm, key, rsaSignature, data)) throw Error("RSA round trip");
              }
              const ecAlgorithm = { name: "ECDSA", namedCurve: "P-256" };
              const ec = await subtle.generateKey(ecAlgorithm, true, ["sign", "verify"]);
              const signing = { name: "ECDSA", hash: "SHA-256" };
              const signature = await subtle.sign(signing, ec.privateKey, data);
              const publicJwk = await subtle.exportKey("jwk", ec.publicKey);
              const imported = await subtle.importKey("jwk", publicJwk, ecAlgorithm, true, ["verify"]);
              if (!await subtle.verify(signing, imported, signature, data)) throw Error("EC round trip");
              return results.join(",");
            })()
            "#,
        )
        .expect("crypto script should run");
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("crypto script should resolve");
    assert_eq!(
        string(&mut js_runtime, result),
        "true,true,true,true,true,true,true,true,true,true"
    );
}

/// A branded object whose description has no `type` makes the
/// deserializer read `type` through Object.prototype. With a getter
/// there, that ran JavaScript inside V8's no-JavaScript deserializer
/// scope, which V8 answers by aborting the process.
#[test]
#[serial]
fn structured_clone_survives_scripts_run_by_the_deserializer() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            const branded = { [Symbol.for("dd.hostObject")]() { return {}; } };
            Object.defineProperty(Object.prototype, "type", { configurable: true, get() { return "Blob"; } });
            let outcome;
            try {
              outcome = typeof structuredClone([branded]);
            } catch (error) {
              outcome = error.name;
            } finally {
              delete Object.prototype.type;
            }
            outcome
            "#,
        )
        .expect("structuredClone should not abort");
    let outcome = string(&mut js_runtime, result);
    assert!(
        ["object", "TypeError", "DataCloneError"].contains(&outcome.as_str()),
        "{outcome}"
    );
}

/// The AES-OCB cipher only takes 12-byte nonces, but any nonce of 1 to
/// 15 bytes reached `GenericArray::from_slice`, which panicked on the
/// blocking thread; `.await.unwrap()` then re-raised the panic on the
/// isolate's thread, from plain `crypto.subtle.encrypt` calls.
#[test]
#[serial]
fn web_crypto_aes_ocb_rejects_nonces_it_cannot_use() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    // The script starts async ops before its first await.
    let _context = runtime.enter();
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const subtle = crypto.subtle;
              const data = new TextEncoder().encode("dd");
              const key = await subtle.generateKey({ name: "AES-OCB", length: 128 }, false, ["encrypt", "decrypt"]);
              const iv = new Uint8Array(12);
              const sealed = await subtle.encrypt({ name: "AES-OCB", iv }, key, data);
              const results = [new TextDecoder().decode(await subtle.decrypt({ name: "AES-OCB", iv }, key, sealed))];
              for (const length of [1, 6, 8, 11, 13, 15]) {
                for (const [op, input] of [["encrypt", data], ["decrypt", sealed]]) {
                  try {
                    await subtle[op]({ name: "AES-OCB", iv: new Uint8Array(length) }, key, input);
                    results.push(`${op} with ${length} bytes succeeded`);
                  } catch (error) {
                    results.push(error instanceof DOMException ? error.name : String(error));
                  }
                }
              }
              return results.join(",");
            })()
            "#,
        )
        .expect("crypto script should run");
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("crypto script should resolve");
    let expected = std::iter::once("dd")
        .chain(std::iter::repeat_n("NotSupportedError", 12))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(string(&mut js_runtime, result), expected);
}

#[test]
#[serial]
fn webassembly_streaming_compiles_responses() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start from snapshot");
    // (module (func (export "add") (param i32 i32) (result i32) local.get 0 local.get 1 i32.add))
    let result = js_runtime
        .execute_script(
            "<dd:test>",
            r#"
            (async () => {
              const bytes = new Uint8Array([0,97,115,109,1,0,0,0,1,7,1,96,2,127,127,1,127,3,2,1,0,7,7,1,3,97,100,100,0,0,10,9,1,7,0,32,0,32,1,106,11]);
              const wasm = (body) => new Response(body, { headers: { "content-type": "application/wasm" } });
              const { instance } = await WebAssembly.instantiateStreaming(wasm(bytes));
              const module = await WebAssembly.compileStreaming(Promise.resolve(wasm(bytes)));
              let rejected = "no";
              try {
                await WebAssembly.compileStreaming(new Response(bytes));
              } catch (error) {
                rejected = error.message;
              }
              return [instance.exports.add(19, 23), module instanceof WebAssembly.Module, rejected].join("|");
            })()
            "#,
        )
        .expect("wasm script should run");
    let result = runtime
        .block_on(js_runtime.resolve(result))
        .expect("wasm script should resolve");
    assert_eq!(
        string(&mut js_runtime, result),
        "42|true|Invalid WebAssembly content type"
    );
}

#[test]
#[serial]
fn unscoped_fetch_is_a_development_runtime_capability() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");
    let _entered = runtime.enter();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    let server = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut socket, _) = listener.accept().expect("accept");
        let mut request = [0u8; 4096];
        let _ = socket.read(&mut request);
        socket
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 7\r\nconnection: close\r\n\r\nmodules")
            .expect("respond");
    });
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let source = format!(
        r#"
        const body = await globalThis.__dd_raw_host_fetch("http://{address}/module").then((response) => response.text());
        export default {{ fetch() {{ return new Response(body); }} }};
        "#
    );

    let dev = IsolatePolicy {
        unscoped_fetch: true,
        ..IsolatePolicy::default()
    };
    let mut js_runtime =
        new_runtime_from_snapshot_with_heap_limit(snapshot, dev, 0, ModuleRegistry::default())
            .expect("dev runtime should start");
    runtime
        .block_on(load_worker(&mut js_runtime, &source))
        .expect("module evaluation should fetch from the dev server");
    let body = execute_internal(
        &mut js_runtime,
        "return Promise.resolve(__bootstrap.dd.worker.fetch(new Request('http://worker/'))).then((response) => response.text())",
    );
    let body = runtime
        .block_on(js_runtime.resolve(body))
        .expect("worker fetch should resolve");
    assert_eq!(string(&mut js_runtime, body), "modules");
    server.join().expect("server thread");
    drop(js_runtime);

    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("runtime should start");
    let refused = execute_internal(
        &mut js_runtime,
        r#"
        return typeof globalThis.__dd_raw_host_fetch === "undefined"
          ? __bootstrap.dd.unscopedFetch("http://127.0.0.1:9/").then(() => "fetched", (error) => error.message)
          : "exposed";
        "#,
    );
    let refused = runtime
        .block_on(js_runtime.resolve(refused))
        .expect("probe should resolve");
    assert_eq!(
        string(&mut js_runtime, refused),
        "fetch outside a request is only available in the development runtime"
    );
}

#[test]
fn bare_imports_need_a_relative_prefix() {
    assert_eq!(
        resolve_import("./b.js", "file:///dd/a.js")
            .unwrap()
            .as_str(),
        "file:///dd/b.js"
    );
    assert_eq!(
        resolve_import("https://example.com/x.js", "file:///dd/a.js")
            .unwrap()
            .as_str(),
        "https://example.com/x.js"
    );
    assert_eq!(
        resolve_import("lodash", "file:///dd/a.js").unwrap_err(),
        "Relative import path \"lodash\" not prefixed with / or ./ or ../ from \"file:///dd/a.js\""
    );
}

#[test]
#[serial]
fn worker_fetch_hibernates_and_resumes_across_real_http_io() {
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::{Semaphore, oneshot};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime should build");

    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind gated test HTTP server");
        let address = listener.local_addr().expect("local addr");

        let (step1_arrived_tx, step1_arrived_rx) = oneshot::channel::<()>();
        let (step1_release_tx, step1_release_rx) = oneshot::channel::<()>();
        let (step2_arrived_tx, step2_arrived_rx) = oneshot::channel::<()>();
        let (step2_release_tx, step2_release_rx) = oneshot::channel::<()>();

        let server_task = tokio::spawn(async move {
            // Hop 1: hold HTTP response open until isolate is hibernated and dropped.
            let (mut s1, _) = listener.accept().await.expect("accept hop 1");
            let mut buf = [0u8; 4096];
            let n = s1.read(&mut buf).await.expect("read hop 1");
            let req1 = String::from_utf8_lossy(&buf[..n]);
            assert!(req1.starts_with("GET /step1 "), "unexpected hop 1: {req1}");
            let _ = step1_arrived_tx.send(());
            step1_release_rx.await.expect("release hop 1");
            s1.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 14\r\nconnection: close\r\n\r\nfirst-response",
            )
            .await
            .expect("write hop 1");
            let _ = s1.shutdown().await;

            // Hop 2: hold second HTTP response open until woken isolate hibernates again.
            let (mut s2, _) = listener.accept().await.expect("accept hop 2");
            let n2 = s2.read(&mut buf).await.expect("read hop 2");
            let req2 = String::from_utf8_lossy(&buf[..n2]);
            assert!(req2.starts_with("GET /step2 "), "unexpected hop 2: {req2}");
            let _ = step2_arrived_tx.send(());
            step2_release_rx.await.expect("release hop 2");
            s2.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 15\r\nconnection: close\r\n\r\nsecond-response",
            )
            .await
            .expect("write hop 2");
            let _ = s2.shutdown().await;
        });

        let snapshot = build_bootstrap_snapshot()
            .await
            .expect("bootstrap snapshot should build");
        let policy = IsolatePolicy::default();
        let mut js_runtime = new_runtime_from_snapshot_with_heap_limit(
            snapshot,
            policy,
            0,
            ModuleRegistry::default(),
        )
        .expect("runtime 1 should start");

        let completion_slot: Rc<RefCell<Option<Result<common::WorkerOutput>>>> =
            Rc::new(RefCell::new(None));
        let completion_sink = Rc::clone(&completion_slot);
        {
            let op_state_rc = js_runtime.op_state();
            let mut op_state = op_state_rc.borrow_mut();
            op_state.put(crate::ops::IsolateEventSender(Rc::new(move |event| {
                if let crate::ops::IsolateEventPayload::Completion { result, .. } = event {
                    *completion_sink.borrow_mut() = Some(result);
                }
                true
            })));
            op_state.put(crate::ops::RuntimeExecutionLimits {
                max_request_body_bytes: 1024 * 1024,
                max_response_body_bytes: 1024 * 1024,
                max_isolate_heap_bytes: 0,
                max_buffered_response_bytes: 1024 * 1024,
                response_byte_budget: Arc::new(Semaphore::new(1024 * 1024)),
            });
            op_state.put(crate::ops::HttpPreparedBodies::default());
            op_state.put(crate::ops::HttpPreparedHeaders::default());
            op_state.put(crate::ops::RequestInvocationHandles::default());
            op_state.put(crate::ops::WorkerDeploymentHandles::default());
            op_state.put(crate::ops::RequestBodyStreams::default());
            op_state.put(crate::ops::ActiveRequestContextHandles::default());
            op_state.put(crate::ops::RequestSecretContexts::default());
            op_state.put(crate::ops::MemoryRequestScopes::default());
            op_state.put(crate::ops::MemoryCommandHandles::default());
            op_state.put(crate::ops::MemoryByteHandles::default());
            op_state.put(crate::ops::MemoryBatchHandles::default());
            op_state.put(crate::ops::MemoryReadHandles::default());
            op_state.put(crate::ops::ServiceFetchAborts::default());
        }

        let worker_source = format!(
            r#"
            export default {{
              async fetch(request) {{
                const key = {{ url: request.url }};
                const meta = new WeakMap();
                meta.set(key, {{ label: "steam-deck", arr: new Uint8Array([3, 5, 7]) }});
                const url = new URL("https://example.org/a?x=1");
                const params = url.searchParams;
                const decoder = new TextDecoder("utf-8", {{ fatal: true }});
                decoder.decode(new Uint8Array([0xe2]), {{ stream: true }});
                const queued = new ReadableStream({{
                  type: "bytes",
                  start(controller) {{
                    controller.enqueue(new Uint8Array([41, 42]));
                    controller.close();
                  }}
                }});
                let blob = new Blob(["xy", "z"]);
                for (let i = 0; i < 27; i++) blob = new Blob([blob, blob]);
                const objectURL = URL.createObjectURL(blob.slice(-5, -1, "text/plain"));
                const held = new Request(objectURL, {{ headers: {{range: "bytes=1-2"}} }});
                const cryptoKey = structuredClone(await crypto.subtle.importKey("raw", new Uint8Array(32),
                  {{name:"HMAC",hash:"SHA-256"}}, false, ["sign"]));
                let stage = 1;

                const res1 = await fetch("http://{address}/step1", {{
                  headers: {{ "x-hop": "1" }},
                }});
                const body1 = await res1.text();
                params.append("x", "2");
                decoder.decode(new Uint8Array([0x82]), {{ stream: true }});
                const full = await fetch(objectURL);
                URL.revokeObjectURL(objectURL);
                stage += 10;

                const res2 = await fetch("http://{address}/step2", {{
                  headers: {{ "x-hop": "2" }},
                }});
                const body2 = await res2.text();
                stage += 100;

                const sig = await crypto.subtle.sign("HMAC",cryptoKey,new Uint8Array());
                if (sig.byteLength !== 32 || cryptoKey.extractable) throw Error("hibernated key");
                const saved = meta.get(key);
                return new Response(
                  [url.search, decoder.decode(new Uint8Array([0xac])), (await new Response(queued).bytes())[1],
                   saved.label, saved.arr[2], stage, body1, body2, await full.text(),
                   await (await fetch(held)).text()].join("|"),
                  {{ status: 201, headers: {{ "x-hibernated": "2-hops" }} }},
                );
              }},
            }};
            "#
        );
        load_worker(&mut js_runtime, &worker_source)
            .await
            .expect("worker should load");
        install_worker_deployment_config(
            &mut js_runtime,
            WorkerDeploymentPayload {
                kv_bindings: Vec::new(),
                memory_bindings: Vec::new(),
                service_bindings: Vec::new(),
            },
        )
        .expect("deployment config should install");

        let (request_context_handle, completion_handle) = {
            let op_state_rc = js_runtime.op_state();
            let mut op_state = op_state_rc.borrow_mut();
            let request_context_handle = crate::ops::register_request_secret_context(
                &mut op_state,
                crate::ops::RequestExecutionContext::new(crate::ops::RequestExecutionContextInit {
                    worker_name: "hibernate-worker".to_string(),
                    generation: 1,
                    service_bindings: Vec::new(),
                    egress_allow_hosts: vec![format!("private:{address}")],
                }),
            );
            let completion_handle = crate::ops::register_active_request_context(
                &mut op_state,
                "req-hibernate-1".to_string(),
                "tok-1".to_string(),
                request_context_handle,
            );
            (request_context_handle, completion_handle)
        };

        dispatch_worker_request(
            &mut js_runtime,
            WorkerDispatchRequest {
                request_id: "req-hibernate-1",
                request_context_handle,
                completion_handle,
                memory_request_scope_handle: 0,
                request_body_stream_handle: 0,
                stream_response: false,
                memory_call: None,
                dispatched_at: None,
                request: WorkerInvocation {
                    request_id: "req-hibernate-1".to_string(),
                    method: "GET".to_string(),
                    url: "http://worker/hibernate".to_string(),
                    headers: Vec::new(),
                    body: Vec::new(),
                },
            },
        )
        .expect("dispatch worker request");

        // Advance past op_http_prepare until op_http_fetch has sent GET /step1 and parked.
        let mut arrived1 = Box::pin(step1_arrived_rx);
        poll_fn(|cx| {
            let _ = js_runtime.poll_event_loop(cx);
            let has_fetch = js_runtime
                .pending_io_tickets()
                .iter()
                .any(|t| t.op_name == "op_http_fetch");
            if has_fetch && arrived1.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;

        // ---- SLEEP #1: serialize isolate to portable bytes and DROP runtime 1 (0 MiB RAM!) ----
        let t_sleep1 = Instant::now();
        let mut hib1 = js_runtime.hibernate(&[]).expect("hibernate at hop 1");
        let sleep1_ms = t_sleep1.elapsed().as_secs_f64() * 1000.0;
        let bytes1 = hib1.bytes().to_vec();
        let heap1_bytes = hib1.heap_snapshot_bytes();
        let mut detached1 = hib1.take_detached_futures();
        assert_eq!(detached1.len(), 1);
        assert_eq!(detached1[0].op_name(), "op_http_fetch");

        // Isolate 1 is gone! Release HTTP server hop #1 and finish reqwest I/O while asleep.
        step1_release_tx.send(()).expect("release server hop 1");
        let (fetch1_id, fetch1_res) = detached1.remove(0).wait().await;
        assert!(fetch1_res.is_ok(), "hop 1 fetch failed: {fetch1_res:?}");

        // ---- WAKE #1 into brand-new Runtime 2 ----
        let t_wake1 = Instant::now();
        let mut woken2 = wake_runtime_from_hibernation(
            snapshot,
            policy,
            0,
            ModuleRegistry::default(),
            &bytes1,
        )
        .expect("wake at hop 1");
        let wake1_ms = t_wake1.elapsed().as_secs_f64() * 1000.0;
        transfer_hibernated_host_state(&hib1.op_state(), &woken2.runtime.op_state());
        drop(hib1);

        woken2
            .runtime
            .settle_pending_op(fetch1_id, fetch1_res)
            .expect("settle hop 1 fetch");

        // Advance Runtime 2 through res1.text() + op_http_prepare until GET /step2 parks!
        let mut arrived2 = Box::pin(step2_arrived_rx);
        poll_fn(|cx| {
            let _ = woken2.runtime.poll_event_loop(cx);
            let has_fetch = woken2
                .runtime
                .pending_io_tickets()
                .iter()
                .any(|t| t.op_name == "op_http_fetch");
            if has_fetch && arrived2.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;

        // ---- SLEEP #2: serialize Runtime 2 and DROP it completely ----
        let t_sleep2 = Instant::now();
        let mut hib2 = woken2.runtime.hibernate(&[]).expect("hibernate at hop 2");
        let sleep2_ms = t_sleep2.elapsed().as_secs_f64() * 1000.0;
        let bytes2 = hib2.bytes().to_vec();
        let mut detached2 = hib2.take_detached_futures();
        assert_eq!(detached2.len(), 1);
        assert_eq!(detached2[0].op_name(), "op_http_fetch");

        // Isolate 2 is gone! Release HTTP server hop #2 and finish reqwest I/O while asleep.
        step2_release_tx.send(()).expect("release server hop 2");
        let (fetch2_id, fetch2_res) = detached2.remove(0).wait().await;
        assert!(fetch2_res.is_ok(), "hop 2 fetch failed: {fetch2_res:?}");

        // ---- WAKE #2 into brand-new Runtime 3 and finish the worker request ----
        let t_wake2 = Instant::now();
        let mut woken3 = wake_runtime_from_hibernation(
            snapshot,
            policy,
            0,
            ModuleRegistry::default(),
            &bytes2,
        )
        .expect("wake at hop 2");
        let wake2_ms = t_wake2.elapsed().as_secs_f64() * 1000.0;
        transfer_hibernated_host_state(&hib2.op_state(), &woken3.runtime.op_state());
        drop(hib2);

        woken3
            .runtime
            .settle_pending_op(fetch2_id, fetch2_res)
            .expect("settle hop 2 fetch");
        woken3
            .runtime
            .run_event_loop()
            .await
            .expect("finish worker event loop");

        server_task.await.expect("server task clean");

        let output = completion_slot
            .borrow_mut()
            .take()
            .expect("worker completion should fire")
            .expect("worker response should succeed");
        assert_eq!(output.status, 201);
        assert!(
            output
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("x-hibernated") && v == "2-hops"),
            "missing x-hibernated header: {:?}",
            output.headers
        );
        assert_eq!(
            String::from_utf8(output.body).expect("utf8 body"),
            "?x=1&x=2|€|42|steam-deck|7|111|first-response|second-response|yzxy|zx"
        );

        eprintln!(
            "[dd worker fetch hibernation] bytes1={} ({:.2} MiB, heap={:.2} MiB) sleep1={:.2}ms wake1={:.2}ms | bytes2={} ({:.2} MiB) sleep2={:.2}ms wake2={:.2}ms",
            bytes1.len(),
            bytes1.len() as f64 / (1024.0 * 1024.0),
            heap1_bytes as f64 / (1024.0 * 1024.0),
            sleep1_ms,
            wake1_ms,
            bytes2.len(),
            bytes2.len() as f64 / (1024.0 * 1024.0),
            sleep2_ms,
            wake2_ms,
        );
    });
}

#[test]
#[serial]
fn fast_response_headers_and_url_search_params_preserve_webidl_semantics() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let snapshot = runtime
        .block_on(build_bootstrap_snapshot())
        .expect("bootstrap snapshot should build");
    let mut js_runtime = new_runtime_from_snapshot(snapshot, false, ModuleRegistry::default())
        .expect("bootstrap runtime should load");

    let value = js_runtime
        .execute_script(
            "<dd:fast-paths>",
            r##"(async () => {
              // 1. Fast plain ResponseInit paths: HTML, 204, 404, custom headers, Response.json
              const html = new Response("<p>hi</p>", {
                headers: { "content-type": "text/html; charset=utf-8" },
              });
              const htmlClone = html.clone();
              if (html.status !== 200 || !html.ok || html.headers.get("content-type") !== "text/html; charset=utf-8") {
                throw new Error("html response mismatch");
              }
              if ((await html.text()) !== "<p>hi</p>" || (await htmlClone.text()) !== "<p>hi</p>") {
                throw new Error("html clone body mismatch");
              }

              const noContent = new Response(null, { status: 204 });
              if (noContent.status !== 204 || noContent.bodyUsed || [...noContent.headers].length !== 0) {
                throw new Error("204 mismatch");
              }

              const notFound = new Response("missing", { status: 404, statusText: "Nope" });
              if (notFound.status !== 404 || notFound.ok || notFound.statusText !== "Nope"
                  || notFound.headers.get("content-type") !== "text/plain;charset=UTF-8") {
                throw new Error("404 mismatch");
              }

              const multi = new Response("ok", { headers: { "X-A": " 1 ", "x-a": "2" } });
              if (multi.headers.get("x-a") !== "1, 2" || multi.headers.get("content-type") !== "text/plain;charset=UTF-8") {
                throw new Error("multi-header mismatch: " + multi.headers.get("x-a"));
              }

              const jsonResp = Response.json({ n: 7 }, { status: 201, headers: { "x-custom": "\tval " } });
              if (jsonResp.status !== 201 || jsonResp.headers.get("x-custom") !== "val"
                  || jsonResp.headers.get("content-type") !== "application/json"
                  || (await jsonResp.text()) !== '{"n":7}') {
                throw new Error("Response.json init mismatch");
              }

              // 2. WebIDL dictionary evaluation order and single-getter invocation on fallback
              const order = [];
              const rFallback = new Response("ok", {
                get headers() { order.push("headers"); return new Headers({ "x-from": "headers" }); },
                get status() { order.push("status"); return 202; },
                get statusText() { order.push("statusText"); return "Accepted"; },
              });
              if (order.join(",") !== "headers,status,statusText" || rFallback.status !== 202
                  || rFallback.headers.get("x-from") !== "headers") {
                throw new Error("WebIDL getter order mismatch: " + order.join(","));
              }

              // Proxy init and Proxy headers must still run traps
              const traps = [];
              const proxied = new Response("p", new Proxy({ status: 201 }, {
                get(target, prop, recv) { traps.push(String(prop)); return Reflect.get(target, prop, recv); },
              }));
              if (proxied.status !== 201 || traps.join(",") !== "headers,status,statusText") {
                throw new Error("Proxy init mismatch: " + traps.join(","));
              }

              // Enumerable Symbol header key must throw TypeError
              let symThrew = false;
              try {
                new Response("x", { headers: { [Symbol("k")]: "v" } });
              } catch (e) {
                symThrew = e instanceof TypeError;
              }
              if (!symThrew) throw new Error("Symbol header key did not throw TypeError");

              // Invalid header name / value must throw TypeError
              for (const bad of [{ "bad name": "1" }, { "x-a": "a\nb" }, { "x-a": "a\0b" }]) {
                let threw = false;
                try { new Response("x", { headers: bad }); } catch (e) { threw = e instanceof TypeError; }
                if (!threw) throw new Error("invalid header did not throw");
              }

              // 3. Sharded URL prefix cache + lazy URLSearchParams
              for (let i = 0; i < 6; i++) {
                const u = new URL("http://example.com/items?k=" + i + "&tag=v" + i);
                if (u.pathname !== "/items" || u.searchParams.get("k") !== String(i)
                    || u.searchParams.get("tag") !== "v" + i || !u.searchParams.has("k")
                    || u.searchParams.has("missing") || u.searchParams.size !== 2) {
                  throw new Error("sharded URL mismatch at " + i);
                }
                if (JSON.stringify([...u.searchParams]) !== JSON.stringify([["k", String(i)], ["tag", "v" + i]])) {
                  throw new Error("URLSearchParams iteration mismatch");
                }
                u.searchParams.set("k", "next");
                if (u.href !== "http://example.com/items?k=next&tag=v" + i) {
                  throw new Error("URLSearchParams mutation sync mismatch: " + u.href);
                }
              }

              // Edge URLs must fall back cleanly to Rust parser
              const trailingQ = new URL("http://example.com/items?");
              if (trailingQ.search !== "" || trailingQ.href !== "http://example.com/items?") {
                throw new Error("trailing ? mismatch");
              }
              const encoded = new URL("http://example.com/items?k=a+b%20c#frag");
              if (encoded.searchParams.get("k") !== "a b c" || encoded.hash !== "#frag") {
                throw new Error("encoded/hash URL mismatch");
              }

              // 4. Packed URL components, URL.length / URLSearchParams.length, and private-field branding
              if (URL.length !== 1 || URLSearchParams.length !== 0) {
                throw new Error("ctor length mismatch: " + URL.length + "," + URLSearchParams.length);
              }
              const full = new URL("https://api-1.example.com:8443/v1/items?a&b=1&key=val#top");
              if (full.protocol !== "https:" || full.hostname !== "api-1.example.com"
                  || full.port !== "8443" || full.host !== "api-1.example.com:8443"
                  || full.origin !== "https://api-1.example.com:8443"
                  || full.pathname !== "/v1/items" || full.search !== "?a&b=1&key=val"
                  || full.hash !== "#top" || full.username !== "" || full.password !== "") {
                throw new Error("packed URL component mismatch");
              }
              if (full.searchParams.get("a&b") !== null || full.searchParams.has("a&b")
                  || full.searchParams.get("a") !== "" || full.searchParams.get("b") !== "1"
                  || full.searchParams.get("key") !== "val"
                  || full.searchParams.get("\uD800") !== null) {
                throw new Error("URLSearchParams delimiter/surrogate mismatch");
              }
              const eqVal = new URL("http://127.0.0.1:8080/q?a=b=c");
              if (eqVal.searchParams.get("a=b") !== null || eqVal.searchParams.get("a") !== "b=c") {
                throw new Error("URLSearchParams '=' in key mismatch");
              }
              const emptyUsp = new URL("http://127.0.0.1/empty").searchParams;
              let symNameThrew = false;
              try { emptyUsp.get(Symbol("x")); } catch (e) { symNameThrew = e instanceof TypeError; }
              if (!symNameThrew) throw new Error("empty URLSearchParams.get(Symbol) did not throw");

              // Private-field branding must reject non-instances and Object.create(usp)
              const derivedUsp = Object.create(full.searchParams);
              for (const invoke of [
                () => URLSearchParams.prototype.get.call({}, "a"),
                () => URLSearchParams.prototype.get.call(derivedUsp, "a"),
                () => URLSearchParams.prototype.has.call(derivedUsp, "a"),
                () => URLSearchParams.prototype.entries.call(derivedUsp),
                () => URLSearchParams.prototype.forEach.call(derivedUsp, () => {}),
                () => Object.getOwnPropertyDescriptor(URLSearchParams.prototype, "size").get.call(derivedUsp),
                () => Object.getOwnPropertyDescriptor(URL.prototype, "href").get.call({}),
                () => Object.getOwnPropertyDescriptor(URL.prototype, "href").set.call({}, "http://example.com/"),
                () => new Response(derivedUsp),
              ]) {
                let threw = false;
                try { invoke(); } catch (e) { threw = e instanceof TypeError; }
                if (!threw) throw new Error("brand check did not throw TypeError");
              }

              // URL.parse / URL.canParse / href setter reset
              if (!URL.canParse("http://127.0.0.1:8080/ok?k=1") || URL.canParse("not a url")) {
                throw new Error("URL.canParse mismatch");
              }
              const parsed = URL.parse("http://127.0.0.1:8080/ok?k=1");
              if (!parsed || parsed.pathname !== "/ok" || parsed.searchParams.get("k") !== "1") {
                throw new Error("URL.parse mismatch");
              }
              parsed.href = "https://example.org/next?k=2";
              if (parsed.pathname !== "/next" || parsed.searchParams.get("k") !== "2") {
                throw new Error("URL.href setter reset mismatch");
              }
              return "ok";
            })()"##,
        )
        .expect("script should execute");
    let resolved = runtime
        .block_on(js_runtime.resolve(value))
        .expect("script promise should resolve");
    assert_eq!(string(&mut js_runtime, resolved), "ok");
}
