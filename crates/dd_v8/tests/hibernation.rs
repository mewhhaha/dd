use dd_v8::{
    HibernationCompression, JsRuntime, ModuleCode, ModuleLoader, ModuleSource, ModuleType, OpDecl,
    OpError, OpState, RuntimeOptions, WireValue, op_async,
};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Instant;
use tokio::sync::oneshot;

struct GateState {
    channels: HashMap<String, oneshot::Receiver<Result<String, String>>>,
}

async fn op_slow_io(state: Rc<RefCell<OpState>>, key: String) -> Result<String, OpError> {
    let rx = state
        .borrow_mut()
        .try_borrow_mut::<GateState>()
        .and_then(|g| g.channels.remove(&key));
    let Some(rx) = rx else {
        // Never resolves unless externally settled after hibernation.
        return std::future::pending().await;
    };
    match rx.await {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(msg)) => Err(OpError::type_error(msg)),
        Err(_) => Err(OpError::new("gate sender dropped")),
    }
}

async fn op_slow_bytes(_state: Rc<RefCell<OpState>>, tag: String) -> Result<Vec<u8>, OpError> {
    let _ = tag;
    std::future::pending().await
}

fn test_ops() -> Vec<OpDecl> {
    vec![op_async!(op_slow_io), op_async!(op_slow_bytes)]
}

struct MapLoader(HashMap<String, String>);

impl ModuleLoader for MapLoader {
    fn resolve(&self, specifier: &str, _referrer: &str) -> Result<String, String> {
        Ok(specifier.to_string())
    }

    fn load(&self, name: &str, requested_type: ModuleType) -> Result<ModuleSource, String> {
        let src = self
            .0
            .get(name)
            .ok_or_else(|| format!("missing module {name}"))?;
        Ok(ModuleSource::new(
            requested_type,
            ModuleCode::String(src.clone()),
        ))
    }
}

#[tokio::test]
async fn hibernate_wake_multi_hop_async_closures_weakmap_and_modules() {
    let mut modules = HashMap::new();
    modules.insert(
        "file:///helper.js".to_string(),
        r#"
        export const prefix = "deck";
        export function combine(a, b, c) {
          return `${prefix}:${a}:${b}:${c}`;
        }
        "#
        .to_string(),
    );
    modules.insert(
        "file:///main.js".to_string(),
        r#"
        import { combine } from "file:///helper.js";
        export async function runWorkflow(ops, seed) {
          const token = { id: seed };
          const wm = new WeakMap();
          wm.set(token, { stage: 1, buf: new Uint8Array([7, 11, 13]) });
          let localCount = seed * 10;

          // First async I/O hop — isolate will hibernate to bytes and drop here!
          const first = await ops.op_slow_io("hop-1");
          localCount += 5;
          const meta1 = wm.get(token);

          // Second async I/O hop (returns binary Uint8Array via WireValue::Bytes)
          const raw = await ops.op_slow_bytes("hop-2");
          let sum = 0;
          for (let i = 0; i < raw.length; i++) sum += raw[i];

          // Third async I/O hop — will reject and be caught in JS try/catch!
          let caught = "none";
          try {
            await ops.op_slow_io("hop-3-err");
          } catch (err) {
            caught = `${err.name}:${err.message}`;
          }

          return combine(
            `${first}#${localCount}#${meta1.buf[2]}`,
            `bytes=${sum}`,
            caught,
          );
        }
        "#
        .to_string(),
    );
    let loader: Rc<dyn ModuleLoader> = Rc::new(MapLoader(modules));

    let mut rt1 = JsRuntime::new(RuntimeOptions {
        ops: test_ops(),
        module_loader: Some(Rc::clone(&loader)),
        ..Default::default()
    })
    .expect("create runtime 1");

    let mod_id = rt1
        .load_main_module("file:///main.js", None)
        .expect("load main module");
    rt1.evaluate_module(mod_id).await.expect("eval main module");
    let ns = rt1.module_namespace(mod_id).expect("namespace");
    let run_fn = rt1.get_property(&ns, "runWorkflow").expect("runWorkflow");

    let ops_val = rt1
        .execute_with_ops("<ops>", "return ops;")
        .expect("get ops object");
    let seed_val = rt1.to_js(&4i32).expect("seed");

    let promise1 = rt1
        .call_function(&run_fn, &[ops_val, seed_val])
        .expect("start workflow");
    rt1.drain_microtasks().expect("drain to hop 1");
    assert!(
        rt1.try_resolve_settled(&promise1)
            .expect("check pending")
            .is_none(),
        "workflow should be suspended at hop 1"
    );

    // ---- Sleep #1: hibernate to portable bytes and drop Runtime 1 completely ----
    let t_sleep1 = Instant::now();
    let hib1 = rt1.hibernate(&[&promise1]).expect("hibernate #1");
    let sleep1_ms = t_sleep1.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(hib1.pending_ops().len(), 1);
    assert_eq!(hib1.pending_ops()[0].op_name, "op_slow_io");
    assert_eq!(
        hib1.pending_ops()[0].args,
        vec![WireValue::String("hop-1".to_string())]
    );
    let ticket1_id = hib1.pending_ops()[0].id;
    let bytes1 = hib1.into_bytes();
    assert!(!bytes1.is_empty());

    // Tampered and mismatched-op payloads must be rejected cleanly.
    let mut tampered = bytes1.clone();
    let mid = tampered.len() / 2;
    tampered[mid] ^= 0x5A;
    assert!(
        JsRuntime::wake(
            RuntimeOptions {
                ops: test_ops(),
                ..Default::default()
            },
            &tampered,
        )
        .is_err(),
        "tampered bytes must fail SHA-256 verification"
    );
    assert!(
        JsRuntime::wake(RuntimeOptions::default(), &bytes1).is_err(),
        "mismatched op table must fail wake"
    );

    // ---- Wake #1 in brand-new Runtime 2 ----
    let t_wake1 = Instant::now();
    let woken2 = JsRuntime::wake(
        RuntimeOptions {
            ops: test_ops(),
            module_loader: Some(Rc::clone(&loader)),
            ..Default::default()
        },
        &bytes1,
    )
    .expect("wake #1");
    let wake1_ms = t_wake1.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(woken2.retained.len(), 1);
    assert_eq!(woken2.pending_ops.len(), 1);
    let mut rt2 = woken2.runtime;
    let promise2 = woken2.retained.into_iter().next().unwrap();

    // Settle hop #1 -> JS runs past first await and parks at op_slow_bytes("hop-2")!
    rt2.settle_pending_op(ticket1_id, Ok(WireValue::String("alpha".to_string())))
        .expect("settle hop 1");
    let tickets2 = rt2.pending_io_tickets();
    assert_eq!(tickets2.len(), 1);
    assert_eq!(tickets2[0].op_name, "op_slow_bytes");
    assert_eq!(
        tickets2[0].args,
        vec![WireValue::String("hop-2".to_string())]
    );
    let ticket2_id = tickets2[0].id;

    // ---- Sleep #2 -> Wake #2 in Runtime 3 ----
    let hib2 = rt2.hibernate(&[&promise2]).expect("hibernate #2");
    let bytes2 = hib2.into_bytes();
    let woken3 = JsRuntime::wake(
        RuntimeOptions {
            ops: test_ops(),
            module_loader: Some(Rc::clone(&loader)),
            ..Default::default()
        },
        &bytes2,
    )
    .expect("wake #2");
    let mut rt3 = woken3.runtime;
    let promise3 = woken3.retained.into_iter().next().unwrap();

    // Settle hop #2 with binary Uint8Array payload -> advances to hop #3!
    rt3.settle_pending_op(
        ticket2_id,
        Ok(WireValue::Bytes(vec![10, 20, 30, 40].into())),
    )
    .expect("settle hop 2");
    let tickets3 = rt3.pending_io_tickets();
    assert_eq!(tickets3.len(), 1);
    assert_eq!(tickets3[0].op_name, "op_slow_io");
    assert_eq!(
        tickets3[0].args,
        vec![WireValue::String("hop-3-err".to_string())]
    );
    let ticket3_id = tickets3[0].id;

    // Settle hop #3 with a TypeError rejection -> caught in JS try/catch!
    rt3.settle_pending_op(ticket3_id, Err(OpError::type_error("upstream timeout")))
        .expect("settle hop 3 error");
    assert!(rt3.pending_io_tickets().is_empty());

    let final_val = rt3
        .try_resolve_settled(&promise3)
        .expect("resolve final promise")
        .expect("promise should now be fulfilled");
    let text = rt3.value_to_string(&final_val).expect("to_string");
    assert_eq!(
        text,
        "deck:alpha#45#13:bytes=100:TypeError:upstream timeout"
    );

    eprintln!(
        "[dd_v8 hibernation] bytes={} ({:.2} KiB), sleep={:.2}ms, wake={:.2}ms",
        bytes1.len(),
        bytes1.len() as f64 / 1024.0,
        sleep1_ms,
        wake1_ms
    );
}

#[tokio::test]
async fn hibernate_detaches_and_reattaches_live_futures() {
    let (tx, rx) = oneshot::channel::<Result<String, String>>();
    let mut rt1 = JsRuntime::new(RuntimeOptions {
        ops: test_ops(),
        ..Default::default()
    })
    .expect("create runtime");
    let mut channels = HashMap::new();
    channels.insert("live-io".to_string(), rx);
    rt1.op_state().borrow_mut().put(GateState { channels });

    let promise1 = rt1
        .execute_with_ops(
            "<live>",
            r#"
            return (async () => {
              const x = 40;
              const resp = await ops.op_slow_io("live-io");
              return `${x + 2}:${resp}`;
            })();
            "#,
        )
        .expect("start async script");
    rt1.drain_microtasks().expect("drain");

    let mut hib = rt1.hibernate(&[&promise1]).expect("hibernate");
    let detached = hib.take_detached_futures();
    assert_eq!(detached.len(), 1);
    assert_eq!(detached[0].op_name(), "op_slow_io");
    let bytes = hib.into_bytes();

    // Runtime 1 is completely dropped now; send the I/O response while asleep!
    tx.send(Ok("woke-up".to_string())).expect("send I/O reply");

    // Wake into Runtime 2, reattach the detached future, and resolve normally!
    let woken = JsRuntime::wake(
        RuntimeOptions {
            ops: test_ops(),
            ..Default::default()
        },
        &bytes,
    )
    .expect("wake");
    let mut rt2 = woken.runtime;
    let promise2 = woken.retained.into_iter().next().unwrap();
    for fut in detached {
        rt2.reattach_pending_op(fut).expect("reattach");
    }
    let resolved = rt2.resolve(promise2).await.expect("resolve");
    assert_eq!(
        rt2.value_to_string(&resolved).expect("stringify"),
        "42:woke-up"
    );
}

#[tokio::test]
async fn hibernate_zstd_compresses_sharply_and_v1_raw_remains_decodable() {
    let make_rt = || {
        let mut rt = JsRuntime::new(RuntimeOptions {
            ops: test_ops(),
            ..Default::default()
        })
        .expect("create runtime");
        let p = rt
            .execute_with_ops(
                "<cmp>",
                r#"
                return (async () => {
                  const arr = new Array(256).fill("dd-hibernation-compressible-payload");
                  const r = await ops.op_slow_io("cmp");
                  return `${arr.length}:${r}`;
                })();
                "#,
            )
            .expect("run");
        rt.drain_microtasks().expect("drain");
        (rt, p)
    };

    let (rt_raw, p_raw) = make_rt();
    let hib_raw = rt_raw
        .hibernate_with_compression(&[&p_raw], HibernationCompression::None)
        .expect("raw hibernate");
    let ticket_raw = hib_raw.pending_ops()[0].id;
    let raw_bytes = hib_raw.into_bytes();
    assert_eq!(&raw_bytes[8..12], &1u32.to_le_bytes());

    let (rt_zstd, p_zstd) = make_rt();
    let hib_zstd = rt_zstd
        .hibernate_with_compression(&[&p_zstd], HibernationCompression::Zstd { level: 1 })
        .expect("zstd hibernate");
    let ticket_zstd = hib_zstd.pending_ops()[0].id;
    let zstd_bytes = hib_zstd.into_bytes();
    assert_eq!(&zstd_bytes[8..12], &2u32.to_le_bytes());

    assert!(
        zstd_bytes.len() * 2 < raw_bytes.len(),
        "expected zstd ({} B) to be <50% of raw ({} B)",
        zstd_bytes.len(),
        raw_bytes.len()
    );

    // Both v1 raw and v2 zstd must wake cleanly.
    for (bytes, ticket_id, tag) in [
        (raw_bytes, ticket_raw, "raw"),
        (zstd_bytes, ticket_zstd, "zstd"),
    ] {
        let mut woken = JsRuntime::wake(
            RuntimeOptions {
                ops: test_ops(),
                ..Default::default()
            },
            &bytes,
        )
        .expect("wake");
        let p = woken.retained.into_iter().next().unwrap();
        woken
            .runtime
            .settle_pending_op(ticket_id, Ok(WireValue::String(tag.to_string())))
            .expect("settle");
        let val = woken
            .runtime
            .try_resolve_settled(&p)
            .expect("resolve")
            .expect("settled");
        assert_eq!(
            woken.runtime.value_to_string(&val).expect("str"),
            format!("256:{tag}")
        );
    }
}

#[tokio::test]
async fn wake_with_op_state_preserves_concurrent_in_flight_ops() {
    struct SharedLog(Vec<String>);

    async fn op_logged_gate(state: Rc<RefCell<OpState>>, key: String) -> Result<String, OpError> {
        let rx = state
            .borrow_mut()
            .try_borrow_mut::<GateState>()
            .and_then(|g| g.channels.remove(&key))
            .expect("missing gate");
        let val = rx.await.expect("gate send").expect("gate ok");
        state
            .borrow_mut()
            .borrow_mut::<SharedLog>()
            .0
            .push(format!("{key}={val}"));
        Ok(val)
    }

    let ops_fn = || vec![op_async!(op_logged_gate)];
    let (tx1, rx1) = oneshot::channel::<Result<String, String>>();
    let (tx2, rx2) = oneshot::channel::<Result<String, String>>();

    let mut rt1 = JsRuntime::new(RuntimeOptions {
        ops: ops_fn(),
        ..Default::default()
    })
    .expect("rt1");
    {
        let mut channels = HashMap::new();
        channels.insert("a".to_string(), rx1);
        channels.insert("b".to_string(), rx2);
        let os = rt1.op_state();
        let mut os = os.borrow_mut();
        os.put(GateState { channels });
        os.put(SharedLog(Vec::new()));
    }

    let p1 = rt1
        .execute_with_ops(
            "<par>",
            r#"
            return Promise.all([ops.op_logged_gate("a"), ops.op_logged_gate("b")])
              .then(([a, b]) => `${a}+${b}`);
            "#,
        )
        .expect("start");
    rt1.drain_microtasks().expect("drain");
    assert_eq!(rt1.pending_io_count(), 2);

    // Hibernate while BOTH ops are in-flight.
    let (bytes, mut detached, op_state, _) = rt1.hibernate(&[&p1]).expect("hib").into_parts();
    assert_eq!(detached.len(), 2);

    // Complete ONLY op "a" while asleep!
    tx1.send(Ok("first".to_string())).expect("send a");
    let first_fut = detached.remove(0);
    let (id1, res1) = first_fut.wait().await;

    // Wake reusing the EXACT SAME OpState and reattach op "b" (which still holds Rc<RefCell<OpState>>).
    let mut woken = JsRuntime::wake_with_op_state(
        RuntimeOptions {
            ops: ops_fn(),
            ..Default::default()
        },
        &bytes,
        Rc::clone(&op_state),
    )
    .expect("wake_with_op_state");
    let p2 = woken.retained.into_iter().next().unwrap();
    for rem in detached {
        woken.runtime.reattach_pending_op(rem).expect("reattach b");
    }
    woken
        .runtime
        .settle_pending_op(id1, res1)
        .expect("settle a");

    // Now complete op "b" AFTER wake — it must write into the exact same live OpState!
    tx2.send(Ok("second".to_string())).expect("send b");
    let resolved = woken.runtime.resolve(p2).await.expect("resolve");
    assert_eq!(
        woken.runtime.value_to_string(&resolved).expect("str"),
        "first+second"
    );
    let logged = woken
        .runtime
        .op_state()
        .borrow()
        .borrow::<SharedLog>()
        .0
        .clone();
    assert_eq!(logged, vec!["a=first".to_string(), "b=second".to_string()]);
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

/// Builds a valid Wasm module with:
/// - exported `memory` (1..4 pages)
/// - exported mutable i32 global `counter` (init = 10)
/// - exported `bump(delta: i32) -> i32`
/// - exported `sum_bytes(ptr: i32, len: i32) -> i32`
fn stateful_guest_wasm() -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];

    // Type section:
    // 0: (i32) -> (i32)
    // 1: (i32, i32) -> (i32)
    let types = [2, 0x60, 1, 0x7f, 1, 0x7f, 0x60, 2, 0x7f, 0x7f, 1, 0x7f];
    push_section(&mut wasm, 1, &types);

    // Function section: fn 0 -> type 0 (bump), fn 1 -> type 1 (sum_bytes)
    push_section(&mut wasm, 3, &[2, 0, 1]);

    // Memory section: 1 memory, min=1, max=4
    push_section(&mut wasm, 5, &[1, 0x01, 1, 4]);

    // Global section: global 0 mutable i32 = 10
    push_section(&mut wasm, 6, &[1, 0x7f, 0x01, 0x41, 10, 0x0b]);

    // Export section
    let mut exports = vec![4];
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0]);
    push_name(&mut exports, "counter");
    exports.extend_from_slice(&[0x03, 0]);
    push_name(&mut exports, "bump");
    exports.extend_from_slice(&[0x00, 0]);
    push_name(&mut exports, "sum_bytes");
    exports.extend_from_slice(&[0x00, 1]);
    push_section(&mut wasm, 7, &exports);

    // Code section
    // fn 0: global.get 0; local.get 0; i32.add; global.set 0; global.get 0; end
    let fn0 = [0, 0x23, 0, 0x20, 0, 0x6a, 0x24, 0, 0x23, 0, 0x0b];
    // fn 1(ptr=0, len=1): local acc=2, i=3
    let fn1 = [
        1, 2, 0x7f, // 2 i32 locals (acc=2, i=3)
        0x02, 0x40, // block
        0x03, 0x40, // loop
        0x20, 3, 0x20, 1, 0x4f, // i >=u len
        0x0d, 1, // br_if 1 (break)
        0x20, 2, // acc
        0x20, 0, 0x20, 3, 0x6a, // ptr + i
        0x2d, 0, 0, // i32.load8_u align=0 offset=0
        0x6a, 0x21, 2, // acc = acc + byte
        0x20, 3, 0x41, 1, 0x6a, 0x21, 3, // i += 1
        0x0c, 0,    // br 0
        0x0b, // end loop
        0x0b, // end block
        0x20, 2,    // return acc
        0x0b, // end fn
    ];
    let mut code = vec![2];
    push_leb_u32(&mut code, fn0.len() as u32);
    code.extend_from_slice(&fn0);
    push_leb_u32(&mut code, fn1.len() as u32);
    code.extend_from_slice(&fn1);
    push_section(&mut wasm, 10, &code);
    wasm
}

/// Builds a pure-Wasm `dd_handle` worker importing `dd::log` + `dd::now_ms`:
/// - increments mutable hit counter `g0` on each request
/// - logs the incoming request body via `dd::log`
/// - checks `dd::now_ms() > 0`
/// - returns `[b'0' + hits, now_ok_char, b':', ...input_bytes]` at offset 4096
/// - if input starts with `b'S'`, spins forever reading memory[0] (for termination test)
fn pure_wasm_handle_test_module() -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];

    // Types:
    // 0: (i32, i32) -> ()        (dd::log, dd_dealloc)
    // 1: () -> (i64)             (dd::now_ms)
    // 2: (i32) -> (i32)          (dd_alloc)
    // 3: (i32, i32) -> (i64)     (dd_handle)
    let types = [
        4, 0x60, 2, 0x7f, 0x7f, 0, 0x60, 0, 1, 0x7e, 0x60, 1, 0x7f, 1, 0x7f, 0x60, 2, 0x7f, 0x7f,
        1, 0x7e,
    ];
    push_section(&mut wasm, 1, &types);

    // Imports: fn 0 = dd::log (type 0), fn 1 = dd::now_ms (type 1)
    let mut imports = vec![2];
    push_name(&mut imports, "dd");
    push_name(&mut imports, "log");
    imports.extend_from_slice(&[0x00, 0]);
    push_name(&mut imports, "dd");
    push_name(&mut imports, "now_ms");
    imports.extend_from_slice(&[0x00, 1]);
    push_section(&mut wasm, 2, &imports);

    // Defined functions:
    // fn 2 = dd_alloc (type 2)
    // fn 3 = dd_handle (type 3)
    // fn 4 = dd_dealloc (type 0)
    push_section(&mut wasm, 3, &[3, 2, 3, 0]);

    // Memory: 1 page (min=1, max=4)
    push_section(&mut wasm, 5, &[1, 0x01, 1, 4]);

    // Globals: g0 = hits (mutable i32 = 0)
    push_section(&mut wasm, 6, &[1, 0x7f, 0x01, 0x41, 0, 0x0b]);

    // Exports: memory, dd_alloc(2), dd_handle(3), dd_dealloc(4)
    let mut exports = vec![4];
    push_name(&mut exports, "memory");
    exports.extend_from_slice(&[0x02, 0]);
    push_name(&mut exports, "dd_alloc");
    exports.extend_from_slice(&[0x00, 2]);
    push_name(&mut exports, "dd_handle");
    exports.extend_from_slice(&[0x00, 3]);
    push_name(&mut exports, "dd_dealloc");
    exports.extend_from_slice(&[0x00, 4]);
    push_section(&mut wasm, 7, &exports);

    // fn 2: dd_alloc(_len) -> 256 (0x80 0x02 signed LEB)
    let fn_alloc = [0, 0x41, 0x80, 0x02, 0x0b];
    // fn 3: dd_handle(ptr=0, len=1) -> i64
    // locals: i=2 (i32), out_len=3 (i32)
    let mut fn_handle = vec![1, 2, 0x7f];
    // If len > 0 && load8_u(ptr) == 83 ('S'), spin forever incrementing mem[0]
    fn_handle.extend_from_slice(&[
        0x20, 1, 0x41, 0, 0x4b, // len >u 0
        0x04, 0x40, // if
        0x20, 0, 0x2d, 0, 0, 0x41, 0xd3, 0x00, 0x46, // load8_u(ptr) == 83
        0x04, 0x40, // if
        0x03, 0x40, // loop
        0x41, 0, 0x41, 0, 0x28, 2, 0, 0x41, 1, 0x6a, 0x36, 2, 0, // mem[0] = mem[0] + 1
        0x0c, 0,    // br 0
        0x0b, // end loop
        0x0b, // end if
        0x0b, // end if
    ]);
    // g0 += 1
    fn_handle.extend_from_slice(&[0x23, 0, 0x41, 1, 0x6a, 0x24, 0]);
    // call dd::log(ptr, len)
    fn_handle.extend_from_slice(&[0x20, 0, 0x20, 1, 0x10, 0]);
    // mem[4096] = '0' + g0
    fn_handle.extend_from_slice(&[0x41, 0x80, 0x20, 0x41, 48, 0x23, 0, 0x6a, 0x3a, 0, 0]);
    // mem[4097] = (dd::now_ms() > 0) ? 'T' : 'F'
    fn_handle.extend_from_slice(&[
        0x41, 0x81, 0x20, // addr 4097
        0x41, 0xd4, 0x00, // 'T' (84)
        0x41, 0xc6, 0x00, // 'F' (70)
        0x10, 1, // call dd::now_ms()
        0x42, 0, 0x55, // i64.gt_s 0
        0x1b, // select
        0x3a, 0, 0, // i32.store8
    ]);
    // mem[4098] = ':' (58)
    fn_handle.extend_from_slice(&[0x41, 0x82, 0x20, 0x41, 58, 0x3a, 0, 0]);
    // Copy len bytes from ptr..ptr+len to 4099..
    fn_handle.extend_from_slice(&[
        0x02, 0x40, // block
        0x03, 0x40, // loop
        0x20, 2, 0x20, 1, 0x4f, 0x0d, 1, // if i >=u len break
        0x41, 0x83, 0x20, 0x20, 2, 0x6a, // 4099 + i
        0x20, 0, 0x20, 2, 0x6a, 0x2d, 0, 0, // load8_u(ptr + i)
        0x3a, 0, 0, // store8
        0x20, 2, 0x41, 1, 0x6a, 0x21, 2, // i += 1
        0x0c, 0,    // br 0
        0x0b, // end loop
        0x0b, // end block
    ]);
    // out_len = len + 3
    fn_handle.extend_from_slice(&[0x20, 1, 0x41, 3, 0x6a, 0x21, 3]);
    // return (4096 as i64) | ((out_len as i64) << 32)
    fn_handle.extend_from_slice(&[
        0x42, 0x80, 0x20, // i64.const 4096
        0x20, 3, 0xad, // i64.extend_i32_u(out_len)
        0x42, 32, 0x86, // i64.shl 32
        0x84, // i64.or
        0x0b, // end
    ]);

    // fn 4: dd_dealloc(ptr, len) -> noop
    let fn_dealloc = [0, 0x0b];

    let mut code = vec![3];
    push_leb_u32(&mut code, fn_alloc.len() as u32);
    code.extend_from_slice(&fn_alloc);
    push_leb_u32(&mut code, fn_handle.len() as u32);
    code.extend_from_slice(&fn_handle);
    push_leb_u32(&mut code, fn_dealloc.len() as u32);
    code.extend_from_slice(&fn_dealloc);
    push_section(&mut wasm, 10, &code);
    wasm
}

#[tokio::test]
async fn hibernate_wake_preserves_aot_webassembly_memory_and_globals() {
    let wasm_bytes = stateful_guest_wasm();
    let wasm_array_lit = wasm_bytes
        .iter()
        .map(|b| b.to_string())
        .collect::<Vec<_>>()
        .join(",");

    let mut rt1 = JsRuntime::new(RuntimeOptions {
        ops: test_ops(),
        ..Default::default()
    })
    .expect("create runtime 1");

    let script = format!(
        r#"
        return (async () => {{
          const bytes = new Uint8Array([{wasm_array_lit}]);
          if (!WebAssembly.validate(bytes)) throw new Error("validate failed");
          const {{ module, instance }} = await WebAssembly.instantiate(bytes);
          if (WebAssembly.Module.exports(module).length !== 4) throw new Error("exports len");
          const beforeBump = instance.exports.bump(5); // 10 -> 15
          instance.exports.counter.value = 100;
          instance.exports.memory.write(64, new Uint8Array([10, 20, 30, 40]));
          const beforeSum = instance.exports.sum_bytes(64, 4); // 100
          const beforePages = instance.exports.memory.byteLength;

          // Park mid-await — isolate will hibernate with live AOT WebAssembly memory & globals!
          const reply = await ops.op_slow_io("wasm-hop");

          // Verify AOT linear memory, mutable global, and grow() all survived wake!
          const afterGlobal = instance.exports.counter.value;
          const afterBump = instance.exports.bump(7); // 100 -> 107
          const afterSum = instance.exports.sum_bytes(64, 4); // 100
          const readBack = Array.from(instance.exports.memory.read(64, 4)).join(",");
          const prevPages = instance.exports.memory.grow(1);
          const grownBytes = instance.exports.memory.byteLength;
          return `${{beforeBump}}|${{beforeSum}}|${{beforePages}}|${{reply}}|${{afterGlobal}}|${{afterBump}}|${{afterSum}}|${{readBack}}|${{prevPages}}|${{grownBytes}}`;
        }})();
        "#
    );

    let promise1 = rt1.execute_with_ops("<wasm-hib>", &script).expect("start");
    rt1.drain_microtasks().expect("drain");
    assert!(
        rt1.can_hibernate(),
        "runtime with live AOT WebAssembly handles must support hibernation"
    );
    assert_eq!(rt1.pending_io_count(), 1);

    let hib = rt1.hibernate(&[&promise1]).expect("hibernate with wasm");
    assert_eq!(
        u32::from_le_bytes(hib.bytes()[8..12].try_into().unwrap()),
        4,
        "guest-Wasm zstd hibernation emits DDHB0001 v4"
    );
    let pending_id = hib.pending_ops()[0].id;
    let blob = hib.bytes().to_vec();

    let mut woken = JsRuntime::wake(
        RuntimeOptions {
            ops: test_ops(),
            ..Default::default()
        },
        &blob,
    )
    .expect("wake runtime with wasm");
    let promise2 = woken.retained.into_iter().next().unwrap();
    woken
        .runtime
        .settle_pending_op(pending_id, Ok(WireValue::String("resumed".to_string())))
        .expect("settle");
    let out = woken.runtime.resolve(promise2).await.expect("resolve");
    assert_eq!(
        woken.runtime.value_to_string(&out).expect("to_string"),
        "15|100|65536|resumed|100|107|100|10,20,30,40|1|131072"
    );
}

/// Imports a memory with minimum two pages, re-exports it and supplies
/// ordinary functions for loading, storing and growing that same allocation.
fn imported_memory_module(shared: bool) -> String {
    let mut module = b"\0asm\x01\0\0\0".to_vec();
    push_section(
        &mut module,
        1,
        &[2, 0x60, 1, 0x7f, 1, 0x7f, 0x60, 2, 0x7f, 0x7f, 0],
    );
    let mut imports = vec![1];
    push_name(&mut imports, "env");
    push_name(&mut imports, "memory");
    imports.extend([2, if shared { 3 } else { 1 }, 2, 4]);
    push_section(&mut module, 2, &imports);
    let signatures: &[u8] = if shared {
        &[4, 0, 1, 0, 0]
    } else {
        &[3, 0, 1, 0]
    };
    push_section(&mut module, 3, signatures);
    let mut ex = vec![if shared { 5 } else { 4 }];
    for (name, kind, index) in [
        ("memory", 2u8, 0u8),
        ("load", 0, 0),
        ("store", 0, 1),
        ("grow", 0, 2),
    ] {
        push_name(&mut ex, name);
        ex.extend([kind, index]);
    }
    if shared {
        push_name(&mut ex, "notify");
        ex.extend([0, 3]);
    }
    push_section(&mut module, 7, &ex);
    let mut code = vec![if shared { 4 } else { 3 }];
    for body in [
        &[0u8, 0x20, 0, 0x2d, 0, 0, 0x0b][..],
        &[0, 0x20, 0, 0x20, 1, 0x3a, 0, 0, 0x0b][..],
        &[0, 0x20, 0, 0x40, 0, 0x0b][..],
    ] {
        push_leb_u32(&mut code, body.len() as u32);
        code.extend_from_slice(body);
    }
    if shared {
        // (param i32 address) -> memory.atomic.notify(address, 1)
        let notify = [0, 0x20, 0, 0x41, 1, 0xfe, 0, 2, 0, 0x0b];
        push_leb_u32(&mut code, notify.len() as u32);
        code.extend_from_slice(&notify);
    }
    push_section(&mut module, 10, &code);
    module
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn shared_wasm_memory_aliases_js_and_guest_across_growth() {
    let mut rt = JsRuntime::new(RuntimeOptions::default()).unwrap();
    let bytes = imported_memory_module(true);
    let script = format!(
        r#"
        const m = new WebAssembly.Memory({{initial:1, maximum:4, shared:true}});
        const first = m.buffer;
        if (!(first instanceof SharedArrayBuffer) || first !== m.buffer) throw Error("view");
        const old = new Uint8Array(first);
        Atomics.store(old, 19, 73);
        if (m.grow(1) !== 1) throw Error("grow");
        const module = new WebAssembly.Module(new Uint8Array([{bytes}]));
        const api = new WebAssembly.Instance(module, {{env:{{memory:m}}}}).exports;
        if (api.memory !== m || api.load(19) !== 73) throw Error("import");
        const second = m.buffer;
        if (first === second || first.byteLength !== 65536 || second.byteLength !== 131072) throw Error("extent");
        api.store(19, 89);
        if (Atomics.load(old, 19) !== 89 || new Uint8Array(second)[19] !== 89) throw Error("guest write");
        if (api.grow(1) !== 2 || m.buffer.byteLength !== 196608) throw Error("guest grow");
        const third = m.buffer;
        if (api.grow(0) !== 3 || m.buffer === third || third.byteLength !== 196608) throw Error("guest zero grow");
        new Uint8Array(m.buffer)[31] = 52;
        if (api.load(31) !== 52 || old[31] !== 52) throw Error("JS write");
        old.set([1, 2, 3, 4], 64);
        new Uint8Array(second).set(old.subarray(64, 68), 65);
        if (old[65] !== 1 || old[66] !== 2 || old[67] !== 3 || old[68] !== 4) throw Error("overlap");
        const waiter = Atomics.waitAsync(new Int32Array(first), 32, 0);
        if (!waiter.async || api.notify(128) !== 1 || api.notify(128) !== 0) throw Error("Wasm notify");
        globalThis.keptView = old;
        return waiter.value;
    "#
    );
    let out = rt.execute_with_ops("<shared-wasm>", &script).unwrap();
    rt.drain_microtasks().unwrap();
    let wake = rt
        .try_resolve_settled(&out)
        .unwrap()
        .expect("Wasm notification settles JS waiter");
    assert_eq!(rt.value_to_string(&wake).unwrap(), "ok");
    assert!(!rt.prepare_to_hibernate());
    rt.execute_script("release.js", "globalThis.keptView = undefined")
        .unwrap();
    rt.drain_microtasks().unwrap();
    assert!(rt.prepare_to_hibernate());
}

#[test]
fn private_wasm_memory_views_alias_and_detach_on_guest_growth() {
    let mut rt = JsRuntime::new(RuntimeOptions::default()).unwrap();
    let bytes = imported_memory_module(false);
    let script = format!(
        r#"
        const m = new WebAssembly.Memory({{initial:2, maximum:4}});
        const api = new WebAssembly.Instance(new WebAssembly.Module(new Uint8Array([{bytes}])), {{env:{{memory:m}}}}).exports;
        const old = m.buffer;
        if (!(old instanceof ArrayBuffer) || old instanceof SharedArrayBuffer || old !== api.memory.buffer || old.resizable) throw Error("private view");
        const ints = new Uint8Array(old);
        const view = new DataView(old);
        ints[8] = 107;
        const copy = old.slice(8, 10);
        if (new Uint8Array(copy)[0] !== 107) throw Error("slice");
        let blocked = false;
        try {{ Atomics.wait(new Int32Array(old), 0, 0, 0); }} catch (e) {{ blocked = e instanceof TypeError; }}
        if (!blocked) throw Error("private Atomics.wait");
        if (api.load(8) !== 107) throw Error("JS write");
        api.store(9, 234);
        if (view.getUint8(9) !== 234) throw Error("guest write");
        let transferred = false;
        try {{ old.transfer(); transferred = true; }} catch(e) {{ if (!(e instanceof TypeError)) throw e; }}
        if (transferred || old.detached) throw Error("transfer");
        if (api.grow(0) !== 2 || !old.detached || ints.length !== 0) throw Error("zero growth");
        let detachedView = false;
        try {{ view.getUint8(0); }} catch (e) {{ detachedView = e instanceof TypeError; }}
        if (!detachedView) throw Error("old DataView stayed live");
        const next = m.buffer;
        if (next === old || next.byteLength !== 131072) throw Error("renewal");
        if (m.grow(1) !== 2 || !next.detached || m.buffer.byteLength !== 196608) throw Error("grow");
        if (new Uint8Array(m.buffer)[8] !== 107) throw Error("preserved");
        globalThis.keptView = m.buffer;
        return "ok";
    "#
    );
    let out = rt.execute_with_ops("<private-wasm>", &script).unwrap();
    assert_eq!(rt.value_to_string(&out).unwrap(), "ok");
    assert!(!rt.prepare_to_hibernate());
    rt.execute_script("release.js", "globalThis.keptView = undefined")
        .unwrap();
    rt.drain_microtasks().unwrap();
    assert!(rt.prepare_to_hibernate());
}

#[test]
fn js_memories_share_the_isolate_guest_byte_budget() {
    let mut rt = JsRuntime::new(RuntimeOptions {
        max_heap_bytes: 32 * 1024 * 1024,
        ..Default::default()
    })
    .unwrap();
    let value = rt.execute_with_ops("<guest-memory-budget>", r#"
        const memory = new WebAssembly.Memory({ initial:256, maximum:512 });
        const shared = new WebAssembly.Memory({ initial:256, maximum:512, shared:true });
        let rejected = 0;
        for (const allocate of [() => new WebAssembly.Memory({initial:1}), () => memory.grow(1), () => shared.grow(1)]) {
          try { allocate(); } catch (error) { if (error instanceof RangeError) rejected++; else throw error; }
        }
        return [rejected, memory.grow(0), shared.grow(0)].join(",");
    "#).unwrap();
    assert_eq!(rt.value_to_string(&value).unwrap(), "3,256,256");
}

#[test]
fn wasm_memory_imports_survive_wake_with_the_same_backing() {
    let mut rt = JsRuntime::new(RuntimeOptions::default()).unwrap();
    let bytes = imported_memory_module(false);
    rt.execute_script(
        "setup.js",
        &format!(
            r#"
        globalThis.m = new WebAssembly.Memory({{initial:1, maximum:4}});
        const mod = new WebAssembly.Module(new Uint8Array([{bytes}]));
        let linkRejected = false;
        try {{ new WebAssembly.Instance(mod, {{env:{{memory:m}}}}); }}
        catch (e) {{ linkRejected = e instanceof WebAssembly.LinkError; }}
        if (!linkRejected) throw Error("unsatisfied import size");
        // A start function can trap after the Store has initialized an instance.
        const fails = new WebAssembly.Module(new Uint8Array([0,97,115,109,1,0,0,0,1,4,1,96,0,0,3,2,1,0,8,1,0,10,5,1,3,0,0,11]));
        let startTrapped = false;
        try {{ new WebAssembly.Instance(fails); }} catch (e) {{ startTrapped = e instanceof WebAssembly.RuntimeError; }}
        if (!startTrapped) throw Error("expected failed start");
        m.grow(1);
        globalThis.api = new WebAssembly.Instance(mod, {{env:{{memory:m}}}}).exports;
        api.store(20, 17);
    "#
        ),
    )
    .unwrap();
    let image = rt.hibernate(&[]).unwrap().into_bytes();
    let mut rt = JsRuntime::wake(RuntimeOptions::default(), &image)
        .unwrap()
        .runtime;
    let out = rt
        .execute_script(
            "check.js",
            "api.store(20, api.load(20) + 1); (api.memory === m) && m.read(20,1)[0]",
        )
        .unwrap();
    assert_eq!(rt.value_to_string(&out).unwrap(), "18");
}

#[test]
fn pure_wasm_instance_handle_hibernation_and_termination() {
    use dd_v8::{PureWasmEntrypoint, PureWasmInstance, PureWasmModule, PureWasmRequest};
    use std::sync::{Arc, Mutex};

    let bytes = pure_wasm_handle_test_module();
    let module = PureWasmModule::compile(&bytes).expect("compile pure wasm");
    assert_eq!(module.entrypoint(), PureWasmEntrypoint::Handle);

    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let log_cb = {
        let logs = Arc::clone(&logs);
        Arc::new(move |msg: &str| {
            logs.lock().unwrap().push(msg.to_string());
        })
    };

    let mut inst =
        PureWasmInstance::new(Arc::clone(&module), 16 * 1024 * 1024, Some(log_cb.clone()))
            .expect("instantiate pure wasm");
    let resp1 = inst
        .invoke(
            PureWasmRequest {
                method: "POST",
                url: "http://worker/",
                headers: &[],
                body: b"alpha",
            },
            1_700_000_000_000,
            1024 * 1024,
        )
        .expect("invoke 1");
    assert_eq!(resp1.status, 200);
    assert_eq!(resp1.body, b"1T:alpha");
    assert_eq!(&*logs.lock().unwrap(), &["alpha".to_string()]);

    // Hibernate pure-Wasm Store to compressed DDPW0001 bytes and verify tiny size!
    let hib_bytes = inst.hibernate().expect("hibernate pure wasm");
    assert_eq!(&hib_bytes[..8], b"DDPW0001");
    assert!(
        hib_bytes.len() < 16 * 1024,
        "pure-Wasm zstd hibernation blob should be tiny, got {} bytes",
        hib_bytes.len()
    );

    // Wake in a fresh Store — hit counter g0=1 must be preserved!
    let mut woken = PureWasmInstance::wake(
        Arc::clone(&module),
        16 * 1024 * 1024,
        Some(log_cb.clone()),
        &hib_bytes,
    )
    .expect("wake pure wasm");
    let resp2 = woken
        .invoke(
            PureWasmRequest {
                method: "POST",
                url: "http://worker/",
                headers: &[],
                body: b"beta",
            },
            1_700_000_000_123,
            1024 * 1024,
        )
        .expect("invoke 2");
    assert_eq!(resp2.status, 200);
    assert_eq!(resp2.body, b"2T:beta");

    // Verify fault-based termination kills an infinite loop cleanly via RuntimeHandle!
    let handle = woken.handle();
    let killer = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(30));
        assert!(handle.terminate_execution());
    });
    let err = woken
        .invoke(
            PureWasmRequest {
                method: "POST",
                url: "http://worker/",
                headers: &[],
                body: b"SPIN",
            },
            1_700_000_000_200,
            1024 * 1024,
        )
        .expect_err("infinite loop must terminate");
    killer.join().unwrap();
    assert!(woken.is_terminated());
    assert!(
        err.to_string().contains("terminated"),
        "unexpected error: {err}"
    );
}
