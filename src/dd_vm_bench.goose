// Exercise the real VM and worker hooks without transport or SQLite.
import std;
import os;
import dd_common;
import dd_worker;
import dd_isolates;
import es_core;
import es_run;
import es_vm;
import es_gc;

thread_fn check_replies(count: i64) {
    for i in count {
        let response = qget<JsPacket>();
        assert(response.op == 20 && response.id == i);
        let text = response.data[response.first..response.second];
        let body = "\"body_b64\":\"b2s=\"";
        var found = false;
        for j in text.len {
            if ascii_starts_with(text[j..], body) { found = true; break; }
        }
        assert(found);
        var answer = JsPacket {};
        js_send_answer(0, answer);
        let done = qget<JsPacket>();
        assert(done.op == 23 && done.id == i);
        js_send_answer(0, answer);
    }
}

fn requests(vm: Es&) {
    js_self = 0;
    var load = JsPacket { kind: JS_LOAD, .. };
    js_pack(load, "probe", "let saved;export default {async fetch(r){const x=r.headers.get('x');await Promise.resolve();if(!saved)saved=x;else if(saved!==x)return new Response('bad');if(r.url.endsWith('/release'))saved=null;return new Response('ok')}}", "{}", "[]");
    begin_turn(vm, 1);
    assert(js_call(vm, false, load));
    let thread = thread_spawn(check_replies, 4000);
    for pass in 2 {
        var header: u8[>..] = [];
        for _ in 1024 { header.push('x'); }
        if pass > 0 { header.append("é🌍"); }
        var first: i64 = 0;
        for i in 2000 {
            var json: u8[>..] = [];
            json.append("{\"url\":\"http://test/");
            if i == 1999 { json.append("release"); }
            json.append("\",\"method\":\"GET\",\"headers\":[[\"x\",\"");
            json.append(header[..]);
            json.append("\"]]}");
            var msg = JsPacket { kind: JS_FETCH, id: pass * 2000 + i, .. };
            js_pack(msg, "probe", json[..], "", "");
            begin_turn(vm, 1);
            assert(js_call(vm, false, msg));
            if (i + 1) % 500 == 0 {
                let _gc = gc_collect(vm);
                let heap = js_heap_bytes(vm);
                var line: u8[>..] = [];
                format(line, msg.id + 1, " requests: ", heap, " heap bytes\n");
                write_stdout(line[..]);
                if first == 0 { first = heap; }
                assert(heap <= first + 4096);
                if i == 1999 { assert(heap <= first - 2048); }
            }
        }
    }
    thread_wait(thread);
}

// Fusing loads, stores and conditional branches must charge exactly the same work, including
// when the budget runs out between them or crosses a heap checkpoint.
fn check_hot_budget(vm: Es&) {
    begin_turn(vm, 1);
    let add, compiled = run_script_text(vm, "(function(a,b){let sum=a+b;if(typeof sum==='number' && sum>1 && a!==b)return sum+a;return b})");
    assert(compiled && add.k == VK_OBJ);
    var cost: i64 = 0;
    for i in HOT_CALLS + 8 {
        vm.fuel = 1025;
        let result, ok = call2(vm, add, v_undef(), v_int(2), v_int(3));
        assert(ok && result.k == VK_NUM && result.n == 7.0);
        if i == 0 { cost = 1025 - vm.fuel; }
        assert(cost > 1 && 1025 - vm.fuel == cost);
    }
    for budget in cost {
        // Put a heap checkpoint between each pair of instructions.
        vm.fuel = 1024 + budget;
        let result, valid = call2(vm, add, v_undef(), v_int(2), v_int(3));
        assert(valid && result.k == VK_NUM && result.n == 7.0 && vm.fuel == 1024 + budget - cost);
        vm.fuel = budget;
        let _result, ok = call2(vm, add, v_undef(), v_int(2), v_int(3));
        assert(!ok && vm.fuel == 0 && vm.fp == 0 && vm.sp == 0);
    }
    vm.exc = v_undef();
}

fn check_timer_order(vm: Es&) {
    begin_turn(vm, 1);
    // Use fixed virtual deadlines so real clock ticks cannot break ties.
    let first, a = run_script_text(vm, "globalThis.order='';globalThis.first=()=>{order+='a';Promise.resolve().then(()=>{order+='m';clearTimeout(2);setTimeout(()=>order+='n',0)})}");
    let removed, b = run_script_text(vm, "globalThis.removed=()=>order+='x'");
    let repeat, c = run_script_text(vm, "globalThis.repeat=()=>{order+='r';if(order.endsWith('rr'))clearInterval(3)}");
    assert(a && b && c);
    vm.timer_seq = 3;
    let due = vm.now_ms + 10;
    schedule_timer(vm, HostTimer { id: 3, due: due + 100, fn_v: repeat, interval: 1, realm: 1, .. });
    schedule_timer(vm, HostTimer { id: 2, due: due, fn_v: removed, interval: -1, realm: 1, .. });
    schedule_timer(vm, HostTimer { id: 1, due: due, fn_v: first, interval: -1, realm: 1, .. });
    run_event_loop(vm, 9);
    assert(next_timer_due(vm) == due);
    run_event_loop(vm, 1000);
    let order, ok = run_script_text(vm, "order");
    assert(ok && order.k == VK_STR && str_eq(vm, order.r, str_new(vm, "amnrr")));
    assert(next_timer_due(vm) == -1);
    let _v, cleared = run_script_text(vm, "let ids=[];for(let i=0;i<1000;i++)ids.push(setTimeout(removed,i%17));for(const id of ids)clearTimeout(id)");
    assert(cleared && vm.timers.len == 0);
}

fn timers(vm: Es&) {
    begin_turn(vm, 1);
    let callback, ok = run_script_text(vm, "globalThis.tick = function() {}");
    assert(ok && callback.k == VK_OBJ);
    for shuffle in 2 {
        for n in [0, 1, 16, 1000, 2000, 4000, 8000] {
            for _ in 5 {
                begin_turn(vm, 1);
                for i in n {
                    let delay = if shuffle == 0 { 0 } else { (i * 7919) % n };
                    schedule_timer(vm, HostTimer { id: i + 1, due: vm.now_ms + delay, fn_v: callback, interval: -1, realm: 1, .. });
                }
                let before = vm.fuel;
                let start = clock_ns();
                run_event_loop(vm, n);
                let elapsed = clock_ns() - start;
                assert(next_timer_due(vm) == -1 && vm.timers.len == 0);
                assert(before - vm.fuel == n);
                var line: u8[>..] = [];
                format(line, "timers ", shuffle, " ", n, " ", elapsed, " ns ", before - vm.fuel, " fuel\n");
                write_stdout(line[..]);
            }
        }
    }
}

fn main() {
    var vm = Es {};
    assert(js_init_heap(vm));
    check_hot_budget(vm);
    check_timer_order(vm);
    timers(vm);
    requests(vm);
}
