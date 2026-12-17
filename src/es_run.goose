// Script evaluation, timers and the event loop.
import es_vm;

// Parse + compile source as a script. Returns template id or -1 (es.exc set to SyntaxError).
// Source text must already be in es.src[start..end].
// The URL a script's text is known by: what its sourceURL comment says, else
// what it was loaded from.
fn source_url(es: Es&, start: i64, end: i64) -> i64 {
    let tag: const u8[:] = "# sourceURL=";
    var i = end - tag.len;
    let lo = max(start, end - 512);
    while i >= lo {
        var hit = true;
        for c, k in tag { if es.src[i + k] != c { hit = false; break; } }
        if hit && i >= start + 2 && es.src[i - 1] == 47 && es.src[i - 2] == 47 {
            let a = i + tag.len;
            var z = a;
            while z < end && es.src[z] > 32 { z += 1; }
            if z > a { return str_new(es, es.src[a..z]); }
        }
        i -= 1;
    }
    return es.src_url;
}
fn compile_source(es: Es&, start: i64, end: i64, async_top: bool) -> i64 {
    let literals = es.script_literals.len;
    var p = Ps { collect_literals: es.gc_floor > 0 && !es.gc_host };
    p.base = start;
    p.s.append(es.src[start..end]);
    var flags: i64 = 0;
    if async_top { flags = FN_ASYNC; }
    let fi = parse_script(p, es, flags);
    es.srcs.push(Src { start: start, end: end, url: source_url(es, start, end), line: es.src_line });
    es.src_url = -1;
    es.src_line = 1;
    if p.err {
        es.script_literals.resize(literals);
        es.thrown_pos = start + p.err_pos;
        var b: u8[>..] = [];
        b.append(p.err_msg[..]);
        es.exc = make_error(es, P_SYNTAX_ERROR, b[..]);
        es.syntax_error = es.exc.r;
        return -1;
    }
    var c = Cs {};
    es.scripts.push(ScriptMark { literals: literals, tmpl: es.tmpls.len, code: es.code.len, wide: es.wide_code.len, constants: es.consts.len,
        reductions: es.reductions.len, marks: es.mark_pc.len, src: start, files: es.srcs.len - 1 });
    let t = compile_script(c, p, es, fi, false);
    if c.err {
        var b: u8[>..] = [];
        b.append(c.err_msg[..]);
        es.exc = make_error(es, P_SYNTAX_ERROR, b[..]);
        es.syntax_error = es.exc.r;
        return -1;
    }
    if !async_top && !c.has_template_site { es.scripts[es.scripts.len - 1].entry = t; }
    return t;
}

// Automation installs the same setup scripts in every child document.
// Reuse only code already retained by the VM. ScriptMark disappears with
// its bytecode, so a lookup cannot resurrect a collected program. Each
// execution creates a fresh closure bound to the calling world.
fn compile_repeated(es: Es&, start: i64, end: i64) -> i64 {
    if es.hosted && end == es.src.len {
        var i = es.scripts.len;
        let lo = max(0, i - 32);
        while i > lo {
            i -= 1;
            let unit = es.scripts[i];
            if unit.entry < 0 { continue; }
            let file = es.srcs[unit.files];
            if file.end - file.start != end - start || file.line != es.src_line { continue; }
            if es.src[file.start..file.end] != es.src[start..end] { continue; }
            let url = source_url(es, start, end);
            if file.url != url && (file.url < 0 || url < 0 || !str_eq(es, file.url, url)) { continue; }
            es.src.resize(start);
            es.src_url = -1;
            es.src_line = 1;
            return unit.entry;
        }
    }
    return compile_source(es, start, end, false);
}

// Parse + compile source as a module. Returns the template of its function
// (or -1) and describes its imports and exports in es.mod_out:
//   count, (specifier, type)...  its requests
//   count, (request, name)...    the bindings it imports (name -1: namespace)
//   count, (name, request, imported)...  its exports (request -1: a getter,
//                                in order; name -1: export *)
//   1 when it awaits at its top level
fn compile_module_source(es: Es&, start: i64, end: i64) -> i64 {
    // Module records hold template IDs outside the ordinary closure graph.
    es.scripts.clear();
    var p = Ps {};
    p.base = start;
    p.s.append(es.src[start..end]);
    let fi = parse_script(p, es, FN_ASYNC | FN_MODULE | FN_STRICT);
    es.srcs.push(Src { start: start, end: end, url: source_url(es, start, end), line: es.src_line });
    es.src_url = -1;
    es.src_line = 1;
    if p.err {
        es.thrown_pos = start + p.err_pos;
        var b: u8[>..] = [];
        b.append(p.err_msg[..]);
        es.exc = make_error(es, P_SYNTAX_ERROR, b[..]);
        es.syntax_error = es.exc.r;
        return -1;
    }
    var fl = FN_ARROW | FN_STRICT | FN_MODULE_BODY;
    if p.tla { fl = fl | FN_ASYNC; }
    let outer = p.funcs[fi];
    p.funcs.push(FnRec { body: outer.body, nbody: outer.nbody, flags: fl, src_start: start, src_end: end });
    var c = Cs {};
    let t = compile_module(c, p, es, fi);
    if c.err {
        var b: u8[>..] = [];
        b.append(c.err_msg[..]);
        es.exc = make_error(es, P_SYNTAX_ERROR, b[..]);
        es.syntax_error = es.exc.r;
        return -1;
    }
    es.mod_out.clear();
    es.mod_out.push(p.reqs.len / 2);
    for r in p.reqs { es.mod_out.push(r); }
    es.mod_out.push(p.imps.len);
    for m in p.imps { es.mod_out.push(m.dep); es.mod_out.push(m.name); }
    es.mod_out.push(p.exps.len);
    for x in p.exps { es.mod_out.push(x.name); es.mod_out.push(x.dep); es.mod_out.push(x.imported); }
    if p.tla { es.mod_out.push(1); } else { es.mod_out.push(0); }
    return t;
}

// Keep compilation separate so script observers see a parsed script
// before it runs, even if execution itself throws a SyntaxError.
fn compile_global(es: Es&, start: i64, end: i64) -> i64, i64 {
    var world = es.realm * 2;
    if es.fp > 0 { world = es.frames[es.fp - 1].world; }
    return compile_global_in(es, start, end, world);
}
fn compile_global_in(es: Es&, start: i64, end: i64, world: i64) -> i64, i64 {
    es.compile_world = world;
    let t = compile_repeated(es, start, end);
    es.compile_world = 0;
    if t < 0 { return -1, world; }
    let f = closure_in_world(es, t, -1, world);
    es.objs[f].ctor = false;
    return f, world;
}
recursive fn eval_source(es: Es&, start: i64, end: i64, mode: i64) -> Val, bool {
    let f, world = compile_global(es, start, end);
    if f < 0 { return v_undef(), false; }
    let _m = mode;
    return call0(es, v_obj(f), v_obj(realm_this(es, world)));
}

// Format an exception value for reporting into es.ibuf.
recursive fn exception_text(es: Es&, v: Val) {
    if v.k == VK_OBJ && es.objs[v.r].cls == OC_ERROR {
        let sv, ok = get(es, v, A_STACK);
        if ok && sv.k == VK_STR { ib_str(es, sv.r); return; }
    }
    inspect(es, v, 0, false);
}

recursive fn report_uncaught(es: Es&, v: Val) {
    let mark = es.ibuf.len;
    es.ibuf.append("Uncaught ");
    exception_text(es, v);
    es.ibuf.push('\n');
    emit_console(es, mark);
}

// Indexed binary min-heap. Moving a timer updates its cancellation
// handle. No dead slots or callback roots survive cancellation.
fn timer_before(a: HostTimer, b: HostTimer) -> bool {
    return a.due < b.due || (a.due == b.due && a.id < b.id);
}

fn timer_place(es: Es&, i: i64, t: HostTimer) {
    es.timers[i] = t;
    es.timer_positions.update(t.id, i) { it = i; };
}

fn timer_repair(es: Es&, index: i64, t: HostTimer) {
    var i = index;
    while i > 0 {
        let parent = (i - 1) / 2;
        if !timer_before(t, es.timers[parent]) { break; }
        timer_place(es, i, es.timers[parent]);
        i = parent;
    }
    if i == index {
        while 2 * i + 1 < es.timers.len {
            var child = 2 * i + 1;
            if child + 1 < es.timers.len && timer_before(es.timers[child + 1], es.timers[child]) { child += 1; }
            if !timer_before(es.timers[child], t) { break; }
            timer_place(es, i, es.timers[child]);
            i = child;
        }
    }
    timer_place(es, i, t);
}

fn schedule_timer(es: Es&, t: HostTimer) {
    es.timers.push(t);
    timer_repair(es, es.timers.len - 1, t);
}

fn remove_timer(es: Es&, i: i64) {
    es.timer_positions.remove(es.timers[i].id);
    let last = es.timers.pop();
    if i < es.timers.len { timer_repair(es, i, last); }
}

fn next_timer_due(es: const Es&) -> i64 {
    return if es.timers.len == 0 { -1 } else { es.timers[0].due };
}

// Run timers due within budget_ms of now, advancing the virtual clock.
recursive fn run_event_loop(es: Es&, budget_ms: i64) {
    let limit = es.now_ms + budget_ms;
    var loop_guard: i64 = 0;
    loop {
        run_microtasks(es);
        if es.fuel == 0 { break; }
        if es.timers.len == 0 || es.timers[0].due > limit { break; }
        var tm = es.timers[0];
        if tm.due > es.now_ms { es.now_ms = tm.due; }
        if tm.interval >= 0 {
            tm.due = es.now_ms + tm.interval;
            timer_repair(es, 0, tm);
        } else { remove_timer(es, 0); }
        loop_guard += 1;
        if loop_guard > 100000 { break; }
        if tm.fn_v.k != VK_OBJ { continue; }
        es.realm = tm.realm;
        let base = es.sp;
        push(es, tm.fn_v);
        push(es, v_undef());
        var n: i64 = 0;
        if tm.args >= 0 {
            for i in es.objs[tm.args].el_len { push(es, el_get(es, tm.args, i)); n += 1; }
        }
        let previous = es.async_context;
        es.async_context = tm.async_context;
        let r, ok = call_at(es, base + 2, n);
        es.async_context = previous;
        if !ok { let e = es.exc; host_report(es, e); }
        es.sp = base;
    }
}

// Run a script then drain microtasks. Reports uncaught errors to console.
recursive fn run_script_text(es: Es&, src: const u8[:]) -> Val, bool {
    let start = es.src.len;
    es.src.append(src);
    es.ktmp.clear();
    let v, ok = eval_source(es, start, es.src.len, 1);
    if !ok { let e = es.exc; report_uncaught(es, e); }
    run_microtasks(es);
    return v, ok;
}
