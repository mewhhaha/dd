// Specializations compiled with the engine. A plan refers only to the
// compiler's own bytecode. No page supplies executable memory.
import es_compile;

// Hot functions that could not become leaves can still specialize individual
// loads. Pack the lexical depth and slot in the opcode. Leave both operand
// words intact for loop plans, branch targets and source locations.
const HOT_LOAD: i64 = 32768;
const HOT_SLOT_MASK: i64 = 4095;
fn specialize_load(es: Es&, pc: i64, hops: i64, slot: i64) {
    if hops < 8 && slot <= HOT_SLOT_MASK {
        es.code[pc] = (HOT_LOAD | (hops << 12) | slot) as! u16;
    }
}

fn local_slot(es: const Es&, env: i64, at: i64) -> i64 {
    var e = env;
    for _ in code_operand(es, at) { e = es.envs[e].parent; }
    return es.envs[e].start + code_operand(es, at + 1);
}

// An index term has no array. A bad array guard stops before the next
// observable operation. The ordinary VM handles holes, proxies and coercion.
struct Series { start: i64 = -1, scalar: f64 = 0.0, len: i64 = 0, field: i64 = -1, site: i64 = 0 }
fn invariant_term(v: Val) -> Series {
    if v.k == VK_NUM { return Series { start: -2, scalar: v.n }; }
    return Series { start: 0 };
}
fn series(es: const Es&, env: i64, pc: i64, index: i64) -> Series {
    if es.code[pc] == OP_CONST { return invariant_term(es.consts[code_operand(es, pc + 1)]); }
    let slot = local_slot(es, env, pc + 1);
    if slot == index { return Series {}; }
    let a = es.env_vals[slot];
    if !((es.code[pc + 3] == OP_GET_VAR || es.code[pc + 3] >= HOT_LOAD) && es.code[pc + 6] == OP_GET_ELEM) {
        return invariant_term(a);
    }
    if a.k != VK_OBJ || es.objs[a.r].cls != OC_ARRAY || el_compact(es, a.r) { return Series { start: 0 }; }
    var key: i64 = -1;
    if es.code[pc + 7] == OP_GET_PROP { key = code_operand(es, pc + 8); }
    return Series { start: es.objs[a.r].el_start, len: es.objs[a.r].el_len, field: key, site: pc };
}
fn series_value(es: Es&, s: Series, i: i64) -> Val {
    if s.start == -2 { return v_num(s.scalar); }
    if s.start < 0 { return v_int(i); }
    if i >= s.len { return v_undef(); }
    let v = es.els[s.start + i];
    if s.field < 0 { return v; }
    if v.k != VK_OBJ || es.objs[v.r].cls != OC_PLAIN { return v_undef(); }
    let p = cached_field(es, s.site, v.r, s.field);
    if p < 0 || (es.props[p].flags & PF_ACCESSOR) != 0 { return v_undef(); }
    return es.props[p].v;
}

// Called at the back edge after the regular update. Commit only complete
// iterations. On a failed guard the VM resumes at the test of the first
// unprocessed index, with both locals up to date. Preserve addition order.
fn reduce_loop(es: Es&, id: i64, base: i64, env: i64) -> i64 {
    let plan = es.reductions[id];
    let top = base + plan.top;
    if plan.warmup > 0 { es.reductions[id].warmup -= 1; return top; }
    let index = local_slot(es, env, top + 1);
    let acc = local_slot(es, env, base + plan.acc + 1);
    let start = es.env_vals[index];
    let old = es.env_vals[acc];
    if start.k != VK_NUM || old.k != VK_NUM || !(start.n >= 0.0 && start.n < 4294967295.0) || floor(start.n) != start.n { return top; }
    let limit = base + plan.limit;
    var n: f64 = 0.0;
    if es.code[limit] == OP_CONST {
        let v = es.consts[code_operand(es, limit + 1)];
        if v.k != VK_NUM { return top; }
        n = v.n;
    } else {
        let v = es.env_vals[local_slot(es, env, limit + 1)];
        if es.code[limit + 3] == OP_GET_PROP {
            if v.k != VK_OBJ || es.objs[v.r].cls != OC_ARRAY { return top; }
            n = es.objs[v.r].el_len as f64;
        } else {
            if v.k != VK_NUM { return top; }
            n = v.n;
        }
    }
    if !(n > start.n && n <= 4294967295.0) { return top; }
    let left = series(es, env, base + plan.left, index);
    var right = Series {};
    if plan.right >= 0 { right = series(es, env, base + plan.right, index); }
    var sum = old.n;
    var i = start.n as! i64;
    // A reduced loop still does at least a test, load, add and increment
    // per item. Limit work before entering any of the native loops.
    let stop = n;
    if es.fuel >= 0 {
        if es.fuel < 4 { es.fuel = 0; return top; }
        let bound = start.n + ((es.fuel / 4) as f64);
        if n > bound { n = bound; }
    }
    if left.start == -1 && right.start == -1 && plan.acc_op == OP_ADD && plan.term_op == OP_MUL {
        while (i as f64) < n { sum += (i as f64) * (i as f64); i += 1; }
    } else if plan.right < 0 && plan.acc_op == OP_ADD && left.start >= 0 && left.field < 0 {
        // A dense sum has no per-element operator or field dispatch. A
        // hole or non-number returns to the VM at exactly that index.
        while i < left.len && (i as f64) < n {
            let item = es.els[left.start + i];
            if item.k != VK_NUM { break; }
            sum += item.n;
            i += 1;
        }
    } else {
        while (i as f64) < n {
            let x = series_value(es, left, i);
            if x.k != VK_NUM { break; }
            var term = x.n;
            if plan.right >= 0 {
                let y = series_value(es, right, i);
                if y.k != VK_NUM { break; }
                term = leaf_math(plan.term_op, term, y.n);
            }
            sum = leaf_math(plan.acc_op, sum, term);
            i += 1;
        }
    }
    if i == (start.n as! i64) { es.reductions[id].warmup = 8; return top; }
    if es.fuel >= 0 { es.fuel -= 4 * (i - (start.n as! i64)); }
    es.env_vals[acc] = v_num(sum);
    es.env_vals[index] = v_int(i);
    if (i as f64) < stop { return top; }
    return base + code_operand(es, base + plan.exit);
}

// Compile frequently called leaves to native expression
// templates. No frame or environment is needed unless a guard fails.
// An operand is a parameter, numeric literal or own field of a parameter
// or receiver. Reject captured slots (including lexical 'this' in arrows).
fn leaf_operand(es: const Es&, t: i64, start: i64, end: i64) -> Operand, i64 {
    var x = Operand { site: start };
    var p = start;
    if p + 2 <= end && es.code[p] == OP_CONST {
        x.constant = code_operand(es, p + 1);
        return x, p + 2;
    }
    if p + 3 <= end && es.code[p] == OP_GET_VAR && code_operand(es, p + 1) == 0 {
        x.arg = code_operand(es, p + 2) - es.tmpls[t].param_start;
        if x.arg < 0 || x.arg >= es.tmpls[t].nparams { return x, -1; }
        p += 3;
    } else if p + 4 <= end && es.code[p] == OP_GET_VAR_CHK && code_operand(es, p + 1) == 0 &&
        code_operand(es, p + 2) == es.tmpls[t].this_slot && code_operand(es, p + 3) == A_THIS_PSEUDO {
        p += 4;
    } else { return x, -1; }
    if p + 2 <= end && es.code[p] == OP_GET_PROP { x.key = code_operand(es, p + 1); p += 2; }
    return x, p;
}
fn leaf_op(op: i64) -> bool { return op == OP_ADD || op == OP_SUB || op == OP_MUL || op == OP_DIV; }
fn lower_leaf(es: Es&, t: i64) -> i64 {
    let tm = es.tmpls[t];
    if tm.param_start < 0 || tm.args_slot >= 0 || tm.code_len > 40 || es.leaves.len >= 1024 { return -1; }
    let end = tm.code_start + tm.code_len;
    let a, after = leaf_operand(es, t, tm.code_start, end);
    if after < 0 || after >= end { return -1; }
    var leaf = Leaf { a: a };
    var p = after;
    // Compound assignment followed immediately by returning the same
    // field. No observable write is made before all guards have passed.
    if p + 3 <= end && es.code[p] == OP_DUP && es.code[p + 1] == OP_GET_PROP &&
        a.key < 0 && a.constant < 0 {
        leaf.store = true;
        leaf.a.key = code_operand(es, p + 2);
        p += 3;
    }
    if p < end && es.code[p] != OP_RETURN {
        let b, bp = leaf_operand(es, t, p, end);
        if bp < 0 || bp >= end { return -1; }
        if !leaf_op(es.code[bp]) && (leaf.store || es.code[bp] < OP_LT || es.code[bp] > OP_GE) { return -1; }
        leaf.b = b;
        leaf.first = es.code[bp];
        p = bp + 1;
    }
    if leaf.store {
        if leaf.first == 0 || p + 3 >= end || es.code[p] != OP_SET_PROP || code_operand(es, p + 1) != leaf.a.key || es.code[p + 2] != OP_POP { return -1; }
        let result, rp = leaf_operand(es, t, p + 3, end);
        if rp < 0 || result.arg != a.arg || result.key != leaf.a.key { return -1; }
        p = rp;
    } else if leaf.first >= OP_LT {
        // Recognize a ternary or an early return. Both paths must join
        // at a return without skipping any other bytecode.
        if p + 2 < end && es.code[p] == OP_JF {
            let other = tm.code_start + code_operand(es, p + 1);
            if other <= p + 2 || other >= end { return -1; }
            let c, cp = leaf_operand(es, t, p + 2, other);
            let d, dp = leaf_operand(es, t, other, end);
            if cp < 0 || cp >= other || dp < 0 || dp >= end { return -1; }
            if es.code[cp] == OP_RETURN {
                if cp + 1 != other { return -1; }
            } else if es.code[cp] != OP_JMP || cp + 2 != other || tm.code_start + code_operand(es, cp + 1) != dp {
                return -1;
            }
            leaf.choose = true;
            leaf.c = c;
            leaf.d = d;
            p = dp;
        }
    } else if p < end && es.code[p] != OP_RETURN {
        let c, cp = leaf_operand(es, t, p, end);
        if cp < 0 || cp >= end { return -1; }
        leaf.c = c;
        p = cp;
        if !leaf_op(es.code[p]) {
            let d, dp = leaf_operand(es, t, p, end);
            if dp < 0 || dp >= end || !leaf_op(es.code[dp]) { return -1; }
            leaf.d = d;
            leaf.second = es.code[dp];
            p = dp + 1;
        }
        if p >= end || !leaf_op(es.code[p]) { return -1; }
        leaf.combine = es.code[p];
        p += 1;
    }
    if p >= end || es.code[p] != OP_RETURN { return -1; }
    let id = es.leaves.len;
    es.leaves.push(leaf);
    return HOT_CALLS + id;
}
fn leaf_value(es: Es&, x: Operand, base: i64, argc: i64) -> Val, i64 {
    if x.constant >= 0 { return es.consts[x.constant], -1; }
    if x.arg >= argc { return v_undef(), -2; }
    let v = es.stack[base + x.arg];
    if x.key < 0 {
        if x.arg < 0 && v.k != VK_OBJ { return v_undef(), -2; }
        return v, -1;
    }
    if v.k != VK_OBJ || es.objs[v.r].cls != OC_PLAIN { return v_undef(), -2; }
    let p = cached_field(es, x.site, v.r, x.key);
    if p < 0 || (es.props[p].flags & PF_ACCESSOR) != 0 { return v_undef(), -2; }
    return es.props[p].v, p;
}
fn number_compare(op: i64, x: f64, y: f64) -> bool {
    if op == OP_LT { return x < y; }
    if op == OP_GT { return x > y; }
    if op == OP_LE { return x <= y; }
    return x >= y;
}
fn leaf_math(op: i64, x: f64, y: f64) -> f64 {
    if op == OP_ADD { return x + y; }
    if op == OP_SUB { return x - y; }
    if op == OP_MUL { return x * y; }
    return x / y;
}
// Only ordinary calls, with [callee, receiver, arguments...] on the stack.
fn try_leaf(es: Es&, t: i64, base: i64, argc: i64) -> bool {
    var tier = es.tmpls[t].tier;
    if tier == -1 || es.fp >= es.max_call_stack_depth { return false; }
    // Only the host can register these precompiled implementations.
    if tier < -1 { return host_leaf(es, -tier - 2, base, argc); }
    if tier < HOT_CALLS {
        tier += 1;
        if tier == HOT_CALLS { tier = lower_leaf(es, t); }
        es.tmpls[t].tier = tier;
        if tier < HOT_CALLS { return false; }
    }
    let leaf = es.leaves[tier - HOT_CALLS];
    let a, prop = leaf_value(es, leaf.a, base, argc);
    if prop == -2 { return false; }
    var result = a;
    if leaf.first != 0 {
        let b, _bp = leaf_value(es, leaf.b, base, argc);
        if a.k != VK_NUM || b.k != VK_NUM { return false; }
        if leaf.first >= OP_LT {
            let yes = number_compare(leaf.first, a.n, b.n);
            result = v_bool(yes);
            if leaf.choose {
                // A failed guard restarts in the VM. No getter, proxy or
                // coercion has been invoked on either path yet.
                var arm = leaf.d;
                if yes { arm = leaf.c; }
                let v, slot = leaf_value(es, arm, base, argc);
                if slot == -2 { return false; }
                result = v;
            }
            es.stack[base - 2] = result;
            es.sp = base - 1;
            return true;
        }
        var n = leaf_math(leaf.first, a.n, b.n);
        if leaf.combine != 0 {
            let c, _cp = leaf_value(es, leaf.c, base, argc);
            if c.k != VK_NUM { return false; }
            var m = c.n;
            if leaf.second != 0 {
                let d, _dp = leaf_value(es, leaf.d, base, argc);
                if d.k != VK_NUM { return false; }
                m = leaf_math(leaf.second, c.n, d.n);
            }
            n = leaf_math(leaf.combine, n, m);
        }
        result = v_num(n);
        if leaf.store {
            if prop < 0 || (es.props[prop].flags & PF_WRITE) == 0 { return false; }
            es.props[prop].v = result;
        }
    }
    es.stack[base - 2] = result;
    es.sp = base - 1;
    return true;
}
