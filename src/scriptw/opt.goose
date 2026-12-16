namespace sw;
// IR constant folding, peephole optimizations, string interning, and runtime reachability analysis.
import std;
import binary;
import scriptw.model;
import scriptw.ir;

fn opt_is_neg_zero(v: f64) -> bool {
    return binary::bits_of_f64(v) == 0x8000000000000000;
}

fn opt_is_nan(v: f64) -> bool {
    return v != v;
}

fn opt_try_fold_bin_num(op: i64, a: f64, b: f64) -> IrOp, bool {
    if op == IR_ADD { return IrOp { code: IR_NUM, num: a + b }, true; }
    if op == IR_SUB { return IrOp { code: IR_NUM, num: a - b }, true; }
    if op == IR_MUL { return IrOp { code: IR_NUM, num: a * b }, true; }
    if op == IR_DIV { return IrOp { code: IR_NUM, num: a / b }, true; }
    if op == IR_EXP {
        if b == 0.0 { return IrOp { code: IR_NUM, num: 1.0 }, true; }
        if b > 0.0 && b <= 64.0 && (b as! i64) as f64 == b {
            var res: f64 = 1.0;
            var base: f64 = a;
            var e: i64 = b as! i64;
            while e > 0 {
                if (e & 1) != 0 { res = res * base; }
                base = base * base;
                e = e >> 1;
            }
            return IrOp { code: IR_NUM, num: res }, true;
        }
        return IrOp {}, false;
    }
    if op == IR_LT { return IrOp { code: IR_BOOL, a: if a < b { 1 } else { 0 } }, true; }
    if op == IR_LE { return IrOp { code: IR_BOOL, a: if a <= b { 1 } else { 0 } }, true; }
    if op == IR_GT { return IrOp { code: IR_BOOL, a: if a > b { 1 } else { 0 } }, true; }
    if op == IR_GE { return IrOp { code: IR_BOOL, a: if a >= b { 1 } else { 0 } }, true; }
    if op == IR_SEQ || op == IR_EQ { return IrOp { code: IR_BOOL, a: if a == b { 1 } else { 0 } }, true; }
    if op == IR_SNE || op == IR_NE { return IrOp { code: IR_BOOL, a: if a != b { 1 } else { 0 } }, true; }
    return IrOp {}, false;
}

fn opt_is_pure_const(code: i64) -> bool {
    return code == IR_UNDEF || code == IR_NULL || code == IR_BOOL || code == IR_NUM || code == IR_STR;
}

fn opt_fold_func(m: Model&, ir: IrModule&, fid: i64, out_ops: IrOp[>..]&) {
    let f = ir.funcs[fid];
    let start = out_ops.len;
    var i: i64 = 0;
    while i < f.ops_len {
        let op = ir.ops[f.ops_start + i];
        i += 1;

        // Constant binary folding when top 2 emitted ops are constants.
        let n = out_ops.len - start;
        if n >= 2 {
            let prev1 = out_ops[out_ops.len - 1];
            let prev2 = out_ops[out_ops.len - 2];
            if prev2.code == IR_NUM && prev1.code == IR_NUM {
                let folded, ok = opt_try_fold_bin_num(op.code, prev2.num, prev1.num);
                if ok {
                    out_ops.pop();
                    out_ops[out_ops.len - 1] = folded;
                    continue;
                }
            }
            if prev2.code == IR_STR && prev1.code == IR_STR && op.code == IR_ADD {
                var cat: u8[>..] = [];
                cat.append(model_atom_bytes(m, prev2.a));
                cat.append(model_atom_bytes(m, prev1.a));
                let atom = model_intern(m, cat[..]);
                out_ops.pop();
                out_ops[out_ops.len - 1] = IrOp { code: IR_STR, a: atom };
                continue;
            }
        }
        if n >= 1 {
            let prev1 = out_ops[out_ops.len - 1];
            if prev1.code == IR_NUM && op.code == IR_NEG {
                out_ops[out_ops.len - 1] = IrOp { code: IR_NUM, num: -prev1.num };
                continue;
            }
            if prev1.code == IR_NUM && op.code == IR_POS {
                continue;
            }
            if prev1.code == IR_BOOL && op.code == IR_NOT {
                out_ops[out_ops.len - 1] = IrOp { code: IR_BOOL, a: if prev1.a != 0 { 0 } else { 1 } };
                continue;
            }
            if opt_is_pure_const(prev1.code) && op.code == IR_POP {
                out_ops.pop();
                continue;
            }
            // Fold `print("literal")` or `print(small_int)` into direct WASI literal write!
            if op.code == IR_PRINT_ARGS && op.a == 1 {
                if prev1.code == IR_STR {
                    out_ops[out_ops.len - 1] = IrOp { code: IR_PRINT_STR_LIT, a: prev1.a };
                    out_ops.push(IrOp { code: IR_UNDEF });
                    continue;
                }
                if prev1.code == IR_BOOL {
                    let atom = model_intern(m, if prev1.a != 0 { "true" } else { "false" });
                    out_ops[out_ops.len - 1] = IrOp { code: IR_PRINT_STR_LIT, a: atom };
                    out_ops.push(IrOp { code: IR_UNDEF });
                    continue;
                }
                if prev1.code == IR_NULL {
                    let atom = model_intern(m, "null");
                    out_ops[out_ops.len - 1] = IrOp { code: IR_PRINT_STR_LIT, a: atom };
                    out_ops.push(IrOp { code: IR_UNDEF });
                    continue;
                }
                if prev1.code == IR_UNDEF {
                    let atom = model_intern(m, "undefined");
                    out_ops[out_ops.len - 1] = IrOp { code: IR_PRINT_STR_LIT, a: atom };
                    out_ops.push(IrOp { code: IR_UNDEF });
                    continue;
                }
                if prev1.code == IR_NUM && !opt_is_nan(prev1.num) && !opt_is_neg_zero(prev1.num) && prev1.num >= -9007199254740991.0 && prev1.num <= 9007199254740991.0 && ((prev1.num as! i64) as f64) == prev1.num {
                    var nbuf: u8[>..] = [];
                    let iv: i64 = prev1.num as! i64;
                    format(nbuf, iv);
                    let atom = model_intern(m, nbuf[..]);
                    out_ops[out_ops.len - 1] = IrOp { code: IR_PRINT_STR_LIT, a: atom };
                    out_ops.push(IrOp { code: IR_UNDEF });
                    continue;
                }
            }
        }
        out_ops.push(op);
    }
    ir.funcs[fid].ops_start = start;
    ir.funcs[fid].ops_len = out_ops.len - start;
}

fn opt_record_op_needs(m: const Model&, ir: IrModule&, op: IrOp) {
    let c = op.code;
    if c == IR_STR || c == IR_PRINT_STR_LIT {
        let _ = ir_intern_str_atom(ir, m, op.a);
    } else if c == IR_BIGINT {
        let _ = ir_intern_str_atom(ir, m, op.a);
        ir.needs |= NEED_BIGINT | NEED_HEAP | NEED_STR | NEED_EXN;
    } else if c == IR_REGEX {
        let _ = ir_intern_str_atom(ir, m, op.a);
        let _ = ir_intern_str_atom(ir, m, op.b);
        ir.needs |= NEED_REGEX | NEED_OBJ | NEED_STR | NEED_HEAP | NEED_REALM;
    } else if c == IR_GLOBAL_GET || c == IR_GLOBAL_SET || c == IR_GLOBAL_DECL || c == IR_GLOBAL_TYPEOF || c == IR_GLOBAL_DEL {
        let _ = ir_intern_str_atom(ir, m, op.a);
        ir.needs |= NEED_REALM | NEED_OBJ | NEED_STR | NEED_HEAP | NEED_EXN;
    } else if c == IR_PROP_GET || c == IR_PROP_SET || c == IR_PROP_DEL || c == IR_DEF_PROP {
        let _ = ir_intern_str_atom(ir, m, op.a);
        ir.needs |= NEED_OBJ | NEED_STR | NEED_HEAP | NEED_REALM | NEED_EXN;
    } else if c == IR_THROW_TYPE_ERR {
        let _ = ir_intern_str_atom(ir, m, op.a);
        ir.needs |= NEED_EXN | NEED_OBJ | NEED_STR | NEED_HEAP | NEED_REALM;
    }

    if c == IR_PRINT_STR_LIT {
        ir.needs |= NEED_WASI_WRITE;
    } else if c == IR_PRINT_ARGS {
        ir.needs |= NEED_WASI_WRITE | NEED_STR | NEED_HEAP;
    } else if c == IR_STR || c == IR_TO_STR || c == IR_TYPEOF {
        ir.needs |= NEED_STR | NEED_HEAP;
    } else if c == IR_CELL_NEW || c == IR_CELL_GET || c == IR_CELL_SET {
        ir.needs |= NEED_HEAP;
    } else if c == IR_NEW_OBJ || c == IR_ELEM_GET || c == IR_ELEM_SET || c == IR_ELEM_DEL || c == IR_DEF_ELEM || c == IR_DEF_ACCESSOR || c == IR_OBJ_SPREAD || c == IR_SET_PROTO || c == IR_GET_PROTO || c == IR_KEYS_ARR || c == IR_OBJ_REST || c == IR_IN || c == IR_INSTANCEOF {
        ir.needs |= NEED_OBJ | NEED_ARR | NEED_STR | NEED_HEAP | NEED_REALM | NEED_EXN;
    } else if c == IR_NEW_ARR || c == IR_ARR_PUSH || c == IR_ARR_HOLE || c == IR_ARR_SPREAD || c == IR_ITER_TO_ARR || c == IR_ARR_SLICE || c == IR_REST_ARR || c == IR_ARGUMENTS_OBJ {
        ir.needs |= NEED_ARR | NEED_OBJ | NEED_STR | NEED_HEAP | NEED_REALM | NEED_EXN;
    } else if c == IR_CLOSURE || c == IR_CALL || c == IR_CALL_SPREAD || c == IR_NEW || c == IR_NEW_SPREAD || c == IR_CLASS_INIT || c == IR_SUPER_CALL || c == IR_SUPER_CALL_SPREAD {
        ir.needs |= NEED_FUNC | NEED_OBJ | NEED_ARR | NEED_STR | NEED_HEAP | NEED_REALM | NEED_EXN;
    } else if c == IR_TRY_BEGIN || c == IR_THROW || c == IR_CHECK_TDZ || c == IR_UNSUPPORTED_EVAL {
        ir.needs |= NEED_EXN | NEED_WASI_WRITE | NEED_WASI_EXIT | NEED_STR | NEED_HEAP;
    } else if c == IR_ADD || c == IR_SUB || c == IR_MUL || c == IR_DIV || c == IR_MOD || c == IR_EXP || c == IR_SHL || c == IR_SAR || c == IR_SHR || c == IR_BAND || c == IR_BOR || c == IR_BXOR || c == IR_EQ || c == IR_NE || c == IR_SEQ || c == IR_SNE || c == IR_LT || c == IR_LE || c == IR_GT || c == IR_GE || c == IR_NEG || c == IR_POS || c == IR_BITNOT || c == IR_TO_NUM || c == IR_INC_VAL || c == IR_DEC_VAL {
        ir.needs |= NEED_STR | NEED_HEAP;
    } else if c == IR_AWAIT || c == IR_PROMISE_RESOLVE || c == IR_PROMISE_REJECT {
        ir.needs |= NEED_REALM | NEED_OBJ | NEED_FUNC | NEED_ARR | NEED_STR | NEED_HEAP | NEED_EXN;
    }
}

fn optimize_ir(m: Model&, ir: IrModule&) {
    // 1. Fold constants & peepholes into a fresh op stream.
    var new_ops: IrOp[>..] = [];
    for fid in ir.funcs.len {
        opt_fold_func(m, ir, fid, new_ops);
    }
    ir.ops.clear();
    for op in new_ops { ir.ops.push(op); }

    // 2. Compute exact runtime capability bitmask & intern static strings.
    ir.needs = 0;
    ir.str_atoms.clear();
    ir.atom_to_str_idx.clear();
    // Always reserve index 0 for empty string if any strings are used.
    let _ = ir_intern_str_atom(ir, m, ATOM_EMPTY);

    for f in ir.funcs {
        if f.name_atom >= 0 { let _ = ir_intern_str_atom(ir, m, f.name_atom); }
        for i in f.ops_len {
            opt_record_op_needs(m, ir, ir.ops[f.ops_start + i]);
        }
    }
    // If multiple functions exist, enable function/closure support.
    if ir.funcs.len > 1 {
        ir.needs |= NEED_FUNC | NEED_HEAP;
    }
    // Transitive runtime dependencies.
    if (ir.needs & NEED_REALM) != 0 {
        ir.needs |= NEED_OBJ | NEED_ARR | NEED_FUNC | NEED_STR | NEED_HEAP | NEED_EXN | NEED_WASI_WRITE | NEED_WASI_EXIT | NEED_WASI_CLOCK;
    }
    if (ir.needs & NEED_EXN) != 0 {
        ir.needs |= NEED_WASI_WRITE | NEED_WASI_EXIT | NEED_STR | NEED_HEAP;
    }
    if (ir.needs & NEED_FUNC) != 0 {
        ir.needs |= NEED_OBJ | NEED_ARR | NEED_HEAP;
    }
    if (ir.needs & NEED_ARR) != 0 {
        ir.needs |= NEED_OBJ | NEED_HEAP;
    }
    if (ir.needs & NEED_OBJ) != 0 {
        ir.needs |= NEED_STR | NEED_HEAP;
    }
}
