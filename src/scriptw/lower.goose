namespace sw;
// AST -> Spec/Lowering IR compiler.
import std;
import scriptw.model;
import scriptw.ast;
import scriptw.resolve;
import scriptw.ir;

struct CtrlTarget {
    label_atom: i64 = -1,    // -1 for unlabeled loop/switch
    break_depth: i64 = 0,    // ctrl_depth of outer break block
    cont_depth: i64 = -1,    // ctrl_depth of continue block (-1 for switch/labeled non-loop)
    is_loop: bool = false,
}

struct FinallyFrame {
    kind_local: i64 = -1,
    val_local: i64 = -1,
    exit_depth: i64 = 0,     // ctrl_depth of block exiting into finally
    ctrl_base: i64 = 0,      // ctrls.len when entering try
    jump_targets_start: i64 = 0,
}

struct LowerCtx {
    func_id: i64 = 0,
    is_strict: bool = false,
    is_async: bool = false,
    next_local: i64 = 0,
    ctrl_depth: i64 = 0,
    super_local: i64 = -1,      // holds super constructor for derived class methods/ctors
    is_static_method: bool = false,
    this_local: i64 = -1,       // local holding `this` if mutated by super()
    cur_class_id: i64 = -1,
}

root struct Lowerer {
    ctrls: CtrlTarget[>..<] = [],
    fins: FinallyFrame[>..<] = [],
    // Queued AST functions to lower after current function finishes (avoids interleaving ops!).
    pending_funcs: i64[>..] = [],
    func_lowered: bool[>..] = [],
    // For each AST class: super_ctor local in enclosing scope, plus ctor IrFunc ID.
    class_super_local: i64[>..] = [],
    // Scratch for `for (let)` captured binding slots.
    for_let_slots: i64[>..<] = [],
    // Scratch for jump target recording across finally.
    fin_jumps: i64[>..<] = [],
    // Track whether global `print` or `console` was ever declared/assigned so we know when direct fast path is safe.
    print_shadowed: bool = false,
    console_shadowed: bool = false,
    // Pending label atom from STMT_LABEL applied to next statement.
    pending_label: i64 = -1,
    // Current class super expression / instance fields for constructor lowering.
    class_has_super: bool[>..] = [],
    func_owner_class: i64[>..] = [],
    func_is_static: bool[>..] = [],
}

fn low_alloc_temp(ctx: LowerCtx&) -> i64 {
    let slot = ctx.next_local;
    ctx.next_local += 1;
    return slot;
}

fn low_emit_binding_get(ir: IrModule&, r: const Res&, bid: i64, upval: i64) {
    let b = r.bindings[bid];
    if b.is_global {
        ir_emit(ir, IR_GLOBAL_GET, b.atom, 0, 0);
        return;
    }
    if upval >= 0 {
        ir_emit(ir, IR_UPVAL_GET, upval, 0, 0);
    } else if b.captured {
        ir_emit(ir, IR_CELL_GET, b.slot, 0, 0);
    } else {
        ir_emit(ir, IR_LOCAL_GET, b.slot, 0, 0);
    }
    if b.is_tdz {
        ir_emit(ir, IR_CHECK_TDZ, 0, 0, 0);
    }
}

fn low_emit_binding_set(ir: IrModule&, m: Model&, r: const Res&, bid: i64, upval: i64, is_init: bool, is_strict: bool) {
    let b = r.bindings[bid];
    if !is_init && b.is_const {
        ir_emit(ir, IR_POP, 0, 0, 0);
        let msg = model_intern(m, "Assignment to constant variable");
        ir_emit(ir, IR_THROW_TYPE_ERR, msg, 0, 0);
        return;
    }
    if b.is_global {
        ir_emit(ir, IR_GLOBAL_SET, b.atom, if is_strict { 1 } else { 0 }, 0);
        return;
    }
    if upval >= 0 {
        ir_emit(ir, IR_UPVAL_SET, upval, 0, 0);
    } else if b.captured {
        ir_emit(ir, IR_CELL_SET, b.slot, 0, 0);
    } else {
        ir_emit(ir, IR_LOCAL_SET, b.slot, 0, 0);
    }
}

fn low_private_atom(m: Model&, class_id: i64, name_atom: i64) -> i64 {
    var buf: u8[>..] = [];
    buf.append("__priv_");
    format(buf, class_id);
    buf.push('_');
    buf.append(model_atom_bytes(m, name_atom));
    return model_intern(m, buf[..]);
}

// Emit jump (break or continue) respecting any enclosing `finally` blocks!
fn low_emit_jump(lc: Lowerer&, ir: IrModule&, ctx: LowerCtx&, is_break: bool, label_atom: i64) {
    var target_idx: i64 = -1;
    var i = lc.ctrls.len - 1;
    while i >= 0 {
        let c = lc.ctrls[i];
        if label_atom >= 0 {
            if c.label_atom == label_atom {
                target_idx = i;
                break;
            }
        } else {
            if is_break {
                if c.label_atom < 0 { target_idx = i; break; }
            } else {
                if c.is_loop && c.cont_depth >= 0 { target_idx = i; break; }
            }
        }
        i -= 1;
    }
    if target_idx < 0 { return; }
    let tgt = lc.ctrls[target_idx];
    let target_depth = if is_break { tgt.break_depth } else { tgt.cont_depth };
    // Check if an active finally block sits between us and target_idx.
    if lc.fins.len > 0 {
        let f = lc.fins[lc.fins.len - 1];
        if target_idx < f.ctrl_base {
            // Encode jump target index: 10 + target_idx*2 + (is_break ? 0 : 1).
            let code = 10 + target_idx * 2 + (if is_break { 0 } else { 1 });
            ir_emit_num(ir, code as! f64);
            ir_emit(ir, IR_LOCAL_SET, f.kind_local, 0, 0);
            ir_emit(ir, IR_BR, ctx.ctrl_depth - f.exit_depth, 0, 0);
            return;
        }
    }
    ir_emit(ir, IR_BR, ctx.ctrl_depth - target_depth, 0, 0);
}

fn low_emit_return(lc: Lowerer&, ir: IrModule&, ctx: LowerCtx&) {
    // Assumes return JSVal is on top of stack.
    if lc.fins.len > 0 {
        let f = lc.fins[lc.fins.len - 1];
        ir_emit(ir, IR_LOCAL_SET, f.val_local, 0, 0);
        ir_emit_num(ir, 1.0);
        ir_emit(ir, IR_LOCAL_SET, f.kind_local, 0, 0);
        ir_emit(ir, IR_BR, ctx.ctrl_depth - f.exit_depth, 0, 0);
        return;
    }
    ir_emit(ir, IR_RETURN, 0, 0, 0);
}

// Lower pattern binding/assignment: consumes value on top of stack!
recursive fn low_pat_assign(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, pid: i64, is_init: bool) {
    if pid < 0 {
        ir_emit(ir, IR_POP, 0, 0, 0);
        return;
    }
    let p = a.pats[pid];
    if p.kind == PAT_IDENT {
        let bid = r.pat_binding[pid];
        if bid >= 0 {
            low_emit_binding_set(ir, m, r, bid, r.pat_upval[pid], is_init, ctx.is_strict);
        } else {
            ir_emit(ir, IR_GLOBAL_SET, p.a, if ctx.is_strict { 1 } else { 0 }, 0);
        }
        return;
    }
    if p.kind == PAT_EXPR {
        let val_tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_LOCAL_SET, val_tmp, 0, 0);
        let me = a.exprs[p.a];
        if me.kind == EXPR_MEMBER {
            low_expr(lc, m, a, r, ir, ctx, me.a);
            if (me.flags & EF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, me.b);
                ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
                ir_emit(ir, IR_ELEM_SET, 0, if ctx.is_strict { 1 } else { 0 }, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else {
                let prop = if (me.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, me.b) } else { me.b };
                ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
                ir_emit(ir, IR_PROP_SET, prop, if ctx.is_strict { 1 } else { 0 }, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            }
        }
        return;
    }
    if p.kind == PAT_ASSIGN {
        let tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
        ir_emit(ir, IR_IS_UNDEF, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        low_expr(lc, m, a, r, ir, ctx, p.b);
        ir_emit(ir, IR_LOCAL_SET, tmp, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
        low_pat_assign(lc, m, a, r, ir, ctx, p.a, is_init);
        return;
    }
    if p.kind == PAT_ARRAY {
        let arr_tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_ITER_TO_ARR, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, arr_tmp, 0, 0);
        for i in p.b {
            let sub = a.ids[p.a + i];
            if sub < 0 { continue; }
            if a.pats[sub].kind == PAT_REST {
                ir_emit(ir, IR_LOCAL_GET, arr_tmp, 0, 0);
                ir_emit(ir, IR_ARR_SLICE, i, 0, 0);
                low_pat_assign(lc, m, a, r, ir, ctx, a.pats[sub].a, is_init);
                break;
            }
            ir_emit(ir, IR_LOCAL_GET, arr_tmp, 0, 0);
            ir_emit_num(ir, i as! f64);
            ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
            low_pat_assign(lc, m, a, r, ir, ctx, sub, is_init);
        }
        return;
    }
    if p.kind == PAT_OBJECT {
        let obj_tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_LOCAL_SET, obj_tmp, 0, 0);
        var has_rest = false;
        for i in p.b {
            if a.pat_props[p.a + i].is_rest { has_rest = true; }
        }
        var excl_tmp: i64 = -1;
        if has_rest {
            excl_tmp = low_alloc_temp(ctx);
            ir_emit(ir, IR_NEW_ARR, p.b, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, excl_tmp, 0, 0);
        }
        for i in p.b {
            let pp = a.pat_props[p.a + i];
            if pp.is_rest {
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, excl_tmp, 0, 0);
                ir_emit(ir, IR_OBJ_REST, 0, 0, 0);
                low_pat_assign(lc, m, a, r, ir, ctx, pp.pat, is_init);
                break;
            }
            if (pp.flags & PF_COMPUTED) != 0 {
                let ktmp = low_alloc_temp(ctx);
                low_expr(lc, m, a, r, ir, ctx, pp.key_expr);
                ir_emit(ir, IR_LOCAL_SET, ktmp, 0, 0);
                if has_rest {
                    ir_emit(ir, IR_LOCAL_GET, excl_tmp, 0, 0);
                    ir_emit(ir, IR_LOCAL_GET, ktmp, 0, 0);
                    ir_emit(ir, IR_ARR_PUSH, 0, 0, 0);
                    ir_emit(ir, IR_POP, 0, 0, 0);
                }
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, ktmp, 0, 0);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
            } else {
                if has_rest {
                    ir_emit(ir, IR_LOCAL_GET, excl_tmp, 0, 0);
                    ir_emit(ir, IR_STR, pp.key_atom, 0, 0);
                    ir_emit(ir, IR_ARR_PUSH, 0, 0, 0);
                    ir_emit(ir, IR_POP, 0, 0, 0);
                }
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_PROP_GET, pp.key_atom, 0, 0);
            }
            low_pat_assign(lc, m, a, r, ir, ctx, pp.pat, is_init);
        }
        return;
    }
    ir_emit(ir, IR_POP, 0, 0, 0);
}

fn low_binop_to_ir(op: i64) -> i64 {
    if op == BOP_ADD { return IR_ADD; }
    if op == BOP_SUB { return IR_SUB; }
    if op == BOP_MUL { return IR_MUL; }
    if op == BOP_DIV { return IR_DIV; }
    if op == BOP_MOD { return IR_MOD; }
    if op == BOP_EXP { return IR_EXP; }
    if op == BOP_SHL { return IR_SHL; }
    if op == BOP_SAR { return IR_SAR; }
    if op == BOP_SHR { return IR_SHR; }
    if op == BOP_BAND { return IR_BAND; }
    if op == BOP_BOR { return IR_BOR; }
    if op == BOP_BXOR { return IR_BXOR; }
    if op == BOP_EQ { return IR_EQ; }
    if op == BOP_NE { return IR_NE; }
    if op == BOP_SEQ { return IR_SEQ; }
    if op == BOP_SNE { return IR_SNE; }
    if op == BOP_LT { return IR_LT; }
    if op == BOP_LE { return IR_LE; }
    if op == BOP_GT { return IR_GT; }
    if op == BOP_GE { return IR_GE; }
    if op == BOP_IN { return IR_IN; }
    if op == BOP_INSTANCEOF { return IR_INSTANCEOF; }
    return IR_NOP;
}

fn low_aop_to_ir(aop: i64) -> i64 {
    if aop == AOP_ADD { return IR_ADD; }
    if aop == AOP_SUB { return IR_SUB; }
    if aop == AOP_MUL { return IR_MUL; }
    if aop == AOP_DIV { return IR_DIV; }
    if aop == AOP_MOD { return IR_MOD; }
    if aop == AOP_EXP { return IR_EXP; }
    if aop == AOP_SHL { return IR_SHL; }
    if aop == AOP_SAR { return IR_SAR; }
    if aop == AOP_SHR { return IR_SHR; }
    if aop == AOP_BAND { return IR_BAND; }
    if aop == AOP_BOR { return IR_BOR; }
    if aop == AOP_BXOR { return IR_BXOR; }
    return IR_NOP;
}

fn low_has_spread_arg(a: const Ast&, start: i64, count: i64) -> bool {
    for i in count {
        let arg = a.ids[start + i];
        if arg >= 0 && a.exprs[arg].kind == EXPR_SPREAD { return true; }
    }
    return false;
}

recursive fn low_push_args_array(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, start: i64, count: i64) {
    ir_emit(ir, IR_NEW_ARR, count, 0, 0);
    for i in count {
        let arg = a.ids[start + i];
        if arg >= 0 && a.exprs[arg].kind == EXPR_SPREAD {
            low_expr(lc, m, a, r, ir, ctx, a.exprs[arg].a);
            ir_emit(ir, IR_ARR_SPREAD, 0, 0, 0);
        } else {
            low_expr(lc, m, a, r, ir, ctx, arg);
            ir_emit(ir, IR_ARR_PUSH, 0, 0, 0);
        }
    }
}

// Lower a class expression or declaration, leaving the class constructor JSVal on the stack.
recursive fn low_class_expr(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, cid: i64) {
    let c = a.classes[cid];
    var super_local: i64 = -1;
    if c.super_expr >= 0 {
        super_local = low_alloc_temp(ctx);
        low_expr(lc, m, a, r, ir, ctx, c.super_expr);
        ir_emit(ir, IR_LOCAL_SET, super_local, 0, 0);
        lc.class_has_super[cid] = true;
    }
    lc.class_super_local[cid] = super_local;

    // Find explicit constructor or synthesize a default one.
    var ctor_fid: i64 = -1;
    for i in c.elems_len {
        let p = a.props[c.elems_start + i];
        if p.kind == PROP_METHOD && (a.funcs[p.val_expr].flags & FN_CONSTRUCTOR) != 0 {
            ctor_fid = p.val_expr + 1;
            lc.func_owner_class[ctor_fid] = cid;
        }
    }
    if ctor_fid < 0 {
        // Synthesize an empty IrFunc for default constructor.
        ctor_fid = ir.funcs.len;
        let ops_start = ir.ops.len;
        if c.super_expr >= 0 {
            // Default derived constructor: return super(...arguments)
            // We'll call prototype of constructor via super_local? Even simpler:
            // read [[Prototype]] of new.target/callee!
            ir_emit(ir, IR_NEW_TARGET, 0, 0, 0);
            ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
            ir_emit(ir, IR_NEW_TARGET, 0, 0, 0);
            ir_emit(ir, IR_REST_ARR, 0, 0, 0);
            ir_emit(ir, IR_SUPER_CALL_SPREAD, 0, 0, 0);
            // Initialize instance fields on returned object if any.
            let tmp_this = 0;
            ir_emit(ir, IR_LOCAL_SET, tmp_this, 0, 0);
            var fctx = LowerCtx { func_id: ctor_fid, is_strict: true, next_local: 1, this_local: tmp_this, cur_class_id: cid };
            for i in c.elems_len {
                let p = a.props[c.elems_start + i];
                if p.kind == PROP_FIELD && (p.flags & PF_STATIC) == 0 {
                    ir_emit(ir, IR_LOCAL_GET, tmp_this, 0, 0);
                    if (p.flags & PF_COMPUTED) != 0 {
                        low_expr(lc, m, a, r, ir, fctx, p.key_expr);
                        if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, fctx, p.val_expr); }
                        else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                        ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                        ir_emit(ir, IR_POP, 0, 0, 0);
                    } else {
                        let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, cid, p.key_atom) } else { p.key_atom };
                        if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, fctx, p.val_expr); }
                        else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                        ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                        ir_emit(ir, IR_POP, 0, 0, 0);
                    }
                }
            }
            ir_emit(ir, IR_LOCAL_GET, tmp_this, 0, 0);
            ir_emit(ir, IR_RETURN, 0, 0, 0);
            ir.funcs.push(IrFunc {
                id: ctor_fid, name_atom: c.name_atom, arity: 0, local_count: fctx.next_local,
                flags: FN_CONSTRUCTOR, ops_start: ops_start, ops_len: ir.ops.len - ops_start, is_strict: true,
            });
        } else {
            var fctx = LowerCtx { func_id: ctor_fid, is_strict: true, next_local: 0, cur_class_id: cid };
            for i in c.elems_len {
                let p = a.props[c.elems_start + i];
                if p.kind == PROP_FIELD && (p.flags & PF_STATIC) == 0 {
                    ir_emit(ir, IR_THIS, 0, 0, 0);
                    if (p.flags & PF_COMPUTED) != 0 {
                        low_expr(lc, m, a, r, ir, fctx, p.key_expr);
                        if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, fctx, p.val_expr); }
                        else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                        ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                        ir_emit(ir, IR_POP, 0, 0, 0);
                    } else {
                        let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, cid, p.key_atom) } else { p.key_atom };
                        if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, fctx, p.val_expr); }
                        else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                        ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                        ir_emit(ir, IR_POP, 0, 0, 0);
                    }
                }
            }
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
            ir_emit(ir, IR_RETURN, 0, 0, 0);
            ir.funcs.push(IrFunc {
                id: ctor_fid, name_atom: c.name_atom, arity: 0, local_count: fctx.next_local,
                flags: FN_CONSTRUCTOR, ops_start: ops_start, ops_len: ir.ops.len - ops_start, is_strict: true,
            });
        }
    } else {
        lc.pending_funcs.push(ctor_fid);
    }

    let ctor_local = low_alloc_temp(ctx);
    let proto_local = low_alloc_temp(ctx);
    ir_emit(ir, IR_CLOSURE, ctor_fid, 0, 0);
    if super_local >= 0 {
        ir_emit(ir, IR_LOCAL_GET, super_local, 0, 0);
    } else {
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
    }
    ir_emit(ir, IR_CLASS_INIT, 0, 0, 0);
    ir_emit(ir, IR_LOCAL_TEE, ctor_local, 0, 0);
    ir_emit(ir, IR_PROP_GET, ATOM_PROTOTYPE, 0, 0);
    ir_emit(ir, IR_LOCAL_SET, proto_local, 0, 0);

    // Bind inner class expression name if present.
    let cbid = r.class_name_binding[cid];
    if cbid >= 0 && r.bindings[cbid].func_id == ctx.func_id {
        ir_emit(ir, IR_LOCAL_GET, ctor_local, 0, 0);
        low_emit_binding_set(ir, m, r, cbid, -1, true, true);
    }

    // Install methods, accessors, static fields, and static blocks.
    for i in c.elems_len {
        let p = a.props[c.elems_start + i];
        let is_static = (p.flags & PF_STATIC) != 0;
        if p.kind == PROP_METHOD || p.kind == PROP_GET || p.kind == PROP_SET {
            let mfid = p.val_expr + 1;
            if mfid == ctor_fid { continue; }
            lc.func_owner_class[mfid] = cid;
            lc.func_is_static[mfid] = is_static;
            lc.pending_funcs.push(mfid);
            let target_local = if is_static { ctor_local } else { proto_local };
            ir_emit(ir, IR_LOCAL_GET, target_local, 0, 0);
            if p.kind == PROP_GET || p.kind == PROP_SET {
                if (p.flags & PF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                } else {
                    let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, cid, p.key_atom) } else { p.key_atom };
                    ir_emit(ir, IR_STR, k, 0, 0);
                }
                ir_emit(ir, IR_CLOSURE, mfid, 0, 0);
                ir_emit(ir, IR_DEF_ACCESSOR, if p.kind == PROP_GET { 0 } else { 1 }, 0, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else if (p.flags & PF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                ir_emit(ir, IR_CLOSURE, mfid, 0, 0);
                ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else {
                let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, cid, p.key_atom) } else { p.key_atom };
                ir_emit(ir, IR_CLOSURE, mfid, 0, 0);
                ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            }
        } else if p.kind == PROP_FIELD && is_static {
            ir_emit(ir, IR_LOCAL_GET, ctor_local, 0, 0);
            if (p.flags & PF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else {
                let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, cid, p.key_atom) } else { p.key_atom };
                if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            }
        } else if p.kind == PROP_STATIC_BLOCK {
            low_stmt(lc, m, a, r, ir, ctx, p.val_expr);
        }
    }
    ir_emit(ir, IR_LOCAL_GET, ctor_local, 0, 0);
}

// Lower an optional chain expression with short-circuiting to `out_local` via `chain_depth`.
recursive fn low_chain_expr(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, eid: i64, out_local: i64, chain_depth: i64) {
    let e = a.exprs[eid];
    if e.kind == EXPR_MEMBER && (e.flags & EF_OPTIONAL) != 0 {
        low_chain_expr(lc, m, a, r, ir, ctx, e.a, out_local, chain_depth);
        let base_tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_LOCAL_TEE, base_tmp, 0, 0);
        ir_emit(ir, IR_IS_NULLISH, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, out_local, 0, 0);
        ir_emit(ir, IR_BR, ctx.ctrl_depth - chain_depth, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_LOCAL_GET, base_tmp, 0, 0);
        if (e.flags & EF_COMPUTED) != 0 {
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
        } else {
            let prop = if (e.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, e.b) } else { e.b };
            ir_emit(ir, IR_PROP_GET, prop, 0, 0);
        }
        return;
    }
    if e.kind == EXPR_CALL && (e.flags & EF_OPTIONAL) != 0 {
        let ce = a.exprs[e.a];
        let fn_tmp = low_alloc_temp(ctx);
        let this_tmp = low_alloc_temp(ctx);
        if ce.kind == EXPR_MEMBER {
            low_chain_expr(lc, m, a, r, ir, ctx, ce.a, out_local, chain_depth);
            ir_emit(ir, IR_LOCAL_TEE, this_tmp, 0, 0);
            if (ce.flags & EF_OPTIONAL) != 0 {
                ir_emit(ir, IR_IS_NULLISH, 0, 0, 0);
                ir_emit(ir, IR_IF, 0, 0, 0);
                ctx.ctrl_depth += 1;
                ir_emit(ir, IR_UNDEF, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_SET, out_local, 0, 0);
                ir_emit(ir, IR_BR, ctx.ctrl_depth - chain_depth, 0, 0);
                ir_emit(ir, IR_END, 0, 0, 0);
                ctx.ctrl_depth -= 1;
                ir_emit(ir, IR_LOCAL_GET, this_tmp, 0, 0);
            }
            if (ce.flags & EF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, ce.b);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
            } else {
                ir_emit(ir, IR_PROP_GET, ce.b, 0, 0);
            }
        } else {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, this_tmp, 0, 0);
            low_chain_expr(lc, m, a, r, ir, ctx, e.a, out_local, chain_depth);
        }
        ir_emit(ir, IR_LOCAL_TEE, fn_tmp, 0, 0);
        ir_emit(ir, IR_IS_NULLISH, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, out_local, 0, 0);
        ir_emit(ir, IR_BR, ctx.ctrl_depth - chain_depth, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_LOCAL_GET, fn_tmp, 0, 0);
        ir_emit(ir, IR_LOCAL_GET, this_tmp, 0, 0);
        if low_has_spread_arg(a, e.b, e.c) {
            low_push_args_array(lc, m, a, r, ir, ctx, e.b, e.c);
            ir_emit(ir, IR_CALL_SPREAD, 0, 0, 0);
        } else {
            for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
            ir_emit(ir, IR_CALL, e.c, 0, 0);
        }
        return;
    }
    if e.kind == EXPR_MEMBER {
        low_chain_expr(lc, m, a, r, ir, ctx, e.a, out_local, chain_depth);
        if (e.flags & EF_COMPUTED) != 0 {
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
        } else {
            let prop = if (e.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, e.b) } else { e.b };
            ir_emit(ir, IR_PROP_GET, prop, 0, 0);
        }
        return;
    }
    if e.kind == EXPR_CALL {
        let ce = a.exprs[e.a];
        if ce.kind == EXPR_MEMBER {
            let this_tmp = low_alloc_temp(ctx);
            low_chain_expr(lc, m, a, r, ir, ctx, ce.a, out_local, chain_depth);
            ir_emit(ir, IR_LOCAL_TEE, this_tmp, 0, 0);
            if (ce.flags & EF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, ce.b);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
            } else {
                ir_emit(ir, IR_PROP_GET, ce.b, 0, 0);
            }
            ir_emit(ir, IR_LOCAL_GET, this_tmp, 0, 0);
        } else {
            low_chain_expr(lc, m, a, r, ir, ctx, e.a, out_local, chain_depth);
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
        }
        if low_has_spread_arg(a, e.b, e.c) {
            low_push_args_array(lc, m, a, r, ir, ctx, e.b, e.c);
            ir_emit(ir, IR_CALL_SPREAD, 0, 0, 0);
        } else {
            for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
            ir_emit(ir, IR_CALL, e.c, 0, 0);
        }
        return;
    }
    low_expr(lc, m, a, r, ir, ctx, eid);
}

// Lower expression leaving exactly one JSVal (i64) on the stack.
recursive fn low_expr(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, eid: i64) {
    if eid < 0 {
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
        return;
    }
    let e = a.exprs[eid];

    if e.kind == EXPR_NULL { ir_emit(ir, IR_NULL, 0, 0, 0); return; }
    if e.kind == EXPR_BOOL { ir_emit(ir, IR_BOOL, e.a, 0, 0); return; }
    if e.kind == EXPR_NUM { ir_emit_num(ir, e.num); return; }
    if e.kind == EXPR_STR { ir_emit(ir, IR_STR, e.a, 0, 0); return; }
    if e.kind == EXPR_BIGINT { ir_emit(ir, IR_BIGINT, e.a, 0, 0); return; }
    if e.kind == EXPR_REGEX { ir_emit(ir, IR_REGEX, e.a, e.b, 0); return; }

    if e.kind == EXPR_THIS {
        if ctx.this_local >= 0 {
            ir_emit(ir, IR_LOCAL_GET, ctx.this_local, 0, 0);
            return;
        }
        let uv = r.expr_upval[eid];
        if uv >= 0 {
            ir_emit(ir, IR_UPVAL_GET, uv, 0, 0);
        } else {
            ir_emit(ir, IR_THIS, 0, 0, 0);
        }
        return;
    }
    if e.kind == EXPR_NEW_TARGET {
        ir_emit(ir, IR_NEW_TARGET, 0, 0, 0);
        return;
    }
    if e.kind == EXPR_SUPER {
        if ctx.cur_class_id >= 0 {
            ir_emit(ir, IR_THIS, 0, 0, 0);
            ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
            ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
        } else {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
        }
        return;
    }

    if e.kind == EXPR_IDENT {
        let bid = r.expr_binding[eid];
        if bid >= 0 {
            low_emit_binding_get(ir, r, bid, r.expr_upval[eid]);
            return;
        }
        if e.a == ATOM_UNDEFINED {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
            return;
        }
        if e.a == ATOM_NAN {
            ir_emit_num(ir, 0.0 / 0.0);
            return;
        }
        if e.a == ATOM_INFINITY {
            ir_emit_num(ir, 1.0 / 0.0);
            return;
        }
        if e.a == ATOM_ARGUMENTS && ctx.func_id > 0 {
            ir_emit(ir, IR_ARGUMENTS_OBJ, 0, 0, 0);
            return;
        }
        ir_emit(ir, IR_GLOBAL_GET, e.a, 0, 0);
        return;
    }

    if e.kind == EXPR_CHAIN {
        let out_tmp = low_alloc_temp(ctx);
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let chain_d = ctx.ctrl_depth;
        low_chain_expr(lc, m, a, r, ir, ctx, e.a, out_tmp, chain_d);
        ir_emit(ir, IR_LOCAL_SET, out_tmp, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_LOCAL_GET, out_tmp, 0, 0);
        return;
    }

    if e.kind == EXPR_ARRAY {
        ir_emit(ir, IR_NEW_ARR, e.b, 0, 0);
        for i in e.b {
            let elem = a.ids[e.a + i];
            if elem < 0 {
                ir_emit(ir, IR_ARR_HOLE, 0, 0, 0);
            } else if a.exprs[elem].kind == EXPR_SPREAD {
                low_expr(lc, m, a, r, ir, ctx, a.exprs[elem].a);
                ir_emit(ir, IR_ARR_SPREAD, 0, 0, 0);
            } else {
                low_expr(lc, m, a, r, ir, ctx, elem);
                ir_emit(ir, IR_ARR_PUSH, 0, 0, 0);
            }
        }
        return;
    }

    if e.kind == EXPR_OBJECT {
        ir_emit(ir, IR_NEW_OBJ, 0, 0, 0);
        for i in e.b {
            let p = a.props[e.a + i];
            if p.kind == PROP_SPREAD {
                low_expr(lc, m, a, r, ir, ctx, p.val_expr);
                ir_emit(ir, IR_OBJ_SPREAD, 0, 0, 0);
            } else if p.kind == PROP_GET || p.kind == PROP_SET {
                let fid = p.val_expr + 1;
                lc.pending_funcs.push(fid);
                if (p.flags & PF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                } else {
                    ir_emit(ir, IR_STR, p.key_atom, 0, 0);
                }
                ir_emit(ir, IR_CLOSURE, fid, 0, 0);
                ir_emit(ir, IR_DEF_ACCESSOR, if p.kind == PROP_GET { 0 } else { 1 }, 0, 0);
            } else if p.kind == PROP_METHOD {
                let fid = p.val_expr + 1;
                lc.pending_funcs.push(fid);
                if (p.flags & PF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                    ir_emit(ir, IR_CLOSURE, fid, 0, 0);
                    ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                } else {
                    ir_emit(ir, IR_CLOSURE, fid, 0, 0);
                    ir_emit(ir, IR_DEF_PROP, p.key_atom, 0, 0);
                }
            } else {
                if (p.flags & PF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                    low_expr(lc, m, a, r, ir, ctx, p.val_expr);
                    ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                } else if p.key_atom == ATOM_PROTO && (p.flags & PF_SHORTHAND) == 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.val_expr);
                    ir_emit(ir, IR_SET_PROTO, 0, 0, 0);
                } else {
                    low_expr(lc, m, a, r, ir, ctx, p.val_expr);
                    ir_emit(ir, IR_DEF_PROP, p.key_atom, 0, 0);
                }
            }
        }
        return;
    }

    if e.kind == EXPR_FUNC {
        let fid = e.a + 1;
        lc.pending_funcs.push(fid);
        ir_emit(ir, IR_CLOSURE, fid, 0, 0);
        return;
    }

    if e.kind == EXPR_CLASS {
        low_class_expr(lc, m, a, r, ir, ctx, e.a);
        return;
    }

    if e.kind == EXPR_TEMPLATE {
        if e.c >= 0 {
            // Tagged template: tag(strings_arr, expr0, expr1, ...).
            let tag_e = a.exprs[e.c];
            let this_tmp = low_alloc_temp(ctx);
            if tag_e.kind == EXPR_MEMBER {
                low_expr(lc, m, a, r, ir, ctx, tag_e.a);
                ir_emit(ir, IR_LOCAL_TEE, this_tmp, 0, 0);
                if (tag_e.flags & EF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, tag_e.b);
                    ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
                } else {
                    ir_emit(ir, IR_PROP_GET, tag_e.b, 0, 0);
                }
                ir_emit(ir, IR_LOCAL_GET, this_tmp, 0, 0);
            } else {
                low_expr(lc, m, a, r, ir, ctx, e.c);
                ir_emit(ir, IR_UNDEF, 0, 0, 0);
            }
            // Build cooked strings array (arg 0).
            ir_emit(ir, IR_NEW_ARR, (e.b + 1) / 2, 0, 0);
            var i: i64 = 0;
            while i < e.b {
                ir_emit(ir, IR_STR, a.ids[e.a + i], 0, 0);
                ir_emit(ir, IR_ARR_PUSH, 0, 0, 0);
                i += 2;
            }
            // Evaluate expression args.
            var argc: i64 = 1;
            var j: i64 = 1;
            while j < e.b {
                low_expr(lc, m, a, r, ir, ctx, a.ids[e.a + j]);
                argc += 1;
                j += 2;
            }
            ir_emit(ir, IR_CALL, argc, 0, 0);
            return;
        }
        // Untagged template literal: concatenate strings and expressions.
        ir_emit(ir, IR_STR, a.ids[e.a], 0, 0);
        var i: i64 = 1;
        while i < e.b {
            low_expr(lc, m, a, r, ir, ctx, a.ids[e.a + i]);
            ir_emit(ir, IR_TO_STR, 0, 0, 0);
            ir_emit(ir, IR_ADD, 0, 0, 0);
            let next_str = a.ids[e.a + i + 1];
            if model_atom_bytes(m, next_str).len > 0 {
                ir_emit(ir, IR_STR, next_str, 0, 0);
                ir_emit(ir, IR_ADD, 0, 0, 0);
            }
            i += 2;
        }
        return;
    }

    if e.kind == EXPR_MEMBER {
        if a.exprs[e.a].kind == EXPR_SUPER {
            if ctx.this_local >= 0 { ir_emit(ir, IR_LOCAL_GET, ctx.this_local, 0, 0); }
            else { ir_emit(ir, IR_THIS, 0, 0, 0); }
            ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
            if !ctx.is_static_method { ir_emit(ir, IR_GET_PROTO, 0, 0, 0); }
        } else {
            low_expr(lc, m, a, r, ir, ctx, e.a);
        }
        if (e.flags & EF_COMPUTED) != 0 {
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
        } else {
            let prop = if (e.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, e.b) } else { e.b };
            ir_emit(ir, IR_PROP_GET, prop, 0, 0);
        }
        return;
    }

    if e.kind == EXPR_CALL {
        let ce = a.exprs[e.a];
        // Direct `eval(...)`: explicitly unsupported in standalone Wasm!
        if ce.kind == EXPR_IDENT && ce.a == ATOM_EVAL && r.expr_binding[e.a] < 0 {
            ir_emit(ir, IR_UNSUPPORTED_EVAL, 0, 0, 0);
            return;
        }
        // Fast path for unshadowed `print(...)` and `console.log(...)`!
        let is_fast_print = ce.kind == EXPR_IDENT && ce.a == ATOM_PRINT && r.expr_binding[e.a] < 0 && !lc.print_shadowed && !low_has_spread_arg(a, e.b, e.c);
        var is_fast_console_log = false;
        if ce.kind == EXPR_MEMBER && (ce.flags & EF_COMPUTED) == 0 && ce.b == ATOM_LOG && !lc.console_shadowed && !low_has_spread_arg(a, e.b, e.c) {
            let obj_e = a.exprs[ce.a];
            if obj_e.kind == EXPR_IDENT && obj_e.a == ATOM_CONSOLE && r.expr_binding[ce.a] < 0 {
                is_fast_console_log = true;
            }
        }
        if is_fast_print || is_fast_console_log {
            if e.c == 1 && a.exprs[a.ids[e.b]].kind == EXPR_STR {
                ir_emit(ir, IR_PRINT_STR_LIT, a.exprs[a.ids[e.b]].a, 0, 0);
                ir_emit(ir, IR_UNDEF, 0, 0, 0);
                return;
            }
            for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
            ir_emit(ir, IR_PRINT_ARGS, e.c, 0, 0);
            return;
        }
        // `super(...)` constructor call.
        if ce.kind == EXPR_SUPER {
            ir_emit(ir, IR_NEW_TARGET, 0, 0, 0);
            ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
            ir_emit(ir, IR_NEW_TARGET, 0, 0, 0);
            if low_has_spread_arg(a, e.b, e.c) {
                low_push_args_array(lc, m, a, r, ir, ctx, e.b, e.c);
                ir_emit(ir, IR_SUPER_CALL_SPREAD, 0, 0, 0);
            } else {
                for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
                ir_emit(ir, IR_SUPER_CALL, e.c, 0, 0);
            }
            if ctx.this_local >= 0 {
                ir_emit(ir, IR_LOCAL_TEE, ctx.this_local, 0, 0);
                // Initialize instance fields of current derived class on `this`.
                if ctx.cur_class_id >= 0 {
                    let cls = a.classes[ctx.cur_class_id];
                    for i in cls.elems_len {
                        let p = a.props[cls.elems_start + i];
                        if p.kind == PROP_FIELD && (p.flags & PF_STATIC) == 0 {
                            ir_emit(ir, IR_LOCAL_GET, ctx.this_local, 0, 0);
                            if (p.flags & PF_COMPUTED) != 0 {
                                low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                                if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                                else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                                ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                                ir_emit(ir, IR_POP, 0, 0, 0);
                            } else {
                                let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, p.key_atom) } else { p.key_atom };
                                if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                                else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                                ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                                ir_emit(ir, IR_POP, 0, 0, 0);
                            }
                        }
                    }
                }
            }
            return;
        }
        // Method call `obj.m(...)` or `super.m(...)`.
        if ce.kind == EXPR_MEMBER {
            let this_tmp = low_alloc_temp(ctx);
            if a.exprs[ce.a].kind == EXPR_SUPER {
                if ctx.this_local >= 0 { ir_emit(ir, IR_LOCAL_GET, ctx.this_local, 0, 0); }
                else { ir_emit(ir, IR_THIS, 0, 0, 0); }
                ir_emit(ir, IR_LOCAL_TEE, this_tmp, 0, 0);
                ir_emit(ir, IR_GET_PROTO, 0, 0, 0);
                if !ctx.is_static_method { ir_emit(ir, IR_GET_PROTO, 0, 0, 0); }
            } else {
                low_expr(lc, m, a, r, ir, ctx, ce.a);
                ir_emit(ir, IR_LOCAL_TEE, this_tmp, 0, 0);
            }
            if (ce.flags & EF_COMPUTED) != 0 {
                low_expr(lc, m, a, r, ir, ctx, ce.b);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
            } else {
                let prop = if (ce.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, ce.b) } else { ce.b };
                ir_emit(ir, IR_PROP_GET, prop, 0, 0);
            }
            ir_emit(ir, IR_LOCAL_GET, this_tmp, 0, 0);
        } else {
            low_expr(lc, m, a, r, ir, ctx, e.a);
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
        }
        if low_has_spread_arg(a, e.b, e.c) {
            low_push_args_array(lc, m, a, r, ir, ctx, e.b, e.c);
            ir_emit(ir, IR_CALL_SPREAD, 0, 0, 0);
        } else {
            for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
            ir_emit(ir, IR_CALL, e.c, 0, 0);
        }
        return;
    }

    if e.kind == EXPR_NEW {
        let ce = a.exprs[e.a];
        if ce.kind == EXPR_IDENT && ce.a == ATOM_FUNCTION && r.expr_binding[e.a] < 0 {
            ir_emit(ir, IR_UNSUPPORTED_EVAL, 0, 0, 0);
            return;
        }
        low_expr(lc, m, a, r, ir, ctx, e.a);
        if low_has_spread_arg(a, e.b, e.c) {
            low_push_args_array(lc, m, a, r, ir, ctx, e.b, e.c);
            ir_emit(ir, IR_NEW_SPREAD, 0, 0, 0);
        } else {
            for i in e.c { low_expr(lc, m, a, r, ir, ctx, a.ids[e.b + i]); }
            ir_emit(ir, IR_NEW, e.c, 0, 0);
        }
        return;
    }

    if e.kind == EXPR_UNARY {
        if e.op == UOP_TYPEOF && e.a >= 0 && a.exprs[e.a].kind == EXPR_IDENT {
            let bid = r.expr_binding[e.a];
            if bid < 0 {
                let atom = a.exprs[e.a].a;
                if atom == ATOM_UNDEFINED { ir_emit(ir, IR_STR, model_intern(m, "undefined"), 0, 0); return; }
                ir_emit(ir, IR_GLOBAL_TYPEOF, atom, 0, 0);
                return;
            }
        }
        if e.op == UOP_DELETE {
            let arg = a.exprs[e.a];
            if arg.kind == EXPR_MEMBER {
                low_expr(lc, m, a, r, ir, ctx, arg.a);
                if (arg.flags & EF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, arg.b);
                    ir_emit(ir, IR_ELEM_DEL, 0, 0, 0);
                } else {
                    ir_emit(ir, IR_PROP_DEL, arg.b, 0, 0);
                }
                return;
            }
            if arg.kind == EXPR_IDENT {
                if r.expr_binding[e.a] < 0 {
                    ir_emit(ir, IR_GLOBAL_DEL, arg.a, 0, 0);
                } else {
                    ir_emit(ir, IR_BOOL, 0, 0, 0);
                }
                return;
            }
            low_expr(lc, m, a, r, ir, ctx, e.a);
            ir_emit(ir, IR_POP, 0, 0, 0);
            ir_emit(ir, IR_BOOL, 1, 0, 0);
            return;
        }
        low_expr(lc, m, a, r, ir, ctx, e.a);
        if e.op == UOP_PLUS { ir_emit(ir, IR_POS, 0, 0, 0); }
        else if e.op == UOP_NEG { ir_emit(ir, IR_NEG, 0, 0, 0); }
        else if e.op == UOP_NOT { ir_emit(ir, IR_NOT, 0, 0, 0); }
        else if e.op == UOP_BITNOT { ir_emit(ir, IR_BITNOT, 0, 0, 0); }
        else if e.op == UOP_TYPEOF { ir_emit(ir, IR_TYPEOF, 0, 0, 0); }
        else if e.op == UOP_VOID { ir_emit(ir, IR_POP, 0, 0, 0); ir_emit(ir, IR_UNDEF, 0, 0, 0); }
        return;
    }

    if e.kind == EXPR_UPDATE {
        let is_prefix = (e.flags & EF_PREFIX) != 0;
        let inc_op = if e.op == 0 { IR_INC_VAL } else { IR_DEC_VAL };
        let tgt = a.exprs[e.a];
        let old_tmp = low_alloc_temp(ctx);
        let new_tmp = low_alloc_temp(ctx);
        if tgt.kind == EXPR_IDENT {
            let bid = r.expr_binding[e.a];
            if bid >= 0 { low_emit_binding_get(ir, r, bid, r.expr_upval[e.a]); }
            else { ir_emit(ir, IR_GLOBAL_GET, tgt.a, 0, 0); }
            ir_emit(ir, IR_TO_NUM, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_TEE, old_tmp, 0, 0);
            ir_emit(ir, inc_op, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_TEE, new_tmp, 0, 0);
            if bid >= 0 { low_emit_binding_set(ir, m, r, bid, r.expr_upval[e.a], false, ctx.is_strict); }
            else { ir_emit(ir, IR_GLOBAL_SET, tgt.a, if ctx.is_strict { 1 } else { 0 }, 0); }
        } else if tgt.kind == EXPR_MEMBER {
            let obj_tmp = low_alloc_temp(ctx);
            low_expr(lc, m, a, r, ir, ctx, tgt.a);
            ir_emit(ir, IR_LOCAL_SET, obj_tmp, 0, 0);
            if (tgt.flags & EF_COMPUTED) != 0 {
                let key_tmp = low_alloc_temp(ctx);
                low_expr(lc, m, a, r, ir, ctx, tgt.b);
                ir_emit(ir, IR_LOCAL_SET, key_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
                ir_emit(ir, IR_TO_NUM, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_TEE, old_tmp, 0, 0);
                ir_emit(ir, inc_op, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_SET, new_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, new_tmp, 0, 0);
                ir_emit(ir, IR_ELEM_SET, 0, if ctx.is_strict { 1 } else { 0 }, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else {
                let prop = if (tgt.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, tgt.b) } else { tgt.b };
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_PROP_GET, prop, 0, 0);
                ir_emit(ir, IR_TO_NUM, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_TEE, old_tmp, 0, 0);
                ir_emit(ir, inc_op, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_SET, new_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, new_tmp, 0, 0);
                ir_emit(ir, IR_PROP_SET, prop, if ctx.is_strict { 1 } else { 0 }, 0);
                ir_emit(ir, IR_POP, 0, 0, 0);
            }
        }
        ir_emit(ir, IR_LOCAL_GET, if is_prefix { new_tmp } else { old_tmp }, 0, 0);
        return;
    }

    if e.kind == EXPR_BINARY {
        low_expr(lc, m, a, r, ir, ctx, e.a);
        low_expr(lc, m, a, r, ir, ctx, e.b);
        ir_emit(ir, low_binop_to_ir(e.op), 0, 0, 0);
        return;
    }

    if e.kind == EXPR_PRIVATE_IN {
        let k = low_private_atom(m, ctx.cur_class_id, e.a);
        ir_emit(ir, IR_STR, k, 0, 0);
        low_expr(lc, m, a, r, ir, ctx, e.b);
        ir_emit(ir, IR_IN, 0, 0, 0);
        return;
    }

    if e.kind == EXPR_LOGICAL {
        let tmp = low_alloc_temp(ctx);
        low_expr(lc, m, a, r, ir, ctx, e.a);
        ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
        if e.op == LOP_AND {
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_IF_VAL, 0, 0, 0);
            ctx.ctrl_depth += 1;
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_ELSE, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        } else if e.op == LOP_OR {
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_IF_VAL, 0, 0, 0);
            ctx.ctrl_depth += 1;
            ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
            ir_emit(ir, IR_ELSE, 0, 0, 0);
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        } else {
            // Nullish coalescing `??`
            ir_emit(ir, IR_IS_NULLISH, 0, 0, 0);
            ir_emit(ir, IR_IF_VAL, 0, 0, 0);
            ctx.ctrl_depth += 1;
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_ELSE, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        }
        return;
    }

    if e.kind == EXPR_COND {
        low_expr(lc, m, a, r, ir, ctx, e.a);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_IF_VAL, 0, 0, 0);
        ctx.ctrl_depth += 1;
        low_expr(lc, m, a, r, ir, ctx, e.b);
        ir_emit(ir, IR_ELSE, 0, 0, 0);
        low_expr(lc, m, a, r, ir, ctx, e.c);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        return;
    }

    if e.kind == EXPR_ASSIGN {
        if (e.flags & EF_PAT_TARGET) != 0 {
            let tmp = low_alloc_temp(ctx);
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
            low_pat_assign(lc, m, a, r, ir, ctx, e.a, false);
            ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
            return;
        }
        let tgt = a.exprs[e.a];
        let is_log = e.op == AOP_AND || e.op == AOP_OR || e.op == AOP_NULLISH;
        if tgt.kind == EXPR_IDENT {
            let bid = r.expr_binding[e.a];
            if e.op == AOP_EQ {
                let tmp = low_alloc_temp(ctx);
                low_expr(lc, m, a, r, ir, ctx, e.b);
                ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
                if bid >= 0 { low_emit_binding_set(ir, m, r, bid, r.expr_upval[e.a], false, ctx.is_strict); }
                else { ir_emit(ir, IR_GLOBAL_SET, tgt.a, if ctx.is_strict { 1 } else { 0 }, 0); }
                ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
                return;
            }
            let tmp = low_alloc_temp(ctx);
            if bid >= 0 { low_emit_binding_get(ir, r, bid, r.expr_upval[e.a]); }
            else { ir_emit(ir, IR_GLOBAL_GET, tgt.a, 0, 0); }
            if is_log {
                ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
                if e.op == AOP_AND { ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                else if e.op == AOP_OR { ir_emit(ir, IR_NOT, 0, 0, 0); ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                else { ir_emit(ir, IR_IS_NULLISH, 0, 0, 0); }
                ir_emit(ir, IR_IF, 0, 0, 0);
                ctx.ctrl_depth += 1;
                low_expr(lc, m, a, r, ir, ctx, e.b);
                ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
                if bid >= 0 { low_emit_binding_set(ir, m, r, bid, r.expr_upval[e.a], false, ctx.is_strict); }
                else { ir_emit(ir, IR_GLOBAL_SET, tgt.a, if ctx.is_strict { 1 } else { 0 }, 0); }
                ir_emit(ir, IR_END, 0, 0, 0);
                ctx.ctrl_depth -= 1;
                ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
                return;
            }
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, low_aop_to_ir(e.op), 0, 0, 0);
            ir_emit(ir, IR_LOCAL_TEE, tmp, 0, 0);
            if bid >= 0 { low_emit_binding_set(ir, m, r, bid, r.expr_upval[e.a], false, ctx.is_strict); }
            else { ir_emit(ir, IR_GLOBAL_SET, tgt.a, if ctx.is_strict { 1 } else { 0 }, 0); }
            ir_emit(ir, IR_LOCAL_GET, tmp, 0, 0);
            return;
        }
        if tgt.kind == EXPR_MEMBER {
            let obj_tmp = low_alloc_temp(ctx);
            low_expr(lc, m, a, r, ir, ctx, tgt.a);
            ir_emit(ir, IR_LOCAL_SET, obj_tmp, 0, 0);
            if (tgt.flags & EF_COMPUTED) != 0 {
                let key_tmp = low_alloc_temp(ctx);
                low_expr(lc, m, a, r, ir, ctx, tgt.b);
                ir_emit(ir, IR_LOCAL_SET, key_tmp, 0, 0);
                if e.op == AOP_EQ {
                    ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                    ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                    low_expr(lc, m, a, r, ir, ctx, e.b);
                    ir_emit(ir, IR_ELEM_SET, 0, if ctx.is_strict { 1 } else { 0 }, 0);
                    return;
                }
                let val_tmp = low_alloc_temp(ctx);
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
                if is_log {
                    ir_emit(ir, IR_LOCAL_TEE, val_tmp, 0, 0);
                    if e.op == AOP_AND { ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                    else if e.op == AOP_OR { ir_emit(ir, IR_NOT, 0, 0, 0); ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                    else { ir_emit(ir, IR_IS_NULLISH, 0, 0, 0); }
                    ir_emit(ir, IR_IF, 0, 0, 0);
                    ctx.ctrl_depth += 1;
                    ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                    ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                    low_expr(lc, m, a, r, ir, ctx, e.b);
                    ir_emit(ir, IR_ELEM_SET, 0, if ctx.is_strict { 1 } else { 0 }, 0);
                    ir_emit(ir, IR_LOCAL_SET, val_tmp, 0, 0);
                    ir_emit(ir, IR_END, 0, 0, 0);
                    ctx.ctrl_depth -= 1;
                    ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
                    return;
                }
                low_expr(lc, m, a, r, ir, ctx, e.b);
                ir_emit(ir, low_aop_to_ir(e.op), 0, 0, 0);
                ir_emit(ir, IR_LOCAL_SET, val_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, key_tmp, 0, 0);
                ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
                ir_emit(ir, IR_ELEM_SET, 0, if ctx.is_strict { 1 } else { 0 }, 0);
                return;
            }
            let prop = if (tgt.flags & EF_PRIVATE) != 0 { low_private_atom(m, ctx.cur_class_id, tgt.b) } else { tgt.b };
            if e.op == AOP_EQ {
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                low_expr(lc, m, a, r, ir, ctx, e.b);
                ir_emit(ir, IR_PROP_SET, prop, if ctx.is_strict { 1 } else { 0 }, 0);
                return;
            }
            let val_tmp = low_alloc_temp(ctx);
            ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
            ir_emit(ir, IR_PROP_GET, prop, 0, 0);
            if is_log {
                ir_emit(ir, IR_LOCAL_TEE, val_tmp, 0, 0);
                if e.op == AOP_AND { ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                else if e.op == AOP_OR { ir_emit(ir, IR_NOT, 0, 0, 0); ir_emit(ir, IR_TO_BOOL, 0, 0, 0); }
                else { ir_emit(ir, IR_IS_NULLISH, 0, 0, 0); }
                ir_emit(ir, IR_IF, 0, 0, 0);
                ctx.ctrl_depth += 1;
                ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
                low_expr(lc, m, a, r, ir, ctx, e.b);
                ir_emit(ir, IR_PROP_SET, prop, if ctx.is_strict { 1 } else { 0 }, 0);
                ir_emit(ir, IR_LOCAL_SET, val_tmp, 0, 0);
                ir_emit(ir, IR_END, 0, 0, 0);
                ctx.ctrl_depth -= 1;
                ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
                return;
            }
            low_expr(lc, m, a, r, ir, ctx, e.b);
            ir_emit(ir, low_aop_to_ir(e.op), 0, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, val_tmp, 0, 0);
            ir_emit(ir, IR_LOCAL_GET, obj_tmp, 0, 0);
            ir_emit(ir, IR_LOCAL_GET, val_tmp, 0, 0);
            ir_emit(ir, IR_PROP_SET, prop, if ctx.is_strict { 1 } else { 0 }, 0);
            return;
        }
    }

    if e.kind == EXPR_SEQ {
        for i in e.b {
            low_expr(lc, m, a, r, ir, ctx, a.ids[e.a + i]);
            if i + 1 < e.b { ir_emit(ir, IR_POP, 0, 0, 0); }
        }
        return;
    }

    if e.kind == EXPR_AWAIT {
        low_expr(lc, m, a, r, ir, ctx, e.a);
        ir_emit(ir, IR_AWAIT, 0, 0, 0);
        return;
    }

    ir_emit(ir, IR_UNDEF, 0, 0, 0);
}

// Collect captured `let` binding slots inside a pattern (for per-iteration `for (let)` cell cloning).
recursive fn low_collect_captured_pat(lc: Lowerer&, a: const Ast&, r: const Res&, pid: i64) {
    if pid < 0 { return; }
    let p = a.pats[pid];
    if p.kind == PAT_IDENT {
        let bid = r.pat_binding[pid];
        if bid >= 0 && r.bindings[bid].captured {
            lc.for_let_slots.push(r.bindings[bid].slot);
        }
    } else if p.kind == PAT_ASSIGN || p.kind == PAT_REST {
        low_collect_captured_pat(lc, a, r, p.a);
    } else if p.kind == PAT_ARRAY {
        for i in p.b { low_collect_captured_pat(lc, a, r, a.ids[p.a + i]); }
    } else if p.kind == PAT_OBJECT {
        for i in p.b { low_collect_captured_pat(lc, a, r, a.pat_props[p.a + i].pat); }
    }
}

recursive fn low_stmt(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, sid: i64) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    let my_label = lc.pending_label;
    lc.pending_label = -1;

    if s.kind == STMT_EMPTY || s.kind == STMT_DEBUGGER || s.kind == STMT_IMPORT || s.kind == STMT_EXPORT_NAMED {
        return;
    }
    if s.kind == STMT_FUNC {
        // Function declarations were hoisted at top of function/script scope!
        return;
    }
    if s.kind == STMT_LABEL {
        // If body is a loop or switch, attach label directly to it; otherwise wrap in a breakable block.
        let bk = if s.b >= 0 { a.stmts[s.b].kind } else { 0 };
        if bk == STMT_WHILE || bk == STMT_DO_WHILE || bk == STMT_FOR || bk == STMT_FOR_IN || bk == STMT_FOR_OF || bk == STMT_SWITCH {
            lc.pending_label = s.a;
            low_stmt(lc, m, a, r, ir, ctx, s.b);
        } else {
            ir_emit(ir, IR_BLOCK, 0, 0, 0);
            ctx.ctrl_depth += 1;
            let cmark = lc.ctrls.len;
            lc.ctrls.push(CtrlTarget { label_atom: s.a, break_depth: ctx.ctrl_depth, cont_depth: -1, is_loop: false });
            low_stmt(lc, m, a, r, ir, ctx, s.b);
            lc.ctrls.resize(cmark, CtrlTarget {});
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        }
        return;
    }
    if s.kind == STMT_BLOCK {
        for i in s.b { low_stmt(lc, m, a, r, ir, ctx, a.ids[s.a + i]); }
        return;
    }
    if s.kind == STMT_EXPR {
        low_expr(lc, m, a, r, ir, ctx, s.a);
        ir_emit(ir, IR_POP, 0, 0, 0);
        return;
    }
    if s.kind == STMT_VAR {
        let is_var = s.flags == VK_VAR;
        for j in s.b {
            let d = a.var_decls[s.a + j];
            if d.init >= 0 {
                low_expr(lc, m, a, r, ir, ctx, d.init);
                low_pat_assign(lc, m, a, r, ir, ctx, d.pat, true);
            } else if !is_var {
                ir_emit(ir, IR_UNDEF, 0, 0, 0);
                low_pat_assign(lc, m, a, r, ir, ctx, d.pat, true);
            }
        }
        return;
    }
    if s.kind == STMT_CLASS {
        low_class_expr(lc, m, a, r, ir, ctx, s.a);
        let bid = r.class_name_binding[s.a];
        if bid >= 0 {
            low_emit_binding_set(ir, m, r, bid, -1, true, true);
        } else {
            ir_emit(ir, IR_POP, 0, 0, 0);
        }
        return;
    }
    if s.kind == STMT_IF {
        low_expr(lc, m, a, r, ir, ctx, s.a);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        low_stmt(lc, m, a, r, ir, ctx, s.b);
        if s.c >= 0 {
            ir_emit(ir, IR_ELSE, 0, 0, 0);
            low_stmt(lc, m, a, r, ir, ctx, s.c);
        }
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        return;
    }
    if s.kind == STMT_WHILE {
        // block $break { loop $cont { if (!test) br $break; body; br $cont } }
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let brk_d = ctx.ctrl_depth;
        ir_emit(ir, IR_LOOP, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let cont_d = ctx.ctrl_depth;
        low_expr(lc, m, a, r, ir, ctx, s.a);
        ir_emit(ir, IR_NOT, 0, 0, 0);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_BR_IF, ctx.ctrl_depth - brk_d, 0, 0);
        let cmark = lc.ctrls.len;
        lc.ctrls.push(CtrlTarget { label_atom: -1, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        if my_label >= 0 {
            lc.ctrls.push(CtrlTarget { label_atom: my_label, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        }
        low_stmt(lc, m, a, r, ir, ctx, s.b);
        lc.ctrls.resize(cmark, CtrlTarget {});
        ir_emit(ir, IR_BR, ctx.ctrl_depth - cont_d, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        return;
    }
    if s.kind == STMT_DO_WHILE {
        // block $break { loop $top { block $cont { body }; if (test) br $top } }
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let brk_d = ctx.ctrl_depth;
        ir_emit(ir, IR_LOOP, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let top_d = ctx.ctrl_depth;
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let cont_d = ctx.ctrl_depth;
        let cmark = lc.ctrls.len;
        lc.ctrls.push(CtrlTarget { label_atom: -1, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        if my_label >= 0 {
            lc.ctrls.push(CtrlTarget { label_atom: my_label, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        }
        low_stmt(lc, m, a, r, ir, ctx, s.a);
        lc.ctrls.resize(cmark, CtrlTarget {});
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        low_expr(lc, m, a, r, ir, ctx, s.b);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_BR_IF, ctx.ctrl_depth - top_d, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        return;
    }
    if s.kind == STMT_FOR {
        let cap_mark = lc.for_let_slots.len;
        if s.a >= 0 {
            if (s.flags & SF_INIT_EXPR) != 0 {
                low_expr(lc, m, a, r, ir, ctx, s.a);
                ir_emit(ir, IR_POP, 0, 0, 0);
            } else {
                let init_s = a.stmts[s.a];
                low_stmt(lc, m, a, r, ir, ctx, s.a);
                if init_s.kind == STMT_VAR && init_s.flags == VK_LET {
                    for j in init_s.b {
                        low_collect_captured_pat(lc, a, r, a.var_decls[init_s.a + j].pat);
                    }
                }
            }
        }
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let brk_d = ctx.ctrl_depth;
        ir_emit(ir, IR_LOOP, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let top_d = ctx.ctrl_depth;
        if s.b >= 0 {
            low_expr(lc, m, a, r, ir, ctx, s.b);
            ir_emit(ir, IR_NOT, 0, 0, 0);
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_BR_IF, ctx.ctrl_depth - brk_d, 0, 0);
        }
        // Per-iteration fresh capture cells for `for (let ...)`.
        var ci = cap_mark;
        while ci < lc.for_let_slots.len {
            let slot = lc.for_let_slots[ci];
            ir_emit(ir, IR_CELL_GET, slot, 0, 0);
            ir_emit(ir, IR_CELL_NEW, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, slot, 0, 0);
            ci += 1;
        }
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let cont_d = ctx.ctrl_depth;
        let cmark = lc.ctrls.len;
        lc.ctrls.push(CtrlTarget { label_atom: -1, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        if my_label >= 0 {
            lc.ctrls.push(CtrlTarget { label_atom: my_label, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        }
        low_stmt(lc, m, a, r, ir, ctx, s.d);
        lc.ctrls.resize(cmark, CtrlTarget {});
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        // Clone cells again before update so closures captured in body keep body's value.
        ci = cap_mark;
        while ci < lc.for_let_slots.len {
            let slot = lc.for_let_slots[ci];
            ir_emit(ir, IR_CELL_GET, slot, 0, 0);
            ir_emit(ir, IR_CELL_NEW, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, slot, 0, 0);
            ci += 1;
        }
        if s.c >= 0 {
            low_expr(lc, m, a, r, ir, ctx, s.c);
            ir_emit(ir, IR_POP, 0, 0, 0);
        }
        ir_emit(ir, IR_BR, ctx.ctrl_depth - top_d, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        lc.for_let_slots.resize(cap_mark, 0);
        return;
    }
    if s.kind == STMT_FOR_IN || s.kind == STMT_FOR_OF {
        let arr_tmp = low_alloc_temp(ctx);
        let idx_tmp = low_alloc_temp(ctx);
        let len_tmp = low_alloc_temp(ctx);
        low_expr(lc, m, a, r, ir, ctx, s.b);
        if s.kind == STMT_FOR_IN {
            ir_emit(ir, IR_KEYS_ARR, 0, 0, 0);
        } else {
            ir_emit(ir, IR_ITER_TO_ARR, 0, 0, 0);
        }
        ir_emit(ir, IR_LOCAL_TEE, arr_tmp, 0, 0);
        ir_emit(ir, IR_PROP_GET, ATOM_LENGTH, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, len_tmp, 0, 0);
        ir_emit_num(ir, 0.0);
        ir_emit(ir, IR_LOCAL_SET, idx_tmp, 0, 0);

        let vk = s.flags & 3;
        let cap_mark = lc.for_let_slots.len;
        if vk == VK_LET || vk == VK_CONST {
            low_collect_captured_pat(lc, a, r, s.a);
        }

        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let brk_d = ctx.ctrl_depth;
        ir_emit(ir, IR_LOOP, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let top_d = ctx.ctrl_depth;
        ir_emit(ir, IR_LOCAL_GET, idx_tmp, 0, 0);
        ir_emit(ir, IR_LOCAL_GET, len_tmp, 0, 0);
        ir_emit(ir, IR_GE, 0, 0, 0);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_BR_IF, ctx.ctrl_depth - brk_d, 0, 0);

        // Fresh capture cells for per-iteration lexical bindings.
        var ci = cap_mark;
        while ci < lc.for_let_slots.len {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
            ir_emit(ir, IR_CELL_NEW, 0, 0, 0);
            ir_emit(ir, IR_LOCAL_SET, lc.for_let_slots[ci], 0, 0);
            ci += 1;
        }

        ir_emit(ir, IR_LOCAL_GET, arr_tmp, 0, 0);
        ir_emit(ir, IR_LOCAL_GET, idx_tmp, 0, 0);
        ir_emit(ir, IR_ELEM_GET, 0, 0, 0);
        low_pat_assign(lc, m, a, r, ir, ctx, s.a, vk != VK_NONE);

        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let cont_d = ctx.ctrl_depth;
        let cmark = lc.ctrls.len;
        lc.ctrls.push(CtrlTarget { label_atom: -1, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        if my_label >= 0 {
            lc.ctrls.push(CtrlTarget { label_atom: my_label, break_depth: brk_d, cont_depth: cont_d, is_loop: true });
        }
        low_stmt(lc, m, a, r, ir, ctx, s.c);
        lc.ctrls.resize(cmark, CtrlTarget {});
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;

        ir_emit(ir, IR_LOCAL_GET, idx_tmp, 0, 0);
        ir_emit(ir, IR_INC_VAL, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, idx_tmp, 0, 0);
        ir_emit(ir, IR_BR, ctx.ctrl_depth - top_d, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        lc.for_let_slots.resize(cap_mark, 0);
        return;
    }
    if s.kind == STMT_SWITCH {
        // Evaluate discriminant, find matching case index (respecting default), then run from matched index with fallthrough!
        let disc_tmp = low_alloc_temp(ctx);
        let match_tmp = low_alloc_temp(ctx);
        low_expr(lc, m, a, r, ir, ctx, s.a);
        ir_emit(ir, IR_LOCAL_SET, disc_tmp, 0, 0);
        var def_idx: i64 = s.c; // default = past end if no default clause
        for i in s.c {
            if a.cases[s.b + i].test_expr < 0 { def_idx = i; }
        }
        ir_emit_num(ir, def_idx as! f64);
        ir_emit(ir, IR_LOCAL_SET, match_tmp, 0, 0);

        // Find first matching case (breaks out of dispatch block on first === match).
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let disp_d = ctx.ctrl_depth;
        for i in s.c {
            let cs = a.cases[s.b + i];
            if cs.test_expr < 0 { continue; }
            ir_emit(ir, IR_LOCAL_GET, disc_tmp, 0, 0);
            low_expr(lc, m, a, r, ir, ctx, cs.test_expr);
            ir_emit(ir, IR_SEQ, 0, 0, 0);
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_IF, 0, 0, 0);
            ctx.ctrl_depth += 1;
            ir_emit_num(ir, i as! f64);
            ir_emit(ir, IR_LOCAL_SET, match_tmp, 0, 0);
            ir_emit(ir, IR_BR, ctx.ctrl_depth - disp_d, 0, 0);
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        }
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;

        // Execute cases starting at match_tmp with natural fallthrough!
        ir_emit(ir, IR_BLOCK, 0, 0, 0);
        ctx.ctrl_depth += 1;
        let brk_d = ctx.ctrl_depth;
        let cmark = lc.ctrls.len;
        lc.ctrls.push(CtrlTarget { label_atom: -1, break_depth: brk_d, cont_depth: -1, is_loop: false });
        if my_label >= 0 {
            lc.ctrls.push(CtrlTarget { label_atom: my_label, break_depth: brk_d, cont_depth: -1, is_loop: false });
        }
        for i in s.c {
            let cs = a.cases[s.b + i];
            ir_emit(ir, IR_LOCAL_GET, match_tmp, 0, 0);
            ir_emit_num(ir, i as! f64);
            ir_emit(ir, IR_LE, 0, 0, 0);
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_IF, 0, 0, 0);
            ctx.ctrl_depth += 1;
            for j in cs.stmts_len {
                low_stmt(lc, m, a, r, ir, ctx, a.ids[cs.stmts_start + j]);
            }
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        }
        lc.ctrls.resize(cmark, CtrlTarget {});
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;
        return;
    }
    if s.kind == STMT_BREAK {
        low_emit_jump(lc, ir, ctx, true, s.a);
        return;
    }
    if s.kind == STMT_CONTINUE {
        low_emit_jump(lc, ir, ctx, false, s.a);
        return;
    }
    if s.kind == STMT_RETURN {
        if s.a >= 0 { low_expr(lc, m, a, r, ir, ctx, s.a); }
        else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
        low_emit_return(lc, ir, ctx);
        return;
    }
    if s.kind == STMT_THROW {
        low_expr(lc, m, a, r, ir, ctx, s.a);
        ir_emit(ir, IR_THROW, 0, 0, 0);
        return;
    }
    if s.kind == STMT_TRY {
        let has_catch = s.c >= 0;
        let has_finally = s.d >= 0;
        if !has_finally {
            // Simple try/catch using direct Wasm try_table!
            let catch_tmp = low_alloc_temp(ctx);
            ir_emit(ir, IR_TRY_BEGIN, catch_tmp, 0, 0);
            ctx.ctrl_depth += 3;
            low_stmt(lc, m, a, r, ir, ctx, s.a);
            ir_emit(ir, IR_TRY_CATCH, 0, 0, 0);
            ctx.ctrl_depth -= 2;
            if s.b >= 0 {
                ir_emit(ir, IR_LOCAL_GET, catch_tmp, 0, 0);
                low_pat_assign(lc, m, a, r, ir, ctx, s.b, true);
            }
            low_stmt(lc, m, a, r, ir, ctx, s.c);
            ir_emit(ir, IR_TRY_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
            return;
        }

        // Full try / [catch] / finally with abrupt completion tracking!
        let fin_kind = low_alloc_temp(ctx);
        let fin_val = low_alloc_temp(ctx);
        let outer_catch = low_alloc_temp(ctx);
        ir_emit_num(ir, 0.0);
        ir_emit(ir, IR_LOCAL_SET, fin_kind, 0, 0);
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, fin_val, 0, 0);

        ir_emit(ir, IR_BLOCK, 0, 0, 0); // $fin_exit: returns/breaks/continues branch here!
        ctx.ctrl_depth += 1;
        let fin_exit_d = ctx.ctrl_depth;
        let fmark = lc.fins.len;
        lc.fins.push(FinallyFrame {
            kind_local: fin_kind,
            val_local: fin_val,
            exit_depth: fin_exit_d,
            ctrl_base: lc.ctrls.len,
        });

        // Outer try catches any throw escaping try (or catch) so finally always runs!
        ir_emit(ir, IR_TRY_BEGIN, outer_catch, 0, 0);
        ctx.ctrl_depth += 3;
        if has_catch {
            let inner_catch = low_alloc_temp(ctx);
            ir_emit(ir, IR_TRY_BEGIN, inner_catch, 0, 0);
            ctx.ctrl_depth += 3;
            low_stmt(lc, m, a, r, ir, ctx, s.a);
            ir_emit(ir, IR_TRY_CATCH, 0, 0, 0);
            ctx.ctrl_depth -= 2;
            if s.b >= 0 {
                ir_emit(ir, IR_LOCAL_GET, inner_catch, 0, 0);
                low_pat_assign(lc, m, a, r, ir, ctx, s.b, true);
            }
            low_stmt(lc, m, a, r, ir, ctx, s.c);
            ir_emit(ir, IR_TRY_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;
        } else {
            low_stmt(lc, m, a, r, ir, ctx, s.a);
        }
        ir_emit(ir, IR_TRY_CATCH, 0, 0, 0);
        ctx.ctrl_depth -= 2;
        ir_emit_num(ir, 2.0);
        ir_emit(ir, IR_LOCAL_SET, fin_kind, 0, 0);
        ir_emit(ir, IR_LOCAL_GET, outer_catch, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, fin_val, 0, 0);
        ir_emit(ir, IR_TRY_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;

        lc.fins.resize(fmark, FinallyFrame {});
        ir_emit(ir, IR_END, 0, 0, 0); // end $fin_exit
        ctx.ctrl_depth -= 1;

        // Run finally body (now outside this finally frame, so return/throw/break inside finally takes precedence!).
        low_stmt(lc, m, a, r, ir, ctx, s.d);

        // Resume any pending abrupt completion!
        // kind == 1 -> return fin_val
        ir_emit(ir, IR_LOCAL_GET, fin_kind, 0, 0);
        ir_emit_num(ir, 1.0);
        ir_emit(ir, IR_SEQ, 0, 0, 0);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        ir_emit(ir, IR_LOCAL_GET, fin_val, 0, 0);
        low_emit_return(lc, ir, ctx);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;

        // kind == 2 -> rethrow fin_val
        ir_emit(ir, IR_LOCAL_GET, fin_kind, 0, 0);
        ir_emit_num(ir, 2.0);
        ir_emit(ir, IR_SEQ, 0, 0, 0);
        ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
        ir_emit(ir, IR_IF, 0, 0, 0);
        ctx.ctrl_depth += 1;
        ir_emit(ir, IR_LOCAL_GET, fin_val, 0, 0);
        ir_emit(ir, IR_THROW, 0, 0, 0);
        ir_emit(ir, IR_END, 0, 0, 0);
        ctx.ctrl_depth -= 1;

        // kind >= 10 -> re-dispatch break/continue to enclosing loop/switch!
        for ti in lc.ctrls.len {
            let brk_code = 10 + ti * 2;
            ir_emit(ir, IR_LOCAL_GET, fin_kind, 0, 0);
            ir_emit_num(ir, brk_code as! f64);
            ir_emit(ir, IR_SEQ, 0, 0, 0);
            ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
            ir_emit(ir, IR_IF, 0, 0, 0);
            ctx.ctrl_depth += 1;
            ir_emit(ir, IR_BR, ctx.ctrl_depth - lc.ctrls[ti].break_depth, 0, 0);
            ir_emit(ir, IR_END, 0, 0, 0);
            ctx.ctrl_depth -= 1;

            if lc.ctrls[ti].cont_depth >= 0 {
                let cnt_code = 10 + ti * 2 + 1;
                ir_emit(ir, IR_LOCAL_GET, fin_kind, 0, 0);
                ir_emit_num(ir, cnt_code as! f64);
                ir_emit(ir, IR_SEQ, 0, 0, 0);
                ir_emit(ir, IR_TO_BOOL, 0, 0, 0);
                ir_emit(ir, IR_IF, 0, 0, 0);
                ctx.ctrl_depth += 1;
                ir_emit(ir, IR_BR, ctx.ctrl_depth - lc.ctrls[ti].cont_depth, 0, 0);
                ir_emit(ir, IR_END, 0, 0, 0);
                ctx.ctrl_depth -= 1;
            }
        }
        return;
    }
    if s.kind == STMT_EXPORT_DEFAULT {
        if (s.flags & SF_EXPORT_STMT) != 0 {
            low_stmt(lc, m, a, r, ir, ctx, s.a);
        } else {
            low_expr(lc, m, a, r, ir, ctx, s.a);
            ir_emit(ir, IR_GLOBAL_SET, model_intern(m, "__dd_handler"), 0, 0);
        }
        return;
    }
    if s.kind == STMT_EXPORT_DECL {
        low_stmt(lc, m, a, r, ir, ctx, s.a);
        return;
    }
}

// Emit hoisted function declarations in statement list.
recursive fn low_hoist_funcs(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, ctx: LowerCtx&, sid: i64) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    if s.kind == STMT_FUNC {
        let fid = s.a + 1;
        lc.pending_funcs.push(fid);
        let bid = r.func_name_binding[s.a];
        if bid >= 0 {
            ir_emit(ir, IR_CLOSURE, fid, 0, 0);
            low_emit_binding_set(ir, m, r, bid, -1, true, ctx.is_strict);
        }
    } else if s.kind == STMT_BLOCK {
        for i in s.b { low_hoist_funcs(lc, m, a, r, ir, ctx, a.ids[s.a + i]); }
    } else if s.kind == STMT_IF {
        low_hoist_funcs(lc, m, a, r, ir, ctx, s.b);
        if s.c >= 0 { low_hoist_funcs(lc, m, a, r, ir, ctx, s.c); }
    } else if s.kind == STMT_EXPORT_DECL {
        low_hoist_funcs(lc, m, a, r, ir, ctx, s.a);
    } else if s.kind == STMT_EXPORT_DEFAULT && (s.flags & SF_EXPORT_STMT) != 0 {
        low_hoist_funcs(lc, m, a, r, ir, ctx, s.a);
    }
}

fn low_init_func_bindings(ir: IrModule&, r: const Res&, func_id: i64) {
    for bid in r.bindings.len {
        let b = r.bindings[bid];
        if b.func_id != func_id { continue; }
        if b.is_global {
            ir_emit(ir, IR_GLOBAL_DECL, b.atom, 0, 0);
            continue;
        }
        if b.kind == BK_THIS {
            if b.captured {
                ir_emit(ir, IR_THIS, 0, 0, 0);
                ir_emit(ir, IR_CELL_NEW, 0, 0, 0);
                ir_emit(ir, IR_LOCAL_SET, b.slot, 0, 0);
            }
            continue;
        }
        if b.is_tdz {
            ir_emit(ir, IR_TDZ_VAL, 0, 0, 0);
        } else {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
        }
        if b.captured {
            ir_emit(ir, IR_CELL_NEW, 0, 0, 0);
        }
        ir_emit(ir, IR_LOCAL_SET, b.slot, 0, 0);
    }
}

fn low_compile_func(lc: Lowerer&, m: Model&, a: const Ast&, r: const Res&, ir: IrModule&, fid: i64) {
    if lc.func_lowered[fid] { return; }
    lc.func_lowered[fid] = true;

    let fr = r.funcs[fid];
    let ast_fid = fid - 1;
    let f = a.funcs[ast_fid];
    let ops_start = ir.ops.len;
    let owner_cls = lc.func_owner_class[fid];
    let is_derived_ctor = owner_cls >= 0 && ((f.flags & FN_CONSTRUCTOR) != 0) && lc.class_has_super[owner_cls];

    var ctx = LowerCtx {
        func_id: fid,
        is_strict: fr.is_strict,
        is_async: (f.flags & FN_ASYNC) != 0,
        next_local: fr.local_count,
        ctrl_depth: 0,
        is_static_method: lc.func_is_static[fid],
        cur_class_id: owner_cls,
    };
    if is_derived_ctor {
        ctx.this_local = low_alloc_temp(ctx);
        ir_emit(ir, IR_UNDEF, 0, 0, 0);
        ir_emit(ir, IR_LOCAL_SET, ctx.this_local, 0, 0);
    }

    low_init_func_bindings(ir, r, fid);

    // For named function expression, bind its own name inside itself?
    // Handled via recursive closure or global; if named expr is self-referenced, store callee!
    // Unpack parameters.
    var arity: i64 = 0;
    for i in f.params_len {
        let pid = a.ids[f.params_start + i];
        if pid >= 0 && a.pats[pid].kind == PAT_REST {
            ir_emit(ir, IR_REST_ARR, i, 0, 0);
            low_pat_assign(lc, m, a, r, ir, ctx, a.pats[pid].a, true);
            break;
        }
        if pid >= 0 && a.pats[pid].kind != PAT_ASSIGN && arity == i {
            arity += 1;
        }
        ir_emit(ir, IR_ARG_GET, i, 0, 0);
        low_pat_assign(lc, m, a, r, ir, ctx, pid, true);
    }

    // Initialize instance fields for non-derived class constructors.
    if owner_cls >= 0 && ((f.flags & FN_CONSTRUCTOR) != 0) && !is_derived_ctor {
        let cls = a.classes[owner_cls];
        for i in cls.elems_len {
            let p = a.props[cls.elems_start + i];
            if p.kind == PROP_FIELD && (p.flags & PF_STATIC) == 0 {
                ir_emit(ir, IR_THIS, 0, 0, 0);
                if (p.flags & PF_COMPUTED) != 0 {
                    low_expr(lc, m, a, r, ir, ctx, p.key_expr);
                    if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                    else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                    ir_emit(ir, IR_DEF_ELEM, 0, 0, 0);
                    ir_emit(ir, IR_POP, 0, 0, 0);
                } else {
                    let k = if (p.flags & PF_PRIVATE) != 0 { low_private_atom(m, owner_cls, p.key_atom) } else { p.key_atom };
                    if p.val_expr >= 0 { low_expr(lc, m, a, r, ir, ctx, p.val_expr); }
                    else { ir_emit(ir, IR_UNDEF, 0, 0, 0); }
                    ir_emit(ir, IR_DEF_PROP, k, 0, 0);
                    ir_emit(ir, IR_POP, 0, 0, 0);
                }
            }
        }
    }

    // Async functions run inside rt_async_trampoline (Wasm Stack Switching), which catches JS throws and settles the returned Promise.
    if (f.flags & FN_EXPR_BODY) != 0 {
        low_expr(lc, m, a, r, ir, ctx, f.body_expr);
        ir_emit(ir, IR_RETURN, 0, 0, 0);
    } else if f.body_stmt >= 0 {
        let blk = a.stmts[f.body_stmt];
        if blk.kind == STMT_BLOCK {
            for i in blk.b { low_hoist_funcs(lc, m, a, r, ir, ctx, a.ids[blk.a + i]); }
            for i in blk.b { low_stmt(lc, m, a, r, ir, ctx, a.ids[blk.a + i]); }
        } else {
            low_hoist_funcs(lc, m, a, r, ir, ctx, f.body_stmt);
            low_stmt(lc, m, a, r, ir, ctx, f.body_stmt);
        }
        if is_derived_ctor {
            ir_emit(ir, IR_LOCAL_GET, ctx.this_local, 0, 0);
        } else {
            ir_emit(ir, IR_UNDEF, 0, 0, 0);
        }
        ir_emit(ir, IR_RETURN, 0, 0, 0);
    }

    ir.funcs[fid] = IrFunc {
        id: fid,
        name_atom: f.name_atom,
        arity: arity,
        local_count: ctx.next_local,
        upval_start: fr.upval_start,
        upval_len: fr.upval_len,
        flags: f.flags,
        ops_start: ops_start,
        ops_len: ir.ops.len - ops_start,
        is_strict: fr.is_strict,
    };
}

fn lower_program(m: Model&, a: const Ast&, r: const Res&, ir: IrModule&) {
    var lc = Lowerer {};
    lc.func_lowered.resize(a.funcs.len + 1, false);
    lc.func_owner_class.resize(a.funcs.len + 1, -1);
    lc.func_is_static.resize(a.funcs.len + 1, false);
    lc.class_super_local.resize(a.classes.len, -1);
    lc.class_has_super.resize(a.classes.len, false);

    // Check if `print` or `console` is ever declared or assigned anywhere in the program.
    for b in r.bindings {
        if b.atom == ATOM_PRINT { lc.print_shadowed = true; }
        if b.atom == ATOM_CONSOLE { lc.console_shadowed = true; }
    }
    for e in a.exprs {
        if e.kind == EXPR_ASSIGN && (e.flags & EF_PAT_TARGET) == 0 && e.a >= 0 {
            let lhs = a.exprs[e.a];
            if lhs.kind == EXPR_IDENT {
                if lhs.a == ATOM_PRINT { lc.print_shadowed = true; }
                if lhs.a == ATOM_CONSOLE { lc.console_shadowed = true; }
            } else if lhs.kind == EXPR_MEMBER && lhs.a >= 0 {
                let obj = a.exprs[lhs.a];
                if obj.kind == EXPR_IDENT && obj.a == ATOM_CONSOLE { lc.console_shadowed = true; }
            }
        }
    }

    // Copy flattened upval specs into IrModule.
    for u in r.upvals { ir.upvals.push(u); }

    // Pre-allocate slots for func 0 (top-level) + all AST functions 1..N.
    ir.funcs.resize(a.funcs.len + 1, IrFunc {});

    // Lower top-level script/module as func 0.
    let fr0 = r.funcs[0];
    var ctx0 = LowerCtx {
        func_id: 0,
        is_strict: fr0.is_strict,
        next_local: fr0.local_count,
        ctrl_depth: 0,
    };
    let ops0_start = ir.ops.len;
    low_init_func_bindings(ir, r, 0);
    for i in a.root_len {
        low_hoist_funcs(lc, m, a, r, ir, ctx0, a.ids[a.root_start + i]);
    }
    for i in a.root_len {
        low_stmt(lc, m, a, r, ir, ctx0, a.ids[a.root_start + i]);
    }
    ir_emit(ir, IR_UNDEF, 0, 0, 0);
    ir_emit(ir, IR_RETURN, 0, 0, 0);
    ir.funcs[0] = IrFunc {
        id: 0,
        name_atom: -1,
        arity: 0,
        local_count: ctx0.next_local,
        upval_start: fr0.upval_start,
        upval_len: fr0.upval_len,
        flags: 0,
        ops_start: ops0_start,
        ops_len: ir.ops.len - ops0_start,
        is_strict: fr0.is_strict,
    };
    lc.func_lowered[0] = true;

    // Drain pending functions queue (closures discovered while lowering!).
    var q: i64 = 0;
    while q < lc.pending_funcs.len {
        let fid = lc.pending_funcs[q];
        q += 1;
        if fid > 0 && fid <= a.funcs.len {
            low_compile_func(lc, m, a, r, ir, fid);
        }
    }
}
