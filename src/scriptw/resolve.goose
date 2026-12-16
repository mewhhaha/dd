namespace sw;
// Lexical scope analysis, hoisting, and flat-upvalue closure capture resolution.
import std;
import scriptw.model;
import scriptw.ast;

const BK_VAR: i64 = 1;
const BK_LET: i64 = 2;
const BK_CONST: i64 = 3;
const BK_PARAM: i64 = 4;
const BK_FUNC: i64 = 5;
const BK_CLASS: i64 = 6;
const BK_CATCH: i64 = 7;
const BK_THIS: i64 = 8;

struct Binding {
    atom: i64 = -1,
    kind: i64 = 0,
    func_id: i64 = 0,     // 0 = top-level script, 1.. = ast.funcs[fid-1]
    slot: i64 = 0,        // local slot index within owning func
    captured: bool = false,
    is_const: bool = false,
    is_tdz: bool = false,
    is_global: bool = false,
}

struct UpvalueSpec {
    binding_id: i64 = -1,
    from_local: bool = true, // true = parent's local[parent_idx] holds cell ptr; false = parent's upval[parent_idx]
    parent_idx: i64 = 0,
}

struct FuncResolve {
    local_count: i64 = 0,
    upval_start: i64 = 0,
    upval_len: i64 = 0,
    this_binding: i64 = -1,
    uses_arguments: bool = false,
    is_strict: bool = false,
    parent_func: i64 = -1,
}

struct ScopeEntry {
    atom: i64 = -1,
    binding_id: i64 = -1,
    scope_depth: i64 = 0,
    func_id: i64 = 0,
}

root struct Res {
    bindings: Binding[>..] = [],
    funcs: FuncResolve[>..] = [],
    upvals: UpvalueSpec[>..] = [],
    // Map from AST node index to resolved binding ID (-1 = global / unresolved).
    expr_binding: i64[>..] = [],
    // For EXPR_IDENT inside a closure referencing an upvalue, stores upvalue index (-1 if local/global).
    expr_upval: i64[>..] = [],
    pat_binding: i64[>..] = [],
    pat_upval: i64[>..] = [],
    func_name_binding: i64[>..] = [], // binding for STMT_FUNC / named EXPR_FUNC
    class_name_binding: i64[>..] = [],
    // Resolver stack state.
    env_stack: ScopeEntry[>..<] = [],
    // Per-function upvalue workspace (upval_func_ids[i], upval_specs[i]) flattened at end.
    uv_func: i64[>..] = [],
    uv_spec: UpvalueSpec[>..] = [],
}

fn res_add_binding(r: Res&, atom: i64, kind: i64, func_id: i64, is_const: bool, is_tdz: bool, is_global: bool) -> i64 {
    let slot = r.funcs[func_id].local_count;
    if !is_global {
        r.funcs[func_id].local_count += 1;
    }
    let bid = r.bindings.len;
    r.bindings.push(Binding {
        atom: atom,
        kind: kind,
        func_id: func_id,
        slot: slot,
        captured: false,
        is_const: is_const,
        is_tdz: is_tdz,
        is_global: is_global,
    });
    return bid;
}

fn res_push_scope_binding(r: Res&, atom: i64, bid: i64, depth: i64, func_id: i64) {
    r.env_stack.push(ScopeEntry { atom: atom, binding_id: bid, scope_depth: depth, func_id: func_id });
}

fn res_lookup_in_scope(r: const Res&, atom: i64, min_depth: i64, func_id: i64) -> i64 {
    var i = r.env_stack.len - 1;
    while i >= 0 {
        let e = r.env_stack[i];
        if e.func_id != func_id || e.scope_depth < min_depth { break; }
        if e.atom == atom { return e.binding_id; }
        i -= 1;
    }
    return -1;
}

fn res_lookup_any(r: const Res&, atom: i64) -> i64 {
    var i = r.env_stack.len - 1;
    while i >= 0 {
        if r.env_stack[i].atom == atom { return r.env_stack[i].binding_id; }
        i -= 1;
    }
    return -1;
}

// Ensure `func_id` captures `bid` through every intervening parent function, returning upvalue index in `func_id`.
recursive fn res_ensure_upval(r: Res&, func_id: i64, bid: i64) -> i64 {
    let owner = r.bindings[bid].func_id;
    if owner == func_id { return -1; }
    r.bindings[bid].captured = true;
    // Check if already captured in func_id.
    var existing_idx: i64 = 0;
    for i in r.uv_func.len {
        if r.uv_func[i] == func_id {
            if r.uv_spec[i].binding_id == bid { return existing_idx; }
            existing_idx += 1;
        }
    }
    let parent = r.funcs[func_id].parent_func;
    var from_local = false;
    var parent_idx: i64 = 0;
    if parent == owner {
        from_local = true;
        parent_idx = r.bindings[bid].slot;
    } else {
        from_local = false;
        parent_idx = res_ensure_upval(r, parent, bid);
    }
    r.uv_func.push(func_id);
    r.uv_spec.push(UpvalueSpec { binding_id: bid, from_local: from_local, parent_idx: parent_idx });
    return existing_idx;
}

recursive fn res_bind_pat(r: Res&, a: const Ast&, pid: i64, kind: i64, func_id: i64, depth: i64, is_var_hoist: bool) {
    if pid < 0 { return; }
    let p = a.pats[pid];
    if p.kind == PAT_IDENT {
        if is_var_hoist {
            let existing = res_lookup_in_scope(r, p.a, depth, func_id);
            if existing >= 0 {
                r.pat_binding[pid] = existing;
                return;
            }
        }
        let is_global = func_id == 0 && kind == BK_VAR && !a.is_module;
        let is_const = kind == BK_CONST;
        let is_tdz = kind == BK_LET || kind == BK_CONST || kind == BK_CLASS;
        let bid = res_add_binding(r, p.a, kind, func_id, is_const, is_tdz, is_global);
        res_push_scope_binding(r, p.a, bid, depth, func_id);
        r.pat_binding[pid] = bid;
    } else if p.kind == PAT_ASSIGN {
        res_bind_pat(r, a, p.a, kind, func_id, depth, is_var_hoist);
    } else if p.kind == PAT_REST {
        res_bind_pat(r, a, p.a, kind, func_id, depth, is_var_hoist);
    } else if p.kind == PAT_ARRAY {
        for i in p.b { res_bind_pat(r, a, a.ids[p.a + i], kind, func_id, depth, is_var_hoist); }
    } else if p.kind == PAT_OBJECT {
        for i in p.b { res_bind_pat(r, a, a.pat_props[p.a + i].pat, kind, func_id, depth, is_var_hoist); }
    }
}

// Hoist `var` and `function` declarations within a function/script body.
recursive fn res_hoist_stmt(r: Res&, a: const Ast&, sid: i64, func_id: i64, depth: i64) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    if s.kind == STMT_VAR && s.flags == VK_VAR {
        for j in s.b {
            res_bind_pat(r, a, a.var_decls[s.a + j].pat, BK_VAR, func_id, depth, true);
        }
    } else if s.kind == STMT_FUNC {
        let f = a.funcs[s.a];
        if f.name_atom >= 0 {
            let existing = res_lookup_in_scope(r, f.name_atom, depth, func_id);
            if existing >= 0 {
                r.func_name_binding[s.a] = existing;
            } else {
                let is_global = func_id == 0 && !a.is_module;
                let bid = res_add_binding(r, f.name_atom, BK_FUNC, func_id, false, false, is_global);
                res_push_scope_binding(r, f.name_atom, bid, depth, func_id);
                r.func_name_binding[s.a] = bid;
            }
        }
    } else if s.kind == STMT_BLOCK {
        for i in s.b { res_hoist_stmt(r, a, a.ids[s.a + i], func_id, depth); }
    } else if s.kind == STMT_IF {
        res_hoist_stmt(r, a, s.b, func_id, depth);
        if s.c >= 0 { res_hoist_stmt(r, a, s.c, func_id, depth); }
    } else if s.kind == STMT_WHILE {
        res_hoist_stmt(r, a, s.b, func_id, depth);
    } else if s.kind == STMT_DO_WHILE {
        res_hoist_stmt(r, a, s.a, func_id, depth);
    } else if s.kind == STMT_FOR {
        if s.a >= 0 && (s.flags & SF_INIT_EXPR) == 0 {
            res_hoist_stmt(r, a, s.a, func_id, depth);
        }
        res_hoist_stmt(r, a, s.d, func_id, depth);
    } else if s.kind == STMT_FOR_IN || s.kind == STMT_FOR_OF {
        if (s.flags & 3) == VK_VAR {
            res_bind_pat(r, a, s.a, BK_VAR, func_id, depth, true);
        }
        res_hoist_stmt(r, a, s.c, func_id, depth);
    } else if s.kind == STMT_SWITCH {
        for i in s.c {
            let cs = a.cases[s.b + i];
            for j in cs.stmts_len { res_hoist_stmt(r, a, a.ids[cs.stmts_start + j], func_id, depth); }
        }
    } else if s.kind == STMT_TRY {
        res_hoist_stmt(r, a, s.a, func_id, depth);
        if s.c >= 0 { res_hoist_stmt(r, a, s.c, func_id, depth); }
        if s.d >= 0 { res_hoist_stmt(r, a, s.d, func_id, depth); }
    } else if s.kind == STMT_LABEL {
        res_hoist_stmt(r, a, s.b, func_id, depth);
    } else if s.kind == STMT_EXPORT_DECL {
        res_hoist_stmt(r, a, s.a, func_id, depth);
    } else if s.kind == STMT_EXPORT_DEFAULT && (s.flags & SF_EXPORT_STMT) != 0 {
        res_hoist_stmt(r, a, s.a, func_id, depth);
    }
}

recursive fn res_pat_defaults_and_assign(r: Res&, a: const Ast&, pid: i64, func_id: i64, is_assign: bool) {
    if pid < 0 { return; }
    let p = a.pats[pid];
    if p.kind == PAT_IDENT && is_assign {
        let bid = res_lookup_any(r, p.a);
        r.pat_binding[pid] = bid;
        if bid >= 0 && !r.bindings[bid].is_global && r.bindings[bid].func_id != func_id {
            r.pat_upval[pid] = res_ensure_upval(r, func_id, bid);
        }
    } else if p.kind == PAT_ASSIGN {
        res_pat_defaults_and_assign(r, a, p.a, func_id, is_assign);
        res_expr(r, a, p.b, func_id);
    } else if p.kind == PAT_REST {
        res_pat_defaults_and_assign(r, a, p.a, func_id, is_assign);
    } else if p.kind == PAT_ARRAY {
        for i in p.b { res_pat_defaults_and_assign(r, a, a.ids[p.a + i], func_id, is_assign); }
    } else if p.kind == PAT_OBJECT {
        for i in p.b {
            let pp = a.pat_props[p.a + i];
            if (pp.flags & PF_COMPUTED) != 0 { res_expr(r, a, pp.key_expr, func_id); }
            res_pat_defaults_and_assign(r, a, pp.pat, func_id, is_assign);
        }
    } else if p.kind == PAT_EXPR {
        res_expr(r, a, p.a, func_id);
    }
}

recursive fn res_func(r: Res&, a: const Ast&, ast_fid: i64, parent_func: i64) {
    let fid = ast_fid + 1;
    let f = a.funcs[ast_fid];
    r.funcs[fid].parent_func = parent_func;
    r.funcs[fid].is_strict = r.funcs[parent_func].is_strict || ((f.flags & FN_STRICT) != 0);

    let mark = r.env_stack.len;
    let depth = mark + 1;

    // Named function expression binds its own name inside its body (unless already hoisted as a declaration).
    if (f.flags & FN_EXPR) != 0 && f.name_atom >= 0 && r.func_name_binding[ast_fid] < 0 {
        let nbid = res_add_binding(r, f.name_atom, BK_FUNC, fid, true, false, false);
        res_push_scope_binding(r, f.name_atom, nbid, depth, fid);
        r.func_name_binding[ast_fid] = nbid;
    }

    // Non-arrow functions get a synthetic `this` binding so nested arrows can capture lexical `this`.
    if (f.flags & FN_ARROW) == 0 {
        let tbid = res_add_binding(r, -2, BK_THIS, fid, true, false, false);
        r.funcs[fid].this_binding = tbid;
    }

    // Bind parameters.
    for i in f.params_len {
        let pid = a.ids[f.params_start + i];
        res_bind_pat(r, a, pid, BK_PARAM, fid, depth, false);
        res_pat_defaults_and_assign(r, a, pid, fid, false);
    }

    if f.body_stmt >= 0 {
        let blk = a.stmts[f.body_stmt];
        if blk.kind == STMT_BLOCK {
            for i in blk.b { res_hoist_stmt(r, a, a.ids[blk.a + i], fid, depth); }
            res_stmt_list(r, a, blk.a, blk.b, fid, depth);
        } else {
            res_hoist_stmt(r, a, f.body_stmt, fid, depth);
            res_stmt(r, a, f.body_stmt, fid, depth);
        }
    } else if f.body_expr >= 0 {
        res_expr(r, a, f.body_expr, fid);
    }

    r.env_stack.resize(mark, ScopeEntry {});
}

recursive fn res_class(r: Res&, a: const Ast&, cid: i64, func_id: i64, depth: i64, is_expr: bool) {
    let c = a.classes[cid];
    if c.super_expr >= 0 { res_expr(r, a, c.super_expr, func_id); }
    let mark = r.env_stack.len;
    if is_expr && c.name_atom >= 0 {
        let bid = res_add_binding(r, c.name_atom, BK_CLASS, func_id, true, false, false);
        res_push_scope_binding(r, c.name_atom, bid, depth + 1, func_id);
        r.class_name_binding[cid] = bid;
    }
    for i in c.elems_len {
        let p = a.props[c.elems_start + i];
        if (p.flags & PF_COMPUTED) != 0 { res_expr(r, a, p.key_expr, func_id); }
        if p.kind == PROP_METHOD || p.kind == PROP_GET || p.kind == PROP_SET {
            res_func(r, a, p.val_expr, func_id);
        } else if p.kind == PROP_FIELD && p.val_expr >= 0 {
            res_expr(r, a, p.val_expr, func_id);
        } else if p.kind == PROP_STATIC_BLOCK {
            res_stmt(r, a, p.val_expr, func_id, depth + 1);
        }
    }
    r.env_stack.resize(mark, ScopeEntry {});
}

fn res_capture_lexical_this(r: Res&, a: const Ast&, func_id: i64) -> i64, i64 {
    var cur = func_id;
    while cur > 0 {
        let f = a.funcs[cur - 1];
        if (f.flags & FN_ARROW) == 0 {
            let tbid = r.funcs[cur].this_binding;
            if cur == func_id { return tbid, -1; }
            let uv = res_ensure_upval(r, func_id, tbid);
            return tbid, uv;
        }
        cur = r.funcs[cur].parent_func;
    }
    // Top-level script `this`.
    if func_id == 0 { return -1, -1; }
    let tbid = r.funcs[0].this_binding;
    if tbid >= 0 {
        let uv = res_ensure_upval(r, func_id, tbid);
        return tbid, uv;
    }
    return -1, -1;
}

recursive fn res_expr(r: Res&, a: const Ast&, eid: i64, func_id: i64) {
    if eid < 0 { return; }
    let e = a.exprs[eid];
    if e.kind == EXPR_IDENT {
        let bid = res_lookup_any(r, e.a);
        if bid >= 0 {
            r.expr_binding[eid] = bid;
            if !r.bindings[bid].is_global && r.bindings[bid].func_id != func_id {
                r.expr_upval[eid] = res_ensure_upval(r, func_id, bid);
            }
        } else if e.a == ATOM_ARGUMENTS && func_id > 0 {
            // Find enclosing non-arrow function.
            var cur = func_id;
            while cur > 0 && (a.funcs[cur - 1].flags & FN_ARROW) != 0 {
                cur = r.funcs[cur].parent_func;
            }
            if cur > 0 { r.funcs[cur].uses_arguments = true; }
        }
    } else if e.kind == EXPR_THIS || e.kind == EXPR_SUPER {
        if func_id > 0 && (a.funcs[func_id - 1].flags & FN_ARROW) != 0 {
            let bid, uv = res_capture_lexical_this(r, a, func_id);
            r.expr_binding[eid] = bid;
            r.expr_upval[eid] = uv;
        }
    } else if e.kind == EXPR_ARRAY || e.kind == EXPR_SEQ {
        for i in e.b { res_expr(r, a, a.ids[e.a + i], func_id); }
    } else if e.kind == EXPR_OBJECT {
        for i in e.b {
            let p = a.props[e.a + i];
            if (p.flags & PF_COMPUTED) != 0 { res_expr(r, a, p.key_expr, func_id); }
            if p.kind == PROP_METHOD || p.kind == PROP_GET || p.kind == PROP_SET {
                res_func(r, a, p.val_expr, func_id);
            } else {
                res_expr(r, a, p.val_expr, func_id);
            }
        }
    } else if e.kind == EXPR_FUNC {
        res_func(r, a, e.a, func_id);
    } else if e.kind == EXPR_CLASS {
        res_class(r, a, e.a, func_id, r.env_stack.len, true);
    } else if e.kind == EXPR_TEMPLATE {
        if e.c >= 0 { res_expr(r, a, e.c, func_id); }
        var i: i64 = 1;
        while i < e.b {
            res_expr(r, a, a.ids[e.a + i], func_id);
            i += 2;
        }
    } else if e.kind == EXPR_MEMBER {
        res_expr(r, a, e.a, func_id);
        if (e.flags & EF_COMPUTED) != 0 { res_expr(r, a, e.b, func_id); }
    } else if e.kind == EXPR_CALL || e.kind == EXPR_NEW {
        res_expr(r, a, e.a, func_id);
        for i in e.c { res_expr(r, a, a.ids[e.b + i], func_id); }
    } else if e.kind == EXPR_SPREAD || e.kind == EXPR_UNARY || e.kind == EXPR_UPDATE || e.kind == EXPR_AWAIT || e.kind == EXPR_YIELD || e.kind == EXPR_CHAIN {
        res_expr(r, a, e.a, func_id);
    } else if e.kind == EXPR_BINARY || e.kind == EXPR_LOGICAL {
        res_expr(r, a, e.a, func_id);
        res_expr(r, a, e.b, func_id);
    } else if e.kind == EXPR_PRIVATE_IN {
        res_expr(r, a, e.b, func_id);
    } else if e.kind == EXPR_COND {
        res_expr(r, a, e.a, func_id);
        res_expr(r, a, e.b, func_id);
        res_expr(r, a, e.c, func_id);
    } else if e.kind == EXPR_ASSIGN {
        if (e.flags & EF_PAT_TARGET) != 0 {
            res_pat_defaults_and_assign(r, a, e.a, func_id, true);
        } else {
            res_expr(r, a, e.a, func_id);
        }
        res_expr(r, a, e.b, func_id);
    }
}

recursive fn res_stmt_list(r: Res&, a: const Ast&, start: i64, count: i64, func_id: i64, depth: i64) {
    // Register lexical declarations (`let`/`const`/`class`) in this block first for TDZ visibility.
    for i in count {
        var sid = a.ids[start + i];
        if sid < 0 { continue; }
        if a.stmts[sid].kind == STMT_EXPORT_DECL || (a.stmts[sid].kind == STMT_EXPORT_DEFAULT && (a.stmts[sid].flags & SF_EXPORT_STMT) != 0) {
            sid = a.stmts[sid].a;
            if sid < 0 { continue; }
        }
        let s = a.stmts[sid];
        if s.kind == STMT_VAR && (s.flags == VK_LET || s.flags == VK_CONST) {
            let bk = if s.flags == VK_CONST { BK_CONST } else { BK_LET };
            for j in s.b {
                res_bind_pat(r, a, a.var_decls[s.a + j].pat, bk, func_id, depth, false);
            }
        } else if s.kind == STMT_CLASS {
            let c = a.classes[s.a];
            if c.name_atom >= 0 {
                let bid = res_add_binding(r, c.name_atom, BK_CLASS, func_id, false, true, false);
                res_push_scope_binding(r, c.name_atom, bid, depth, func_id);
                r.class_name_binding[s.a] = bid;
            }
        }
    }
    for i in count {
        res_stmt(r, a, a.ids[start + i], func_id, depth);
    }
}

recursive fn res_stmt(r: Res&, a: const Ast&, sid: i64, func_id: i64, depth: i64) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    if s.kind == STMT_BLOCK {
        let mark = r.env_stack.len;
        res_stmt_list(r, a, s.a, s.b, func_id, mark + 1);
        r.env_stack.resize(mark, ScopeEntry {});
    } else if s.kind == STMT_EXPR || s.kind == STMT_RETURN || s.kind == STMT_THROW {
        if s.a >= 0 { res_expr(r, a, s.a, func_id); }
    } else if s.kind == STMT_VAR {
        for j in s.b {
            let d = a.var_decls[s.a + j];
            res_pat_defaults_and_assign(r, a, d.pat, func_id, false);
            if d.init >= 0 { res_expr(r, a, d.init, func_id); }
        }
    } else if s.kind == STMT_IF {
        res_expr(r, a, s.a, func_id);
        res_stmt(r, a, s.b, func_id, depth);
        if s.c >= 0 { res_stmt(r, a, s.c, func_id, depth); }
    } else if s.kind == STMT_WHILE {
        res_expr(r, a, s.a, func_id);
        res_stmt(r, a, s.b, func_id, depth);
    } else if s.kind == STMT_DO_WHILE {
        res_stmt(r, a, s.a, func_id, depth);
        res_expr(r, a, s.b, func_id);
    } else if s.kind == STMT_FOR {
        let mark = r.env_stack.len;
        let nd = mark + 1;
        if s.a >= 0 {
            if (s.flags & SF_INIT_EXPR) != 0 {
                res_expr(r, a, s.a, func_id);
            } else {
                let init_s = a.stmts[s.a];
                if init_s.kind == STMT_VAR && (init_s.flags == VK_LET || init_s.flags == VK_CONST) {
                    let bk = if init_s.flags == VK_CONST { BK_CONST } else { BK_LET };
                    for j in init_s.b {
                        res_bind_pat(r, a, a.var_decls[init_s.a + j].pat, bk, func_id, nd, false);
                    }
                }
                res_stmt(r, a, s.a, func_id, nd);
            }
        }
        if s.b >= 0 { res_expr(r, a, s.b, func_id); }
        if s.c >= 0 { res_expr(r, a, s.c, func_id); }
        res_stmt(r, a, s.d, func_id, nd);
        r.env_stack.resize(mark, ScopeEntry {});
    } else if s.kind == STMT_FOR_IN || s.kind == STMT_FOR_OF {
        let mark = r.env_stack.len;
        let nd = mark + 1;
        let vk = s.flags & 3;
        if vk == VK_LET || vk == VK_CONST {
            let bk = if vk == VK_CONST { BK_CONST } else { BK_LET };
            res_bind_pat(r, a, s.a, bk, func_id, nd, false);
            res_pat_defaults_and_assign(r, a, s.a, func_id, false);
        } else if vk == VK_VAR {
            res_pat_defaults_and_assign(r, a, s.a, func_id, false);
        } else {
            res_pat_defaults_and_assign(r, a, s.a, func_id, true);
        }
        res_expr(r, a, s.b, func_id);
        res_stmt(r, a, s.c, func_id, nd);
        r.env_stack.resize(mark, ScopeEntry {});
    } else if s.kind == STMT_SWITCH {
        res_expr(r, a, s.a, func_id);
        let mark = r.env_stack.len;
        let nd = mark + 1;
        for i in s.c {
            let cs = a.cases[s.b + i];
            if cs.test_expr >= 0 { res_expr(r, a, cs.test_expr, func_id); }
            res_stmt_list(r, a, cs.stmts_start, cs.stmts_len, func_id, nd);
        }
        r.env_stack.resize(mark, ScopeEntry {});
    } else if s.kind == STMT_TRY {
        res_stmt(r, a, s.a, func_id, depth);
        if s.c >= 0 {
            let mark = r.env_stack.len;
            let nd = mark + 1;
            if s.b >= 0 {
                res_bind_pat(r, a, s.b, BK_CATCH, func_id, nd, false);
                res_pat_defaults_and_assign(r, a, s.b, func_id, false);
            }
            res_stmt(r, a, s.c, func_id, nd);
            r.env_stack.resize(mark, ScopeEntry {});
        }
        if s.d >= 0 { res_stmt(r, a, s.d, func_id, depth); }
    } else if s.kind == STMT_LABEL {
        res_stmt(r, a, s.b, func_id, depth);
    } else if s.kind == STMT_FUNC {
        res_func(r, a, s.a, func_id);
    } else if s.kind == STMT_CLASS {
        res_class(r, a, s.a, func_id, depth, false);
    } else if s.kind == STMT_WITH {
        res_expr(r, a, s.a, func_id);
        res_stmt(r, a, s.b, func_id, depth);
    } else if s.kind == STMT_EXPORT_DEFAULT {
        if (s.flags & SF_EXPORT_STMT) != 0 {
            res_stmt(r, a, s.a, func_id, depth);
        } else {
            res_expr(r, a, s.a, func_id);
        }
    } else if s.kind == STMT_EXPORT_DECL {
        res_stmt(r, a, s.a, func_id, depth);
    }
}

fn resolve_program(a: const Ast&, r: Res&) {
    r.expr_binding.resize(a.exprs.len, -1);
    r.expr_upval.resize(a.exprs.len, -1);
    r.pat_binding.resize(a.pats.len, -1);
    r.pat_upval.resize(a.pats.len, -1);
    r.func_name_binding.resize(a.funcs.len, -1);
    r.class_name_binding.resize(a.classes.len, -1);

    // Func 0 = top-level script/module, Func 1..N = AST functions.
    r.funcs.resize(a.funcs.len + 1, FuncResolve {});
    r.funcs[0].is_strict = a.is_strict;
    r.funcs[0].parent_func = -1;
    let tbid = res_add_binding(r, -2, BK_THIS, 0, true, false, false);
    r.funcs[0].this_binding = tbid;

    for i in a.root_len {
        res_hoist_stmt(r, a, a.ids[a.root_start + i], 0, 0);
    }
    res_stmt_list(r, a, a.root_start, a.root_len, 0, 0);

    // Flatten per-function upvalue specs into contiguous slices in r.upvals.
    for fid in r.funcs.len {
        let start = r.upvals.len;
        for i in r.uv_func.len {
            if r.uv_func[i] == fid {
                r.upvals.push(r.uv_spec[i]);
            }
        }
        r.funcs[fid].upval_start = start;
        r.funcs[fid].upval_len = r.upvals.len - start;
    }
}
