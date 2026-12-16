namespace sw;
// ECMAScript static semantics / early error validation pass.
import std;
import scriptw.model;
import scriptw.ast;

struct EeDecl {
    atom: i64 = -1,
    is_lex: bool = false,
    is_const: bool = false,
    is_param: bool = false,
    pos: i64 = 0,
}

struct EeLabel {
    atom: i64 = -1,
    is_loop: bool = false,
}

struct EeCtx {
    strict: bool = false,
    in_func: bool = false,
    loop_depth: i64 = 0,
    switch_depth: i64 = 0,
}

root struct EeChecker {
    decls: EeDecl[>..<] = [],
    labels: EeLabel[>..<] = [],
}

fn ee_is_restricted_strict_ident(atom: i64) -> bool {
    return atom == ATOM_EVAL || atom == ATOM_ARGUMENTS;
}

fn ee_check_scope_decl(ec: EeChecker&, m: Model&, scope_mark: i64, atom: i64, is_lex: bool, is_const: bool, is_param: bool, strict: bool, pos: i64) {
    if strict && ee_is_restricted_strict_ident(atom) {
        model_error(m, DIAG_EARLY, pos, "cannot bind 'eval' or 'arguments' in strict mode");
        return;
    }
    var i = scope_mark;
    while i < ec.decls.len {
        let d = ec.decls[i];
        if d.atom == atom {
            if is_lex || d.is_lex {
                model_error(m, DIAG_EARLY, pos, "duplicate lexical declaration in same scope");
                return;
            }
            if is_param && d.is_param && strict {
                model_error(m, DIAG_EARLY, pos, "duplicate parameter name not allowed in this context");
                return;
            }
        }
        i += 1;
    }
    ec.decls.push(EeDecl { atom: atom, is_lex: is_lex, is_const: is_const, is_param: is_param, pos: pos });
}

recursive fn ee_collect_pat_decls(ec: EeChecker&, m: Model&, a: const Ast&, pid: i64, scope_mark: i64, is_lex: bool, is_const: bool, is_param: bool, strict: bool) {
    if pid < 0 { return; }
    let p = a.pats[pid];
    if p.kind == PAT_IDENT {
        ee_check_scope_decl(ec, m, scope_mark, p.a, is_lex, is_const, is_param, strict, p.pos);
    } else if p.kind == PAT_ASSIGN {
        ee_collect_pat_decls(ec, m, a, p.a, scope_mark, is_lex, is_const, is_param, strict);
    } else if p.kind == PAT_REST {
        ee_collect_pat_decls(ec, m, a, p.a, scope_mark, is_lex, is_const, is_param, strict);
    } else if p.kind == PAT_ARRAY {
        for i in p.b {
            ee_collect_pat_decls(ec, m, a, a.ids[p.a + i], scope_mark, is_lex, is_const, is_param, strict);
        }
    } else if p.kind == PAT_OBJECT {
        for i in p.b {
            ee_collect_pat_decls(ec, m, a, a.pat_props[p.a + i].pat, scope_mark, is_lex, is_const, is_param, strict);
        }
    }
}

fn ee_is_valid_assign_lhs(a: const Ast&, eid: i64) -> bool {
    if eid < 0 { return false; }
    let e = a.exprs[eid];
    return e.kind == EXPR_IDENT || e.kind == EXPR_MEMBER;
}

recursive fn ee_check_pat_exprs(ec: EeChecker&, m: Model&, a: const Ast&, pid: i64, ctx: EeCtx) {
    if pid < 0 { return; }
    let p = a.pats[pid];
    if p.kind == PAT_ASSIGN {
        ee_check_pat_exprs(ec, m, a, p.a, ctx);
        ee_check_expr(ec, m, a, p.b, ctx);
    } else if p.kind == PAT_REST {
        ee_check_pat_exprs(ec, m, a, p.a, ctx);
    } else if p.kind == PAT_ARRAY {
        for i in p.b { ee_check_pat_exprs(ec, m, a, a.ids[p.a + i], ctx); }
    } else if p.kind == PAT_OBJECT {
        for i in p.b {
            let pp = a.pat_props[p.a + i];
            if (pp.flags & PF_COMPUTED) != 0 { ee_check_expr(ec, m, a, pp.key_expr, ctx); }
            ee_check_pat_exprs(ec, m, a, pp.pat, ctx);
        }
    } else if p.kind == PAT_EXPR {
        ee_check_expr(ec, m, a, p.a, ctx);
    }
}

recursive fn ee_check_func(ec: EeChecker&, m: Model&, a: const Ast&, fid: i64, ctx: EeCtx) {
    let f = a.funcs[fid];
    var fctx = EeCtx {
        strict: ctx.strict || ((f.flags & FN_STRICT) != 0),
        in_func: true,
        loop_depth: 0,
        switch_depth: 0,
    };
    var has_non_simple = false;
    for i in f.params_len {
        let pid = a.ids[f.params_start + i];
        if pid >= 0 && a.pats[pid].kind != PAT_IDENT { has_non_simple = true; }
    }
    let param_strict = fctx.strict || ((f.flags & FN_ARROW) != 0) || ((f.flags & FN_METHOD) != 0) || has_non_simple;
    let decl_mark = ec.decls.len;
    let lbl_mark = ec.labels.len;
    for i in f.params_len {
        let pid = a.ids[f.params_start + i];
        ee_collect_pat_decls(ec, m, a, pid, decl_mark, false, false, true, param_strict);
        ee_check_pat_exprs(ec, m, a, pid, fctx);
    }
    if f.body_stmt >= 0 {
        let blk = a.stmts[f.body_stmt];
        if blk.kind == STMT_BLOCK {
            ee_check_stmt_list(ec, m, a, blk.a, blk.b, fctx, decl_mark);
        } else {
            ee_check_stmt(ec, m, a, f.body_stmt, fctx, decl_mark);
        }
    } else if f.body_expr >= 0 {
        ee_check_expr(ec, m, a, f.body_expr, fctx);
    }
    ec.decls.resize(decl_mark, EeDecl {});
    ec.labels.resize(lbl_mark, EeLabel {});
}

recursive fn ee_check_class(ec: EeChecker&, m: Model&, a: const Ast&, cid: i64, ctx: EeCtx) {
    let c = a.classes[cid];
    var cctx = ctx;
    cctx.strict = true;
    if c.super_expr >= 0 { ee_check_expr(ec, m, a, c.super_expr, cctx); }
    var ctor_count: i64 = 0;
    for i in c.elems_len {
        let p = a.props[c.elems_start + i];
        if (p.flags & PF_COMPUTED) != 0 { ee_check_expr(ec, m, a, p.key_expr, cctx); }
        if p.kind == PROP_METHOD || p.kind == PROP_GET || p.kind == PROP_SET {
            if (a.funcs[p.val_expr].flags & FN_CONSTRUCTOR) != 0 {
                ctor_count += 1;
                if ctor_count > 1 {
                    model_error(m, DIAG_EARLY, p.pos, "class may only have one constructor");
                }
            }
            ee_check_func(ec, m, a, p.val_expr, cctx);
        } else if p.kind == PROP_FIELD {
            if p.val_expr >= 0 { ee_check_expr(ec, m, a, p.val_expr, cctx); }
        } else if p.kind == PROP_STATIC_BLOCK {
            let sctx = EeCtx { strict: true, in_func: false, loop_depth: 0, switch_depth: 0 };
            ee_check_stmt(ec, m, a, p.val_expr, sctx, ec.decls.len);
        }
    }
}

recursive fn ee_check_expr(ec: EeChecker&, m: Model&, a: const Ast&, eid: i64, ctx: EeCtx) {
    if eid < 0 { return; }
    let e = a.exprs[eid];
    if e.kind == EXPR_ARRAY || e.kind == EXPR_SEQ {
        for i in e.b { ee_check_expr(ec, m, a, a.ids[e.a + i], ctx); }
    } else if e.kind == EXPR_OBJECT {
        for i in e.b {
            let p = a.props[e.a + i];
            if (p.flags & PF_COMPUTED) != 0 { ee_check_expr(ec, m, a, p.key_expr, ctx); }
            if p.kind == PROP_METHOD || p.kind == PROP_GET || p.kind == PROP_SET {
                ee_check_func(ec, m, a, p.val_expr, ctx);
            } else {
                ee_check_expr(ec, m, a, p.val_expr, ctx);
            }
        }
    } else if e.kind == EXPR_FUNC {
        ee_check_func(ec, m, a, e.a, ctx);
    } else if e.kind == EXPR_CLASS {
        ee_check_class(ec, m, a, e.a, ctx);
    } else if e.kind == EXPR_TEMPLATE {
        if e.c >= 0 { ee_check_expr(ec, m, a, e.c, ctx); }
        var i: i64 = 1;
        while i < e.b {
            ee_check_expr(ec, m, a, a.ids[e.a + i], ctx);
            i += 2;
        }
    } else if e.kind == EXPR_MEMBER {
        ee_check_expr(ec, m, a, e.a, ctx);
        if (e.flags & EF_COMPUTED) != 0 { ee_check_expr(ec, m, a, e.b, ctx); }
    } else if e.kind == EXPR_CALL || e.kind == EXPR_NEW {
        ee_check_expr(ec, m, a, e.a, ctx);
        for i in e.c { ee_check_expr(ec, m, a, a.ids[e.b + i], ctx); }
    } else if e.kind == EXPR_SPREAD || e.kind == EXPR_AWAIT || e.kind == EXPR_YIELD || e.kind == EXPR_CHAIN {
        ee_check_expr(ec, m, a, e.a, ctx);
    } else if e.kind == EXPR_UNARY {
        if e.op == UOP_DELETE && ctx.strict && e.a >= 0 && a.exprs[e.a].kind == EXPR_IDENT {
            model_error(m, DIAG_EARLY, e.pos, "delete of an unqualified identifier in strict mode");
        }
        ee_check_expr(ec, m, a, e.a, ctx);
    } else if e.kind == EXPR_UPDATE {
        if !ee_is_valid_assign_lhs(a, e.a) {
            model_error(m, DIAG_EARLY, e.pos, "invalid left-hand side expression in update operation");
        } else if ctx.strict && a.exprs[e.a].kind == EXPR_IDENT && ee_is_restricted_strict_ident(a.exprs[e.a].a) {
            model_error(m, DIAG_EARLY, e.pos, "cannot assign to 'eval' or 'arguments' in strict mode");
        }
        ee_check_expr(ec, m, a, e.a, ctx);
    } else if e.kind == EXPR_BINARY || e.kind == EXPR_LOGICAL {
        ee_check_expr(ec, m, a, e.a, ctx);
        ee_check_expr(ec, m, a, e.b, ctx);
    } else if e.kind == EXPR_PRIVATE_IN {
        ee_check_expr(ec, m, a, e.b, ctx);
    } else if e.kind == EXPR_COND {
        ee_check_expr(ec, m, a, e.a, ctx);
        ee_check_expr(ec, m, a, e.b, ctx);
        ee_check_expr(ec, m, a, e.c, ctx);
    } else if e.kind == EXPR_ASSIGN {
        if (e.flags & EF_PAT_TARGET) != 0 {
            ee_check_pat_exprs(ec, m, a, e.a, ctx);
        } else {
            if !ee_is_valid_assign_lhs(a, e.a) {
                model_error(m, DIAG_EARLY, e.pos, "invalid left-hand side in assignment");
            } else if ctx.strict && a.exprs[e.a].kind == EXPR_IDENT && ee_is_restricted_strict_ident(a.exprs[e.a].a) {
                model_error(m, DIAG_EARLY, e.pos, "cannot assign to 'eval' or 'arguments' in strict mode");
            }
            ee_check_expr(ec, m, a, e.a, ctx);
        }
        ee_check_expr(ec, m, a, e.b, ctx);
    }
}

recursive fn ee_check_stmt_list(ec: EeChecker&, m: Model&, a: const Ast&, start: i64, count: i64, ctx: EeCtx, scope_mark: i64) {
    // First register block-level declarations for duplicate checking.
    for i in count {
        let sid = a.ids[start + i];
        if sid < 0 { continue; }
        let s = a.stmts[sid];
        if s.kind == STMT_VAR {
            let vk = s.flags;
            let is_lex = vk == VK_LET || vk == VK_CONST;
            let is_const = vk == VK_CONST;
            for j in s.b {
                let d = a.var_decls[s.a + j];
                if is_const && d.init < 0 {
                    model_error(m, DIAG_EARLY, d.pos, "missing initializer in const declaration");
                }
                ee_collect_pat_decls(ec, m, a, d.pat, scope_mark, is_lex, is_const, false, ctx.strict);
            }
        } else if s.kind == STMT_CLASS {
            let c = a.classes[s.a];
            if c.name_atom >= 0 {
                ee_check_scope_decl(ec, m, scope_mark, c.name_atom, true, false, false, ctx.strict, c.pos);
            }
        } else if s.kind == STMT_FUNC {
            let f = a.funcs[s.a];
            if f.name_atom >= 0 {
                ee_check_scope_decl(ec, m, scope_mark, f.name_atom, false, false, false, ctx.strict, f.pos);
            }
        }
    }
    for i in count {
        ee_check_stmt(ec, m, a, a.ids[start + i], ctx, scope_mark);
    }
}

fn ee_is_loop_stmt(a: const Ast&, sid: i64) -> bool {
    if sid < 0 { return false; }
    let k = a.stmts[sid].kind;
    return k == STMT_WHILE || k == STMT_DO_WHILE || k == STMT_FOR || k == STMT_FOR_IN || k == STMT_FOR_OF;
}

// ECMAScript §14: single-statement positions forbid lexical declarations, class declarations,
// async/generator function declarations, and (in strict mode or non-if contexts) function declarations.
recursive fn ee_check_single_stmt(m: Model&, a: const Ast&, sid: i64, strict: bool, allow_sloppy_fn: bool) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    if s.kind == STMT_VAR && (s.flags == VK_LET || s.flags == VK_CONST) {
        model_error(m, DIAG_EARLY, s.pos, "lexical declaration cannot appear in a single-statement context");
    } else if s.kind == STMT_CLASS {
        model_error(m, DIAG_EARLY, s.pos, "class declaration cannot appear in a single-statement context");
    } else if s.kind == STMT_FUNC {
        let f = a.funcs[s.a];
        if (f.flags & (FN_ASYNC | FN_GEN)) != 0 || strict || !allow_sloppy_fn {
            model_error(m, DIAG_EARLY, s.pos, "function declaration cannot appear in this single-statement context");
        }
    } else if s.kind == STMT_LABEL {
        ee_check_single_stmt(m, a, s.b, strict, false);
    }
}

recursive fn ee_check_stmt(ec: EeChecker&, m: Model&, a: const Ast&, sid: i64, ctx: EeCtx, scope_mark: i64) {
    if sid < 0 { return; }
    let s = a.stmts[sid];
    if s.kind == STMT_EMPTY || s.kind == STMT_DEBUGGER || s.kind == STMT_IMPORT || s.kind == STMT_EXPORT_NAMED {
        return;
    }
    if s.kind == STMT_BLOCK {
        let mark = ec.decls.len;
        ee_check_stmt_list(ec, m, a, s.a, s.b, ctx, mark);
        ec.decls.resize(mark, EeDecl {});
    } else if s.kind == STMT_EXPR {
        ee_check_expr(ec, m, a, s.a, ctx);
    } else if s.kind == STMT_VAR {
        for j in s.b {
            let d = a.var_decls[s.a + j];
            ee_check_pat_exprs(ec, m, a, d.pat, ctx);
            if d.init >= 0 { ee_check_expr(ec, m, a, d.init, ctx); }
        }
    } else if s.kind == STMT_IF {
        ee_check_expr(ec, m, a, s.a, ctx);
        ee_check_single_stmt(m, a, s.b, ctx.strict, true);
        ee_check_stmt(ec, m, a, s.b, ctx, scope_mark);
        if s.c >= 0 {
            ee_check_single_stmt(m, a, s.c, ctx.strict, true);
            ee_check_stmt(ec, m, a, s.c, ctx, scope_mark);
        }
    } else if s.kind == STMT_WHILE {
        ee_check_expr(ec, m, a, s.a, ctx);
        ee_check_single_stmt(m, a, s.b, ctx.strict, false);
        var lctx = ctx; lctx.loop_depth += 1;
        ee_check_stmt(ec, m, a, s.b, lctx, scope_mark);
    } else if s.kind == STMT_DO_WHILE {
        ee_check_single_stmt(m, a, s.a, ctx.strict, false);
        var lctx = ctx; lctx.loop_depth += 1;
        ee_check_stmt(ec, m, a, s.a, lctx, scope_mark);
        ee_check_expr(ec, m, a, s.b, ctx);
    } else if s.kind == STMT_FOR {
        let mark = ec.decls.len;
        if s.a >= 0 {
            if (s.flags & SF_INIT_EXPR) != 0 {
                ee_check_expr(ec, m, a, s.a, ctx);
            } else {
                let init_s = a.stmts[s.a];
                if init_s.kind == STMT_VAR {
                    let is_lex = init_s.flags == VK_LET || init_s.flags == VK_CONST;
                    for j in init_s.b {
                        let d = a.var_decls[init_s.a + j];
                        if init_s.flags == VK_CONST && d.init < 0 {
                            model_error(m, DIAG_EARLY, d.pos, "missing initializer in const declaration");
                        }
                        ee_collect_pat_decls(ec, m, a, d.pat, mark, is_lex, init_s.flags == VK_CONST, false, ctx.strict);
                    }
                }
                ee_check_stmt(ec, m, a, s.a, ctx, mark);
            }
        }
        if s.b >= 0 { ee_check_expr(ec, m, a, s.b, ctx); }
        if s.c >= 0 { ee_check_expr(ec, m, a, s.c, ctx); }
        ee_check_single_stmt(m, a, s.d, ctx.strict, false);
        var lctx = ctx; lctx.loop_depth += 1;
        ee_check_stmt(ec, m, a, s.d, lctx, mark);
        ec.decls.resize(mark, EeDecl {});
    } else if s.kind == STMT_FOR_IN || s.kind == STMT_FOR_OF {
        let mark = ec.decls.len;
        let vk = s.flags & 3;
        if vk != VK_NONE {
            ee_collect_pat_decls(ec, m, a, s.a, mark, vk != VK_VAR, vk == VK_CONST, false, ctx.strict);
        }
        ee_check_pat_exprs(ec, m, a, s.a, ctx);
        ee_check_expr(ec, m, a, s.b, ctx);
        ee_check_single_stmt(m, a, s.c, ctx.strict, false);
        var lctx = ctx; lctx.loop_depth += 1;
        ee_check_stmt(ec, m, a, s.c, lctx, mark);
        ec.decls.resize(mark, EeDecl {});
    } else if s.kind == STMT_SWITCH {
        ee_check_expr(ec, m, a, s.a, ctx);
        var sctx = ctx; sctx.switch_depth += 1;
        let mark = ec.decls.len;
        var def_count: i64 = 0;
        for i in s.c {
            let cs = a.cases[s.b + i];
            if cs.test_expr < 0 {
                def_count += 1;
                if def_count > 1 { model_error(m, DIAG_EARLY, cs.pos, "more than one default clause in switch"); }
            } else {
                ee_check_expr(ec, m, a, cs.test_expr, ctx);
            }
            ee_check_stmt_list(ec, m, a, cs.stmts_start, cs.stmts_len, sctx, mark);
        }
        ec.decls.resize(mark, EeDecl {});
    } else if s.kind == STMT_BREAK {
        if s.a >= 0 {
            var found = false;
            var i = ec.labels.len - 1;
            while i >= 0 {
                if ec.labels[i].atom == s.a { found = true; break; }
                i -= 1;
            }
            if !found { model_error(m, DIAG_EARLY, s.pos, "undefined break label"); }
        } else if ctx.loop_depth == 0 && ctx.switch_depth == 0 {
            model_error(m, DIAG_EARLY, s.pos, "illegal break statement");
        }
    } else if s.kind == STMT_CONTINUE {
        if s.a >= 0 {
            var found = false;
            var i = ec.labels.len - 1;
            while i >= 0 {
                if ec.labels[i].atom == s.a {
                    if !ec.labels[i].is_loop {
                        model_error(m, DIAG_EARLY, s.pos, "continue label does not denote an iteration statement");
                    }
                    found = true;
                    break;
                }
                i -= 1;
            }
            if !found { model_error(m, DIAG_EARLY, s.pos, "undefined continue label"); }
        } else if ctx.loop_depth == 0 {
            model_error(m, DIAG_EARLY, s.pos, "illegal continue statement");
        }
    } else if s.kind == STMT_RETURN {
        if !ctx.in_func {
            model_error(m, DIAG_EARLY, s.pos, "illegal return statement outside function");
        }
        if s.a >= 0 { ee_check_expr(ec, m, a, s.a, ctx); }
    } else if s.kind == STMT_THROW {
        ee_check_expr(ec, m, a, s.a, ctx);
    } else if s.kind == STMT_TRY {
        ee_check_stmt(ec, m, a, s.a, ctx, scope_mark);
        if s.c >= 0 {
            let mark = ec.decls.len;
            if s.b >= 0 {
                ee_collect_pat_decls(ec, m, a, s.b, mark, true, false, false, ctx.strict);
                ee_check_pat_exprs(ec, m, a, s.b, ctx);
            }
            ee_check_stmt(ec, m, a, s.c, ctx, mark);
            ec.decls.resize(mark, EeDecl {});
        }
        if s.d >= 0 { ee_check_stmt(ec, m, a, s.d, ctx, scope_mark); }
    } else if s.kind == STMT_LABEL {
        var i = ec.labels.len - 1;
        while i >= 0 {
            if ec.labels[i].atom == s.a {
                model_error(m, DIAG_EARLY, s.pos, "duplicate enclosing label");
                break;
            }
            i -= 1;
        }
        let lmark = ec.labels.len;
        ec.labels.push(EeLabel { atom: s.a, is_loop: ee_is_loop_stmt(a, s.b) });
        ee_check_single_stmt(m, a, s.b, ctx.strict, true);
        ee_check_stmt(ec, m, a, s.b, ctx, scope_mark);
        ec.labels.resize(lmark, EeLabel {});
    } else if s.kind == STMT_FUNC {
        ee_check_func(ec, m, a, s.a, ctx);
    } else if s.kind == STMT_CLASS {
        ee_check_class(ec, m, a, s.a, ctx);
    } else if s.kind == STMT_WITH {
        if ctx.strict {
            model_error(m, DIAG_EARLY, s.pos, "strict mode code may not include a with statement");
        }
        ee_check_expr(ec, m, a, s.a, ctx);
        ee_check_single_stmt(m, a, s.b, ctx.strict, false);
        ee_check_stmt(ec, m, a, s.b, ctx, scope_mark);
    } else if s.kind == STMT_EXPORT_DEFAULT {
        if (s.flags & SF_EXPORT_STMT) != 0 {
            ee_check_stmt(ec, m, a, s.a, ctx, scope_mark);
        } else {
            ee_check_expr(ec, m, a, s.a, ctx);
        }
    } else if s.kind == STMT_EXPORT_DECL {
        ee_check_stmt(ec, m, a, s.a, ctx, scope_mark);
    }
}

fn check_early_errors(m: Model&, a: const Ast&) {
    var ec = EeChecker {};
    let ctx = EeCtx { strict: a.is_strict, in_func: false, loop_depth: 0, switch_depth: 0 };
    ee_check_stmt_list(ec, m, a, a.root_start, a.root_len, ctx, 0);
}
