namespace sw;
// Full recursive-descent and precedence-climbing ECMAScript parser.
import std;
import scriptw.model;
import scriptw.ast;
import scriptw.lexer;

struct LexMark {
    pos: i64 = 0,
    nl_before: bool = false,
    cur: Token = Token {},
    has_peek: bool = false,
    peek_tok: Token = Token {},
}

struct ParserState {
    strict: bool = false,
    in_async: bool = false,
    in_gen: bool = false,
    in_func: bool = false,
    depth: i64 = 0,
}

fn lex_save(l: const Lexer&) -> LexMark {
    return LexMark {
        pos: l.pos,
        nl_before: l.nl_before,
        cur: l.cur,
        has_peek: l.has_peek,
        peek_tok: l.peek_tok,
    };
}

fn lex_restore(l: Lexer&, mk: LexMark) {
    l.pos = mk.pos;
    l.nl_before = mk.nl_before;
    l.cur = mk.cur;
    l.has_peek = mk.has_peek;
    l.peek_tok = mk.peek_tok;
}

fn parse_expect(l: Lexer&, m: Model&, kind: i64, msg: const u8[:]) -> bool {
    if l.cur.kind == kind {
        lex_next(l, m);
        return true;
    }
    model_error(m, DIAG_SYNTAX, l.cur.start, msg);
    return false;
}

fn parse_semi(l: Lexer&, m: Model&) {
    if l.cur.kind == TK_SEMI {
        lex_next(l, m);
        return;
    }
    if l.cur.kind == TK_RBRACE || l.cur.kind == TK_EOF || l.cur.nl_before {
        return;
    }
    model_error(m, DIAG_SYNTAX, l.cur.start, "expected ';'");
}

fn parse_is_ident_like(tok: Token) -> bool {
    return tok.kind == TK_IDENT || tok.kind == TK_KW_LET || tok.kind == TK_KW_YIELD || tok.kind == TK_KW_AWAIT;
}

fn parse_is_prop_name_kw(kind: i64) -> bool {
    return kind >= 20 && kind <= 57;
}

fn parse_ident_atom(l: Lexer&, m: Model&, st: ParserState) -> i64 {
    let tok = l.cur;
    if tok.kind == TK_IDENT {
        lex_next(l, m);
        return tok.atom;
    }
    if tok.kind == TK_KW_LET && !st.strict {
        lex_next(l, m);
        return model_intern(m, "let");
    }
    if tok.kind == TK_KW_YIELD && !st.in_gen && !st.strict {
        lex_next(l, m);
        return model_intern(m, "yield");
    }
    if tok.kind == TK_KW_AWAIT && !st.in_async {
        lex_next(l, m);
        return model_intern(m, "await");
    }
    model_error(m, DIAG_SYNTAX, tok.start, "expected identifier");
    if tok.kind != TK_EOF { lex_next(l, m); }
    return ATOM_EMPTY;
}

fn parse_prop_name_atom(l: Lexer&, m: Model&) -> i64 {
    let tok = l.cur;
    if tok.kind == TK_IDENT || tok.kind == TK_STR {
        lex_next(l, m);
        return tok.atom;
    }
    if tok.kind == TK_PRIVATE {
        lex_next(l, m);
        return tok.atom;
    }
    if parse_is_prop_name_kw(tok.kind) {
        let s = m.src[tok.start..tok.end];
        let atom = model_intern(m, s);
        lex_next(l, m);
        return atom;
    }
    if tok.kind == TK_NUM {
        let s = m.src[tok.start..tok.end];
        let atom = model_intern(m, s);
        lex_next(l, m);
        return atom;
    }
    model_error(m, DIAG_SYNTAX, tok.start, "expected property name");
    if tok.kind != TK_EOF { lex_next(l, m); }
    return ATOM_EMPTY;
}

// Check if current `(` starts an arrow function parameter list `( ... ) =>`.
// Saves/restores parser diagnostics & handles nested template literals and regexes safely.
fn parse_is_paren_arrow(l: Lexer&, m: Model&) -> bool {
    let saved = lex_save(l);
    let saved_err = m.has_error;
    let saved_diags = m.diags.len;
    lex_next(l, m); // skip '('
    var depth: i64 = 1;
    var brace_depth: i64 = 0;
    var tpl_braces: i64[>..] = [];
    var prev_kind: i64 = TK_LPAREN;
    while l.cur.kind != TK_EOF && depth > 0 && !m.has_error {
        let k = l.cur.kind;
        if depth == 1 && brace_depth == 0 && (k == TK_SEMI || k == TK_KW_RETURN || k == TK_KW_IF || k == TK_KW_FOR || k == TK_KW_WHILE || k == TK_KW_FUNCTION || k == TK_KW_CLASS || k == TK_KW_TRY || k == TK_KW_SWITCH) {
            break;
        }
        if k == TK_TPL_HEAD || k == TK_TPL_MID {
            tpl_braces.push(brace_depth);
            brace_depth += 1;
            prev_kind = k;
            lex_next(l, m);
            continue;
        }
        if k == TK_LBRACE {
            brace_depth += 1;
        } else if k == TK_RBRACE {
            if tpl_braces.len > 0 && brace_depth == tpl_braces[tpl_braces.len - 1] + 1 {
                brace_depth -= 1;
                tpl_braces.pop();
                lex_rescan_template_tail(l, m);
                if l.cur.kind == TK_TPL_MID {
                    tpl_braces.push(brace_depth);
                    brace_depth += 1;
                }
                prev_kind = l.cur.kind;
                lex_next(l, m);
                continue;
            }
            if brace_depth > 0 { brace_depth -= 1; }
        } else if k == TK_LPAREN {
            depth += 1;
        } else if k == TK_RPAREN {
            depth -= 1;
        } else if (k == TK_SLASH || k == TK_DIV_ASSIGN) && (
            prev_kind == TK_LPAREN || prev_kind == TK_COMMA || prev_kind == TK_ASSIGN ||
            prev_kind == TK_LBRACK || prev_kind == TK_LBRACE || prev_kind == TK_COLON ||
            prev_kind == TK_QUEST || prev_kind == TK_BANG || prev_kind == TK_AND ||
            prev_kind == TK_OR || prev_kind == TK_SEMI || prev_kind == TK_ARROW ||
            prev_kind == TK_KW_RETURN || prev_kind == TK_KW_THROW || prev_kind == TK_TPL_HEAD || prev_kind == TK_TPL_MID
        ) {
            lex_rescan_regex(l, m);
        }
        prev_kind = l.cur.kind;
        lex_next(l, m);
    }
    let ok = !m.has_error && depth == 0 && l.cur.kind == TK_ARROW && !l.cur.nl_before;
    lex_restore(l, saved);
    m.has_error = saved_err;
    m.diags.resize(saved_diags, Diagnostic {});
    return ok;
}

fn parse_assign_op(kind: i64) -> i64 {
    if kind == TK_ASSIGN { return AOP_EQ; }
    if kind == TK_ADD_ASSIGN { return AOP_ADD; }
    if kind == TK_SUB_ASSIGN { return AOP_SUB; }
    if kind == TK_MUL_ASSIGN { return AOP_MUL; }
    if kind == TK_DIV_ASSIGN { return AOP_DIV; }
    if kind == TK_MOD_ASSIGN { return AOP_MOD; }
    if kind == TK_EXP_ASSIGN { return AOP_EXP; }
    if kind == TK_SHL_ASSIGN { return AOP_SHL; }
    if kind == TK_SAR_ASSIGN { return AOP_SAR; }
    if kind == TK_SHR_ASSIGN { return AOP_SHR; }
    if kind == TK_BAND_ASSIGN { return AOP_BAND; }
    if kind == TK_BOR_ASSIGN { return AOP_BOR; }
    if kind == TK_BXOR_ASSIGN { return AOP_BXOR; }
    if kind == TK_AND_ASSIGN { return AOP_AND; }
    if kind == TK_OR_ASSIGN { return AOP_OR; }
    if kind == TK_NULLISH_ASSIGN { return AOP_NULLISH; }
    return -1;
}

fn parse_bin_prec(kind: i64, no_in: bool) -> i64 {
    if kind == TK_NULLISH { return 1; }
    if kind == TK_OR { return 2; }
    if kind == TK_AND { return 3; }
    if kind == TK_PIPE { return 4; }
    if kind == TK_CARET { return 5; }
    if kind == TK_AMP { return 6; }
    if kind == TK_EQ || kind == TK_NE || kind == TK_SEQ || kind == TK_SNE { return 7; }
    if kind == TK_LT || kind == TK_LE || kind == TK_GT || kind == TK_GE || kind == TK_KW_INSTANCEOF { return 8; }
    if kind == TK_KW_IN && !no_in { return 8; }
    if kind == TK_SHL || kind == TK_SAR || kind == TK_SHR { return 9; }
    if kind == TK_PLUS || kind == TK_MINUS { return 10; }
    if kind == TK_STAR || kind == TK_SLASH || kind == TK_PERCENT { return 11; }
    if kind == TK_STARSTAR { return 12; }
    return 0;
}

fn parse_bin_op(kind: i64) -> i64 {
    if kind == TK_PLUS { return BOP_ADD; }
    if kind == TK_MINUS { return BOP_SUB; }
    if kind == TK_STAR { return BOP_MUL; }
    if kind == TK_SLASH { return BOP_DIV; }
    if kind == TK_PERCENT { return BOP_MOD; }
    if kind == TK_STARSTAR { return BOP_EXP; }
    if kind == TK_SHL { return BOP_SHL; }
    if kind == TK_SAR { return BOP_SAR; }
    if kind == TK_SHR { return BOP_SHR; }
    if kind == TK_AMP { return BOP_BAND; }
    if kind == TK_PIPE { return BOP_BOR; }
    if kind == TK_CARET { return BOP_BXOR; }
    if kind == TK_EQ { return BOP_EQ; }
    if kind == TK_NE { return BOP_NE; }
    if kind == TK_SEQ { return BOP_SEQ; }
    if kind == TK_SNE { return BOP_SNE; }
    if kind == TK_LT { return BOP_LT; }
    if kind == TK_LE { return BOP_LE; }
    if kind == TK_GT { return BOP_GT; }
    if kind == TK_GE { return BOP_GE; }
    if kind == TK_KW_IN { return BOP_IN; }
    if kind == TK_KW_INSTANCEOF { return BOP_INSTANCEOF; }
    return 0;
}

// Convert a parsed expression on the LHS of `=` or `for-in/of` into a PatNode.
recursive fn parse_expr_to_pat(a: Ast&, m: Model&, eid: i64) -> i64 {
    if eid < 0 { return -1; }
    let e = a.exprs[eid];
    if e.kind == EXPR_IDENT {
        return ast_add_pat(a, PatNode { kind: PAT_IDENT, a: e.a, pos: e.pos });
    }
    if e.kind == EXPR_MEMBER {
        return ast_add_pat(a, PatNode { kind: PAT_EXPR, a: eid, pos: e.pos });
    }
    if e.kind == EXPR_ASSIGN && e.op == AOP_EQ {
        let inner = if (e.flags & EF_PAT_TARGET) != 0 { e.a } else { parse_expr_to_pat(a, m, e.a) };
        return ast_add_pat(a, PatNode { kind: PAT_ASSIGN, a: inner, b: e.b, pos: e.pos });
    }
    if e.kind == EXPR_ARRAY {
        let mark = a.id_stack.len;
        for i in e.b {
            let elem = a.ids[e.a + i];
            if elem < 0 {
                a.id_stack.push(-1);
            } else if a.exprs[elem].kind == EXPR_SPREAD {
                let inner = parse_expr_to_pat(a, m, a.exprs[elem].a);
                let rp = ast_add_pat(a, PatNode { kind: PAT_REST, a: inner, pos: a.exprs[elem].pos });
                a.id_stack.push(rp);
            } else {
                a.id_stack.push(parse_expr_to_pat(a, m, elem));
            }
        }
        let s, c = ast_commit_ids(a, mark);
        return ast_add_pat(a, PatNode { kind: PAT_ARRAY, a: s, b: c, pos: e.pos });
    }
    if e.kind == EXPR_OBJECT {
        let mark = a.pat_prop_stack.len;
        for i in e.b {
            let prop = a.props[e.a + i];
            if prop.kind == PROP_SPREAD {
                let inner = parse_expr_to_pat(a, m, prop.val_expr);
                a.pat_prop_stack.push(PatProp { pat: inner, is_rest: true });
            } else {
                let inner = parse_expr_to_pat(a, m, prop.val_expr);
                a.pat_prop_stack.push(PatProp {
                    key_atom: prop.key_atom,
                    key_expr: prop.key_expr,
                    pat: inner,
                    flags: prop.flags,
                    is_rest: false,
                });
            }
        }
        let s, c = ast_commit_pat_props(a, mark);
        return ast_add_pat(a, PatNode { kind: PAT_OBJECT, a: s, b: c, pos: e.pos });
    }
    model_error(m, DIAG_SYNTAX, e.pos, "invalid destructuring assignment target");
    return -1;
}

// Forward-recursive declarations via mutually recursive functions (Goose allows any order for `recursive fn`).
recursive fn parse_pattern(l: Lexer&, m: Model&, a: Ast&, st: ParserState, allow_default: bool) -> i64 {
    if st.depth > 256 {
        model_error(m, DIAG_SYNTAX, l.cur.start, "maximum nesting depth exceeded");
        return -1;
    }
    var nst = st;
    nst.depth += 1;
    let pos = l.cur.start;
    var pat: i64 = -1;
    if l.cur.kind == TK_LBRACK {
        lex_next(l, m);
        let mark = a.id_stack.len;
        while l.cur.kind != TK_RBRACK && l.cur.kind != TK_EOF && !m.has_error {
            if l.cur.kind == TK_COMMA {
                a.id_stack.push(-1);
                lex_next(l, m);
                continue;
            }
            if l.cur.kind == TK_ELLIPSIS {
                let rpos = l.cur.start;
                lex_next(l, m);
                let inner = parse_pattern(l, m, a, nst, false);
                a.id_stack.push(ast_add_pat(a, PatNode { kind: PAT_REST, a: inner, pos: rpos }));
                if l.cur.kind == TK_COMMA {
                    model_error(m, DIAG_SYNTAX, l.cur.start, "rest element may not have a trailing comma");
                }
                break;
            }
            let elem = parse_pattern(l, m, a, nst, true);
            a.id_stack.push(elem);
            if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
        }
        parse_expect(l, m, TK_RBRACK, "expected ']' in array pattern");
        let s, c = ast_commit_ids(a, mark);
        pat = ast_add_pat(a, PatNode { kind: PAT_ARRAY, a: s, b: c, pos: pos });
    } else if l.cur.kind == TK_LBRACE {
        lex_next(l, m);
        let mark = a.pat_prop_stack.len;
        while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
            if l.cur.kind == TK_ELLIPSIS {
                lex_next(l, m);
                let inner = parse_pattern(l, m, a, nst, false);
                a.pat_prop_stack.push(PatProp { pat: inner, is_rest: true });
                if l.cur.kind == TK_COMMA {
                    model_error(m, DIAG_SYNTAX, l.cur.start, "rest property may not have a trailing comma");
                }
                break;
            }
            var key_atom: i64 = -1;
            var key_expr: i64 = -1;
            var flags: i64 = 0;
            let kpos = l.cur.start;
            if l.cur.kind == TK_LBRACK {
                flags |= PF_COMPUTED;
                lex_next(l, m);
                key_expr = parse_assign_expr(l, m, a, nst, false);
                parse_expect(l, m, TK_RBRACK, "expected ']' after computed property name");
            } else {
                key_atom = parse_prop_name_atom(l, m);
            }
            var val_pat: i64 = -1;
            if l.cur.kind == TK_COLON {
                lex_next(l, m);
                val_pat = parse_pattern(l, m, a, nst, true);
            } else {
                flags |= PF_SHORTHAND;
                val_pat = ast_add_pat(a, PatNode { kind: PAT_IDENT, a: key_atom, pos: kpos });
                if l.cur.kind == TK_ASSIGN {
                    lex_next(l, m);
                    let def_e = parse_assign_expr(l, m, a, nst, false);
                    val_pat = ast_add_pat(a, PatNode { kind: PAT_ASSIGN, a: val_pat, b: def_e, pos: kpos });
                }
            }
            a.pat_prop_stack.push(PatProp {
                key_atom: key_atom,
                key_expr: key_expr,
                pat: val_pat,
                flags: flags,
                is_rest: false,
            });
            if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
        }
        parse_expect(l, m, TK_RBRACE, "expected '}' in object pattern");
        let s, c = ast_commit_pat_props(a, mark);
        pat = ast_add_pat(a, PatNode { kind: PAT_OBJECT, a: s, b: c, pos: pos });
    } else {
        let atom = parse_ident_atom(l, m, nst);
        pat = ast_add_pat(a, PatNode { kind: PAT_IDENT, a: atom, pos: pos });
    }
    if allow_default && l.cur.kind == TK_ASSIGN {
        lex_next(l, m);
        let def_e = parse_assign_expr(l, m, a, nst, false);
        pat = ast_add_pat(a, PatNode { kind: PAT_ASSIGN, a: pat, b: def_e, pos: pos });
    }
    return pat;
}

recursive fn parse_param_list(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64, i64 {
    parse_expect(l, m, TK_LPAREN, "expected '(' for parameter list");
    let mark = a.id_stack.len;
    while l.cur.kind != TK_RPAREN && l.cur.kind != TK_EOF && !m.has_error {
        if l.cur.kind == TK_ELLIPSIS {
            let rpos = l.cur.start;
            lex_next(l, m);
            let inner = parse_pattern(l, m, a, st, false);
            a.id_stack.push(ast_add_pat(a, PatNode { kind: PAT_REST, a: inner, pos: rpos }));
            if l.cur.kind == TK_COMMA {
                model_error(m, DIAG_SYNTAX, l.cur.start, "rest parameter must be last");
            }
            break;
        }
        let p = parse_pattern(l, m, a, st, true);
        a.id_stack.push(p);
        if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
    }
    parse_expect(l, m, TK_RPAREN, "expected ')' after parameter list");
    return ast_commit_ids(a, mark);
}

recursive fn parse_func_body(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64, bool {
    let pos = l.cur.start;
    parse_expect(l, m, TK_LBRACE, "expected '{' for function body");
    var body_st = st;
    body_st.in_func = true;
    body_st.depth += 1;
    let mark = a.id_stack.len;
    var saw_directive = true;
    while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
        let s = parse_stmt(l, m, a, body_st);
        if saw_directive && s >= 0 && a.stmts[s].kind == STMT_EXPR {
            let e = a.stmts[s].a;
            if e >= 0 && a.exprs[e].kind == EXPR_STR && (a.exprs[e].flags & EF_PAREN) == 0 {
                if a.exprs[e].a == ATOM_USE_STRICT {
                    body_st.strict = true;
                }
            } else {
                saw_directive = false;
            }
        } else {
            saw_directive = false;
        }
        a.id_stack.push(s);
    }
    parse_expect(l, m, TK_RBRACE, "expected '}' at end of function body");
    let start, count = ast_commit_ids(a, mark);
    let blk = ast_add_stmt(a, StmtNode { kind: STMT_BLOCK, a: start, b: count, pos: pos });
    return blk, body_st.strict;
}

recursive fn parse_function(l: Lexer&, m: Model&, a: Ast&, st: ParserState, is_expr: bool, is_async: bool) -> i64 {
    let pos = l.cur.start;
    parse_expect(l, m, TK_KW_FUNCTION, "expected 'function'");
    var is_gen = false;
    if l.cur.kind == TK_STAR {
        is_gen = true;
        lex_next(l, m);
    }
    var name_atom: i64 = -1;
    if parse_is_ident_like(l.cur) {
        name_atom = parse_ident_atom(l, m, st);
    } else if !is_expr {
        model_error(m, DIAG_SYNTAX, l.cur.start, "function declaration requires a name");
    }
    var fn_st = st;
    fn_st.in_async = is_async;
    fn_st.in_gen = is_gen;
    fn_st.in_func = true;
    let p_start, p_len = parse_param_list(l, m, a, fn_st);
    let body_stmt, body_strict = parse_func_body(l, m, a, fn_st);
    var flags: i64 = 0;
    if is_async { flags |= FN_ASYNC; }
    if is_gen { flags |= FN_GEN; }
    if body_strict { flags |= FN_STRICT; }
    if is_expr { flags |= FN_EXPR; }
    return ast_add_func(a, FuncNode {
        name_atom: name_atom,
        params_start: p_start,
        params_len: p_len,
        body_stmt: body_stmt,
        body_expr: -1,
        flags: flags,
        pos: pos,
    });
}

recursive fn parse_arrow(l: Lexer&, m: Model&, a: Ast&, st: ParserState, is_async: bool, pos: i64) -> i64 {
    var fn_st = st;
    fn_st.in_async = is_async;
    fn_st.in_gen = false;
    fn_st.in_func = true;
    var p_start: i64 = 0;
    var p_len: i64 = 0;
    if l.cur.kind == TK_LPAREN {
        let ps, pl = parse_param_list(l, m, a, fn_st);
        p_start = ps;
        p_len = pl;
    } else {
        let ppos = l.cur.start;
        let atom = parse_ident_atom(l, m, fn_st);
        let mark = a.id_stack.len;
        a.id_stack.push(ast_add_pat(a, PatNode { kind: PAT_IDENT, a: atom, pos: ppos }));
        let ps, pl = ast_commit_ids(a, mark);
        p_start = ps;
        p_len = pl;
    }
    if l.cur.nl_before {
        model_error(m, DIAG_SYNTAX, l.cur.start, "newline not allowed before '=>'");
    }
    parse_expect(l, m, TK_ARROW, "expected '=>'");
    var flags: i64 = FN_ARROW | FN_EXPR;
    if is_async { flags |= FN_ASYNC; }
    if l.cur.kind == TK_LBRACE {
        let body_stmt, body_strict = parse_func_body(l, m, a, fn_st);
        if body_strict { flags |= FN_STRICT; }
        let fid = ast_add_func(a, FuncNode {
            name_atom: -1,
            params_start: p_start,
            params_len: p_len,
            body_stmt: body_stmt,
            body_expr: -1,
            flags: flags,
            pos: pos,
        });
        return ast_add_expr(a, ExprNode { kind: EXPR_FUNC, a: fid, pos: pos });
    }
    if st.strict { flags |= FN_STRICT; }
    flags |= FN_EXPR_BODY;
    let body_expr = parse_assign_expr(l, m, a, fn_st, false);
    let fid = ast_add_func(a, FuncNode {
        name_atom: -1,
        params_start: p_start,
        params_len: p_len,
        body_stmt: -1,
        body_expr: body_expr,
        flags: flags,
        pos: pos,
    });
    return ast_add_expr(a, ExprNode { kind: EXPR_FUNC, a: fid, pos: pos });
}

recursive fn parse_class(l: Lexer&, m: Model&, a: Ast&, st: ParserState, is_expr: bool) -> i64 {
    let pos = l.cur.start;
    parse_expect(l, m, TK_KW_CLASS, "expected 'class'");
    var cst = st;
    cst.strict = true; // Class bodies are always strict.
    cst.depth += 1;
    var name_atom: i64 = -1;
    if l.cur.kind == TK_IDENT {
        name_atom = parse_ident_atom(l, m, cst);
    } else if !is_expr {
        model_error(m, DIAG_SYNTAX, l.cur.start, "class declaration requires a name");
    }
    var super_expr: i64 = -1;
    if l.cur.kind == TK_KW_EXTENDS {
        lex_next(l, m);
        super_expr = parse_lhs_expr(l, m, a, cst);
    }
    parse_expect(l, m, TK_LBRACE, "expected '{' in class body");
    let mark = a.prop_stack.len;
    while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
        if l.cur.kind == TK_SEMI {
            lex_next(l, m);
            continue;
        }
        let epos = l.cur.start;
        var flags: i64 = 0;
        if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_STATIC {
            let pk = lex_peek(l, m);
            if pk.kind == TK_LBRACE {
                lex_next(l, m);
                let blk = parse_block(l, m, a, cst);
                a.prop_stack.push(PropNode { kind: PROP_STATIC_BLOCK, val_expr: blk, flags: PF_STATIC, pos: epos });
                continue;
            }
            if pk.kind != TK_LPAREN && pk.kind != TK_ASSIGN && pk.kind != TK_SEMI && pk.kind != TK_RBRACE {
                flags |= PF_STATIC;
                lex_next(l, m);
            }
        }
        var is_async = false;
        var is_gen = false;
        var prop_kind = PROP_METHOD;
        if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_ASYNC {
            let pk = lex_peek(l, m);
            if !pk.nl_before && pk.kind != TK_LPAREN && pk.kind != TK_ASSIGN && pk.kind != TK_SEMI && pk.kind != TK_RBRACE {
                is_async = true;
                lex_next(l, m);
            }
        }
        if l.cur.kind == TK_STAR {
            is_gen = true;
            lex_next(l, m);
        }
        if !is_async && !is_gen && l.cur.kind == TK_IDENT && (l.cur.atom == ATOM_GET || l.cur.atom == ATOM_SET_KW) {
            let pk = lex_peek(l, m);
            if pk.kind != TK_LPAREN && pk.kind != TK_ASSIGN && pk.kind != TK_SEMI && pk.kind != TK_RBRACE {
                prop_kind = if l.cur.atom == ATOM_GET { PROP_GET } else { PROP_SET };
                lex_next(l, m);
            }
        }
        var key_atom: i64 = -1;
        var key_expr: i64 = -1;
        if l.cur.kind == TK_LBRACK {
            flags |= PF_COMPUTED;
            lex_next(l, m);
            key_expr = parse_assign_expr(l, m, a, cst, false);
            parse_expect(l, m, TK_RBRACK, "expected ']' in computed class member");
        } else {
            if l.cur.kind == TK_PRIVATE { flags |= PF_PRIVATE; }
            key_atom = parse_prop_name_atom(l, m);
        }
        if l.cur.kind == TK_LPAREN {
            var mst = cst;
            mst.in_async = is_async;
            mst.in_gen = is_gen;
            mst.in_func = true;
            let ps, pl = parse_param_list(l, m, a, mst);
            let bstmt, _ = parse_func_body(l, m, a, mst);
            var fflags: i64 = FN_STRICT | FN_METHOD;
            if is_async { fflags |= FN_ASYNC; }
            if is_gen { fflags |= FN_GEN; }
            if (flags & PF_STATIC) == 0 && (flags & PF_COMPUTED) == 0 && key_atom == ATOM_CONSTRUCTOR && prop_kind == PROP_METHOD {
                fflags |= FN_CONSTRUCTOR;
            }
            let fid = ast_add_func(a, FuncNode {
                name_atom: key_atom,
                params_start: ps,
                params_len: pl,
                body_stmt: bstmt,
                body_expr: -1,
                flags: fflags,
                pos: epos,
            });
            a.prop_stack.push(PropNode {
                kind: prop_kind,
                key_atom: key_atom,
                key_expr: key_expr,
                val_expr: fid,
                flags: flags,
                pos: epos,
            });
        } else {
            // Class field.
            var init_e: i64 = -1;
            if l.cur.kind == TK_ASSIGN {
                lex_next(l, m);
                init_e = parse_assign_expr(l, m, a, cst, false);
            }
            parse_semi(l, m);
            a.prop_stack.push(PropNode {
                kind: PROP_FIELD,
                key_atom: key_atom,
                key_expr: key_expr,
                val_expr: init_e,
                flags: flags,
                pos: epos,
            });
        }
    }
    parse_expect(l, m, TK_RBRACE, "expected '}' after class body");
    let es, ec = ast_commit_props(a, mark);
    return ast_add_class(a, ClassNode {
        name_atom: name_atom,
        super_expr: super_expr,
        elems_start: es,
        elems_len: ec,
        pos: pos,
    });
}

recursive fn parse_template(l: Lexer&, m: Model&, a: Ast&, st: ParserState, tag_expr: i64) -> i64 {
    let pos = l.cur.start;
    let mark = a.id_stack.len;
    if l.cur.kind == TK_TPL_NO_SUB {
        a.id_stack.push(l.cur.atom);
        lex_next(l, m);
    } else {
        // TK_TPL_HEAD
        a.id_stack.push(l.cur.atom);
        lex_next(l, m);
        while !m.has_error {
            let sub = parse_expr(l, m, a, st, false);
            a.id_stack.push(sub);
            if l.cur.kind != TK_RBRACE {
                model_error(m, DIAG_SYNTAX, l.cur.start, "expected '}' in template literal");
                break;
            }
            lex_rescan_template_tail(l, m);
            a.id_stack.push(l.cur.atom);
            if l.cur.kind == TK_TPL_TAIL {
                lex_next(l, m);
                break;
            } else if l.cur.kind == TK_TPL_MID {
                lex_next(l, m);
            } else {
                break;
            }
        }
    }
    let s, c = ast_commit_ids(a, mark);
    return ast_add_expr(a, ExprNode { kind: EXPR_TEMPLATE, a: s, b: c, c: tag_expr, pos: pos });
}

recursive fn parse_object_lit(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    lex_next(l, m); // '{'
    let mark = a.prop_stack.len;
    while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
        let ppos = l.cur.start;
        if l.cur.kind == TK_ELLIPSIS {
            lex_next(l, m);
            let sp = parse_assign_expr(l, m, a, st, false);
            a.prop_stack.push(PropNode { kind: PROP_SPREAD, val_expr: sp, pos: ppos });
            if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
            continue;
        }
        var is_async = false;
        var is_gen = false;
        var pkind = PROP_DATA;
        if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_ASYNC {
            let pk = lex_peek(l, m);
            if !pk.nl_before && pk.kind != TK_COLON && pk.kind != TK_COMMA && pk.kind != TK_RBRACE && pk.kind != TK_LPAREN && pk.kind != TK_ASSIGN {
                is_async = true;
                lex_next(l, m);
            }
        }
        if l.cur.kind == TK_STAR {
            is_gen = true;
            lex_next(l, m);
        }
        if !is_async && !is_gen && l.cur.kind == TK_IDENT && (l.cur.atom == ATOM_GET || l.cur.atom == ATOM_SET_KW) {
            let pk = lex_peek(l, m);
            if pk.kind != TK_COLON && pk.kind != TK_COMMA && pk.kind != TK_RBRACE && pk.kind != TK_LPAREN && pk.kind != TK_ASSIGN {
                pkind = if l.cur.atom == ATOM_GET { PROP_GET } else { PROP_SET };
                lex_next(l, m);
            }
        }
        var key_atom: i64 = -1;
        var key_expr: i64 = -1;
        var flags: i64 = 0;
        let ktok = l.cur;
        if l.cur.kind == TK_LBRACK {
            flags |= PF_COMPUTED;
            lex_next(l, m);
            key_expr = parse_assign_expr(l, m, a, st, false);
            parse_expect(l, m, TK_RBRACK, "expected ']' after computed property name");
        } else {
            key_atom = parse_prop_name_atom(l, m);
        }
        if l.cur.kind == TK_LPAREN {
            if pkind == PROP_DATA { pkind = PROP_METHOD; }
            var mst = st;
            mst.in_async = is_async;
            mst.in_gen = is_gen;
            mst.in_func = true;
            let ps, pl = parse_param_list(l, m, a, mst);
            let bstmt, bstrict = parse_func_body(l, m, a, mst);
            var fflags: i64 = FN_METHOD;
            if is_async { fflags |= FN_ASYNC; }
            if is_gen { fflags |= FN_GEN; }
            if bstrict { fflags |= FN_STRICT; }
            let fid = ast_add_func(a, FuncNode {
                name_atom: key_atom,
                params_start: ps,
                params_len: pl,
                body_stmt: bstmt,
                body_expr: -1,
                flags: fflags,
                pos: ppos,
            });
            a.prop_stack.push(PropNode { kind: pkind, key_atom: key_atom, key_expr: key_expr, val_expr: fid, flags: flags, pos: ppos });
        } else if l.cur.kind == TK_COLON {
            lex_next(l, m);
            let val = parse_assign_expr(l, m, a, st, false);
            a.prop_stack.push(PropNode { kind: PROP_DATA, key_atom: key_atom, key_expr: key_expr, val_expr: val, flags: flags, pos: ppos });
        } else if (flags & PF_COMPUTED) == 0 && (ktok.kind == TK_IDENT || ktok.kind == TK_KW_LET || ktok.kind == TK_KW_YIELD || ktok.kind == TK_KW_AWAIT) {
            flags |= PF_SHORTHAND;
            var val = ast_add_expr(a, ExprNode { kind: EXPR_IDENT, a: key_atom, pos: ppos });
            // CoverInitializedName `{ a = 1 } = obj` for destructuring assignment.
            if l.cur.kind == TK_ASSIGN {
                lex_next(l, m);
                let def_e = parse_assign_expr(l, m, a, st, false);
                val = ast_add_expr(a, ExprNode { kind: EXPR_ASSIGN, op: AOP_EQ, a: val, b: def_e, pos: ppos });
            }
            a.prop_stack.push(PropNode { kind: PROP_DATA, key_atom: key_atom, key_expr: -1, val_expr: val, flags: flags, pos: ppos });
        } else {
            model_error(m, DIAG_SYNTAX, l.cur.start, "expected ':' in object literal property");
        }
        if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
    }
    parse_expect(l, m, TK_RBRACE, "expected '}' after object literal");
    let s, c = ast_commit_props(a, mark);
    return ast_add_expr(a, ExprNode { kind: EXPR_OBJECT, a: s, b: c, pos: pos });
}

recursive fn parse_array_lit(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    lex_next(l, m); // '['
    let mark = a.id_stack.len;
    while l.cur.kind != TK_RBRACK && l.cur.kind != TK_EOF && !m.has_error {
        if l.cur.kind == TK_COMMA {
            a.id_stack.push(-1);
            lex_next(l, m);
            continue;
        }
        if l.cur.kind == TK_ELLIPSIS {
            let sp_pos = l.cur.start;
            lex_next(l, m);
            let arg = parse_assign_expr(l, m, a, st, false);
            a.id_stack.push(ast_add_expr(a, ExprNode { kind: EXPR_SPREAD, a: arg, pos: sp_pos }));
        } else {
            a.id_stack.push(parse_assign_expr(l, m, a, st, false));
        }
        if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
    }
    parse_expect(l, m, TK_RBRACK, "expected ']' after array literal");
    let s, c = ast_commit_ids(a, mark);
    return ast_add_expr(a, ExprNode { kind: EXPR_ARRAY, a: s, b: c, pos: pos });
}

recursive fn parse_args(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64, i64 {
    parse_expect(l, m, TK_LPAREN, "expected '(' for arguments");
    let mark = a.id_stack.len;
    while l.cur.kind != TK_RPAREN && l.cur.kind != TK_EOF && !m.has_error {
        if l.cur.kind == TK_ELLIPSIS {
            let sp_pos = l.cur.start;
            lex_next(l, m);
            let arg = parse_assign_expr(l, m, a, st, false);
            a.id_stack.push(ast_add_expr(a, ExprNode { kind: EXPR_SPREAD, a: arg, pos: sp_pos }));
        } else {
            a.id_stack.push(parse_assign_expr(l, m, a, st, false));
        }
        if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
    }
    parse_expect(l, m, TK_RPAREN, "expected ')' after arguments");
    return ast_commit_ids(a, mark);
}

recursive fn parse_primary(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    if st.depth > 256 {
        model_error(m, DIAG_SYNTAX, l.cur.start, "maximum nesting depth exceeded");
        return -1;
    }
    var nst = st;
    nst.depth += 1;
    let tok = l.cur;
    let pos = tok.start;

    if tok.kind == TK_SLASH || tok.kind == TK_DIV_ASSIGN {
        lex_rescan_regex(l, m);
        let rtok = l.cur;
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_REGEX, a: rtok.atom, b: rtok.aux_atom, pos: pos });
    }
    if tok.kind == TK_KW_NULL {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_NULL, pos: pos });
    }
    if tok.kind == TK_KW_TRUE {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_BOOL, a: 1, pos: pos });
    }
    if tok.kind == TK_KW_FALSE {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_BOOL, a: 0, pos: pos });
    }
    if tok.kind == TK_NUM {
        if st.strict && (tok.flags & TF_LEGACY_OCTAL) != 0 {
            model_error(m, DIAG_SYNTAX, pos, "legacy octal literal not allowed in strict mode");
        }
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_NUM, num: tok.num, pos: pos });
    }
    if tok.kind == TK_BIGINT {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_BIGINT, a: tok.atom, pos: pos });
    }
    if tok.kind == TK_STR {
        if st.strict && (tok.flags & TF_LEGACY_OCTAL) != 0 {
            model_error(m, DIAG_SYNTAX, pos, "legacy octal escape not allowed in strict mode");
        }
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_STR, a: tok.atom, pos: pos });
    }
    if tok.kind == TK_TPL_NO_SUB || tok.kind == TK_TPL_HEAD {
        return parse_template(l, m, a, nst, -1);
    }
    if tok.kind == TK_KW_THIS {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_THIS, pos: pos });
    }
    if tok.kind == TK_KW_SUPER {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_SUPER, pos: pos });
    }
    if tok.kind == TK_LBRACK {
        return parse_array_lit(l, m, a, nst);
    }
    if tok.kind == TK_LBRACE {
        return parse_object_lit(l, m, a, nst);
    }
    if tok.kind == TK_KW_FUNCTION {
        let fid = parse_function(l, m, a, nst, true, false);
        return ast_add_expr(a, ExprNode { kind: EXPR_FUNC, a: fid, pos: pos });
    }
    if tok.kind == TK_KW_CLASS {
        let cid = parse_class(l, m, a, nst, true);
        return ast_add_expr(a, ExprNode { kind: EXPR_CLASS, a: cid, pos: pos });
    }
    if tok.kind == TK_LPAREN {
        if parse_is_paren_arrow(l, m) {
            return parse_arrow(l, m, a, nst, false, pos);
        }
        lex_next(l, m);
        let inner = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')'");
        if inner >= 0 { a.exprs[inner].flags |= EF_PAREN; }
        return inner;
    }
    if tok.kind == TK_IDENT && tok.atom == ATOM_ASYNC {
        let pk = lex_peek(l, m);
        if !pk.nl_before && pk.kind == TK_KW_FUNCTION {
            lex_next(l, m);
            let fid = parse_function(l, m, a, nst, true, true);
            return ast_add_expr(a, ExprNode { kind: EXPR_FUNC, a: fid, pos: pos });
        }
        if !pk.nl_before && pk.kind == TK_LPAREN {
            let saved = lex_save(l);
            lex_next(l, m);
            let is_arr = parse_is_paren_arrow(l, m);
            if is_arr {
                return parse_arrow(l, m, a, nst, true, pos);
            }
            lex_restore(l, saved);
        }
        if !pk.nl_before && parse_is_ident_like(pk) {
            let saved = lex_save(l);
            lex_next(l, m);
            let pk2 = lex_peek(l, m);
            if !pk2.nl_before && pk2.kind == TK_ARROW {
                return parse_arrow(l, m, a, nst, true, pos);
            }
            lex_restore(l, saved);
        }
    }
    if parse_is_ident_like(tok) {
        let pk = lex_peek(l, m);
        if !pk.nl_before && pk.kind == TK_ARROW {
            return parse_arrow(l, m, a, nst, false, pos);
        }
        let atom = parse_ident_atom(l, m, nst);
        return ast_add_expr(a, ExprNode { kind: EXPR_IDENT, a: atom, pos: pos });
    }
    if tok.kind == TK_PRIVATE {
        lex_next(l, m);
        if l.cur.kind == TK_KW_IN {
            lex_next(l, m);
            let rhs = parse_unary(l, m, a, nst);
            return ast_add_expr(a, ExprNode { kind: EXPR_PRIVATE_IN, a: tok.atom, b: rhs, pos: pos });
        }
        model_error(m, DIAG_SYNTAX, pos, "unexpected private identifier");
        return -1;
    }

    model_error(m, DIAG_SYNTAX, pos, "unexpected token in expression");
    if tok.kind != TK_EOF { lex_next(l, m); }
    return -1;
}

recursive fn parse_lhs_expr(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    var expr: i64 = -1;
    if l.cur.kind == TK_KW_NEW {
        lex_next(l, m);
        if l.cur.kind == TK_DOT {
            lex_next(l, m);
            if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_TARGET {
                lex_next(l, m);
                expr = ast_add_expr(a, ExprNode { kind: EXPR_NEW_TARGET, pos: pos });
            } else {
                model_error(m, DIAG_SYNTAX, l.cur.start, "expected 'target' after 'new.'");
                expr = -1;
            }
        } else {
            let callee = parse_member_expr(l, m, a, st);
            var arg_s: i64 = 0;
            var arg_c: i64 = 0;
            if l.cur.kind == TK_LPAREN {
                let s, c = parse_args(l, m, a, st);
                arg_s = s;
                arg_c = c;
            }
            expr = ast_add_expr(a, ExprNode { kind: EXPR_NEW, a: callee, b: arg_s, c: arg_c, pos: pos });
        }
    } else {
        expr = parse_primary(l, m, a, st);
    }

    var in_chain = false;
    while !m.has_error {
        let mpos = l.cur.start;
        if l.cur.kind == TK_DOT {
            lex_next(l, m);
            var flags: i64 = 0;
            if l.cur.kind == TK_PRIVATE { flags |= EF_PRIVATE; }
            let prop = parse_prop_name_atom(l, m);
            expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: prop, flags: flags, pos: mpos });
        } else if l.cur.kind == TK_LBRACK {
            lex_next(l, m);
            let key = parse_expr(l, m, a, st, false);
            parse_expect(l, m, TK_RBRACK, "expected ']'");
            expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: key, flags: EF_COMPUTED, pos: mpos });
        } else if l.cur.kind == TK_LPAREN {
            let s, c = parse_args(l, m, a, st);
            expr = ast_add_expr(a, ExprNode { kind: EXPR_CALL, a: expr, b: s, c: c, pos: mpos });
        } else if l.cur.kind == TK_QDOT {
            in_chain = true;
            lex_next(l, m);
            if l.cur.kind == TK_LBRACK {
                lex_next(l, m);
                let key = parse_expr(l, m, a, st, false);
                parse_expect(l, m, TK_RBRACK, "expected ']'");
                expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: key, flags: EF_COMPUTED | EF_OPTIONAL, pos: mpos });
            } else if l.cur.kind == TK_LPAREN {
                let s, c = parse_args(l, m, a, st);
                expr = ast_add_expr(a, ExprNode { kind: EXPR_CALL, a: expr, b: s, c: c, flags: EF_OPTIONAL, pos: mpos });
            } else {
                var flags: i64 = EF_OPTIONAL;
                if l.cur.kind == TK_PRIVATE { flags |= EF_PRIVATE; }
                let prop = parse_prop_name_atom(l, m);
                expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: prop, flags: flags, pos: mpos });
            }
        } else if l.cur.kind == TK_TPL_NO_SUB || l.cur.kind == TK_TPL_HEAD {
            expr = parse_template(l, m, a, st, expr);
        } else {
            break;
        }
    }
    if in_chain {
        expr = ast_add_expr(a, ExprNode { kind: EXPR_CHAIN, a: expr, pos: pos });
    }
    return expr;
}

// MemberExpression (used as callee of `new`, does NOT consume call `()`).
recursive fn parse_member_expr(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    var expr: i64 = -1;
    if l.cur.kind == TK_KW_NEW {
        lex_next(l, m);
        if l.cur.kind == TK_DOT {
            lex_next(l, m);
            if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_TARGET {
                lex_next(l, m);
                expr = ast_add_expr(a, ExprNode { kind: EXPR_NEW_TARGET, pos: pos });
            }
        } else {
            let callee = parse_member_expr(l, m, a, st);
            var arg_s: i64 = 0;
            var arg_c: i64 = 0;
            if l.cur.kind == TK_LPAREN {
                let s, c = parse_args(l, m, a, st);
                arg_s = s;
                arg_c = c;
            }
            expr = ast_add_expr(a, ExprNode { kind: EXPR_NEW, a: callee, b: arg_s, c: arg_c, pos: pos });
        }
    } else {
        expr = parse_primary(l, m, a, st);
    }
    while !m.has_error {
        let mpos = l.cur.start;
        if l.cur.kind == TK_DOT {
            lex_next(l, m);
            var flags: i64 = 0;
            if l.cur.kind == TK_PRIVATE { flags |= EF_PRIVATE; }
            let prop = parse_prop_name_atom(l, m);
            expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: prop, flags: flags, pos: mpos });
        } else if l.cur.kind == TK_LBRACK {
            lex_next(l, m);
            let key = parse_expr(l, m, a, st, false);
            parse_expect(l, m, TK_RBRACK, "expected ']'");
            expr = ast_add_expr(a, ExprNode { kind: EXPR_MEMBER, a: expr, b: key, flags: EF_COMPUTED, pos: mpos });
        } else if l.cur.kind == TK_TPL_NO_SUB || l.cur.kind == TK_TPL_HEAD {
            expr = parse_template(l, m, a, st, expr);
        } else {
            break;
        }
    }
    return expr;
}

recursive fn parse_unary(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let tok = l.cur;
    let pos = tok.start;
    if tok.kind == TK_PLUS { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_PLUS, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_MINUS { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_NEG, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_BANG { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_NOT, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_TILDE { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_BITNOT, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_KW_TYPEOF { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_TYPEOF, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_KW_VOID { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_VOID, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_KW_DELETE { lex_next(l, m); return ast_add_expr(a, ExprNode { kind: EXPR_UNARY, op: UOP_DELETE, a: parse_unary(l, m, a, st), pos: pos }); }
    if tok.kind == TK_KW_AWAIT && (st.in_async || a.is_module) {
        lex_next(l, m);
        return ast_add_expr(a, ExprNode { kind: EXPR_AWAIT, a: parse_unary(l, m, a, st), pos: pos });
    }
    if tok.kind == TK_INC || tok.kind == TK_DEC {
        let op: i64 = if tok.kind == TK_INC { 0 } else { 1 };
        lex_next(l, m);
        let arg = parse_unary(l, m, a, st);
        return ast_add_expr(a, ExprNode { kind: EXPR_UPDATE, op: op, a: arg, flags: EF_PREFIX, pos: pos });
    }
    var expr = parse_lhs_expr(l, m, a, st);
    if !l.cur.nl_before && (l.cur.kind == TK_INC || l.cur.kind == TK_DEC) {
        let upos = l.cur.start;
        let op: i64 = if l.cur.kind == TK_INC { 0 } else { 1 };
        lex_next(l, m);
        expr = ast_add_expr(a, ExprNode { kind: EXPR_UPDATE, op: op, a: expr, flags: 0, pos: upos });
    }
    return expr;
}

recursive fn parse_binary(l: Lexer&, m: Model&, a: Ast&, st: ParserState, min_prec: i64, no_in: bool) -> i64 {
    var left = parse_unary(l, m, a, st);
    while !m.has_error {
        let op_tok = l.cur;
        let prec = parse_bin_prec(op_tok.kind, no_in);
        if prec == 0 || prec < min_prec { break; }
        lex_next(l, m);
        let next_prec = if op_tok.kind == TK_STARSTAR { prec } else { prec + 1 };
        let right = parse_binary(l, m, a, st, next_prec, no_in);
        if op_tok.kind == TK_AND {
            left = ast_add_expr(a, ExprNode { kind: EXPR_LOGICAL, op: LOP_AND, a: left, b: right, pos: op_tok.start });
        } else if op_tok.kind == TK_OR {
            left = ast_add_expr(a, ExprNode { kind: EXPR_LOGICAL, op: LOP_OR, a: left, b: right, pos: op_tok.start });
        } else if op_tok.kind == TK_NULLISH {
            left = ast_add_expr(a, ExprNode { kind: EXPR_LOGICAL, op: LOP_NULLISH, a: left, b: right, pos: op_tok.start });
        } else {
            left = ast_add_expr(a, ExprNode { kind: EXPR_BINARY, op: parse_bin_op(op_tok.kind), a: left, b: right, pos: op_tok.start });
        }
    }
    return left;
}

recursive fn parse_assign_expr(l: Lexer&, m: Model&, a: Ast&, st: ParserState, no_in: bool) -> i64 {
    if l.cur.kind == TK_KW_YIELD && st.in_gen {
        let pos = l.cur.start;
        lex_next(l, m);
        var flags: i64 = 0;
        var arg: i64 = -1;
        if !l.cur.nl_before && l.cur.kind == TK_STAR {
            flags |= EF_DELEGATE;
            lex_next(l, m);
            arg = parse_assign_expr(l, m, a, st, no_in);
        } else if !l.cur.nl_before && l.cur.kind != TK_SEMI && l.cur.kind != TK_RBRACE && l.cur.kind != TK_RPAREN && l.cur.kind != TK_RBRACK && l.cur.kind != TK_COMMA && l.cur.kind != TK_COLON && l.cur.kind != TK_EOF {
            arg = parse_assign_expr(l, m, a, st, no_in);
        }
        return ast_add_expr(a, ExprNode { kind: EXPR_YIELD, a: arg, flags: flags, pos: pos });
    }

    let left = parse_binary(l, m, a, st, 1, no_in);
    let aop = parse_assign_op(l.cur.kind);
    if aop >= 0 {
        let pos = l.cur.start;
        lex_next(l, m);
        let right = parse_assign_expr(l, m, a, st, no_in);
        if aop == AOP_EQ && left >= 0 && (a.exprs[left].kind == EXPR_ARRAY || a.exprs[left].kind == EXPR_OBJECT) {
            let pat = parse_expr_to_pat(a, m, left);
            return ast_add_expr(a, ExprNode { kind: EXPR_ASSIGN, op: AOP_EQ, a: pat, b: right, flags: EF_PAT_TARGET, pos: pos });
        }
        return ast_add_expr(a, ExprNode { kind: EXPR_ASSIGN, op: aop, a: left, b: right, pos: pos });
    }
    if l.cur.kind == TK_QUEST {
        let pos = l.cur.start;
        lex_next(l, m);
        let cons = parse_assign_expr(l, m, a, st, false);
        parse_expect(l, m, TK_COLON, "expected ':' in conditional expression");
        let alt = parse_assign_expr(l, m, a, st, no_in);
        return ast_add_expr(a, ExprNode { kind: EXPR_COND, a: left, b: cons, c: alt, pos: pos });
    }
    return left;
}

recursive fn parse_expr(l: Lexer&, m: Model&, a: Ast&, st: ParserState, no_in: bool) -> i64 {
    let first = parse_assign_expr(l, m, a, st, no_in);
    if l.cur.kind != TK_COMMA { return first; }
    let pos = l.cur.start;
    let mark = a.id_stack.len;
    a.id_stack.push(first);
    while l.cur.kind == TK_COMMA && !m.has_error {
        lex_next(l, m);
        a.id_stack.push(parse_assign_expr(l, m, a, st, no_in));
    }
    let s, c = ast_commit_ids(a, mark);
    return ast_add_expr(a, ExprNode { kind: EXPR_SEQ, a: s, b: c, pos: pos });
}

recursive fn parse_block(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    parse_expect(l, m, TK_LBRACE, "expected '{'");
    var nst = st;
    nst.depth += 1;
    let mark = a.id_stack.len;
    while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
        a.id_stack.push(parse_stmt(l, m, a, nst));
    }
    parse_expect(l, m, TK_RBRACE, "expected '}'");
    let s, c = ast_commit_ids(a, mark);
    return ast_add_stmt(a, StmtNode { kind: STMT_BLOCK, a: s, b: c, pos: pos });
}

recursive fn parse_var_decl_stmt(l: Lexer&, m: Model&, a: Ast&, st: ParserState, vk: i64, no_in: bool, consume_semi: bool) -> i64 {
    let pos = l.cur.start;
    lex_next(l, m); // var/let/const
    let mark = a.decl_stack.len;
    while !m.has_error {
        let dpos = l.cur.start;
        let pat = parse_pattern(l, m, a, st, false);
        var init_e: i64 = -1;
        if l.cur.kind == TK_ASSIGN {
            lex_next(l, m);
            init_e = parse_assign_expr(l, m, a, st, no_in);
        }
        a.decl_stack.push(VarDecl { pat: pat, init: init_e, pos: dpos });
        if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
    }
    if consume_semi { parse_semi(l, m); }
    let s, c = ast_commit_decls(a, mark);
    return ast_add_stmt(a, StmtNode { kind: STMT_VAR, a: s, b: c, flags: vk, pos: pos });
}

recursive fn parse_for_stmt(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    let pos = l.cur.start;
    lex_next(l, m); // 'for'
    var is_await = false;
    if l.cur.kind == TK_KW_AWAIT {
        is_await = true;
        lex_next(l, m);
    }
    parse_expect(l, m, TK_LPAREN, "expected '(' after 'for'");
    if l.cur.kind == TK_SEMI {
        lex_next(l, m);
        var test_e: i64 = -1;
        if l.cur.kind != TK_SEMI { test_e = parse_expr(l, m, a, st, false); }
        parse_expect(l, m, TK_SEMI, "expected ';' in for statement");
        var upd_e: i64 = -1;
        if l.cur.kind != TK_RPAREN { upd_e = parse_expr(l, m, a, st, false); }
        parse_expect(l, m, TK_RPAREN, "expected ')' after for clauses");
        let body = parse_stmt(l, m, a, st);
        return ast_add_stmt(a, StmtNode { kind: STMT_FOR, a: -1, b: test_e, c: upd_e, d: body, pos: pos });
    }

    var vk: i64 = VK_NONE;
    if l.cur.kind == TK_KW_VAR { vk = VK_VAR; }
    else if l.cur.kind == TK_KW_LET {
        let pk = lex_peek(l, m);
        if pk.kind == TK_IDENT || pk.kind == TK_LBRACK || pk.kind == TK_LBRACE || pk.kind == TK_KW_YIELD || pk.kind == TK_KW_AWAIT {
            vk = VK_LET;
        }
    } else if l.cur.kind == TK_KW_CONST { vk = VK_CONST; }

    if vk != VK_NONE {
        let init_stmt = parse_var_decl_stmt(l, m, a, st, vk, true, false);
        let decl_start = a.stmts[init_stmt].a;
        let decl_len = a.stmts[init_stmt].b;
        if decl_len == 1 && (l.cur.kind == TK_KW_IN || (l.cur.kind == TK_IDENT && l.cur.atom == ATOM_OF)) {
            let is_of = l.cur.kind != TK_KW_IN;
            lex_next(l, m);
            let rhs = if is_of { parse_assign_expr(l, m, a, st, false) } else { parse_expr(l, m, a, st, false) };
            parse_expect(l, m, TK_RPAREN, "expected ')' after for-in/of");
            let body = parse_stmt(l, m, a, st);
            let pat = a.var_decls[decl_start].pat;
            let kind = if is_of { STMT_FOR_OF } else { STMT_FOR_IN };
            var flags = vk;
            if is_await { flags |= SF_AWAIT; }
            return ast_add_stmt(a, StmtNode { kind: kind, a: pat, b: rhs, c: body, flags: flags, pos: pos });
        }
        parse_expect(l, m, TK_SEMI, "expected ';' after for initializer");
        var test_e: i64 = -1;
        if l.cur.kind != TK_SEMI { test_e = parse_expr(l, m, a, st, false); }
        parse_expect(l, m, TK_SEMI, "expected ';' after for condition");
        var upd_e: i64 = -1;
        if l.cur.kind != TK_RPAREN { upd_e = parse_expr(l, m, a, st, false); }
        parse_expect(l, m, TK_RPAREN, "expected ')' after for update");
        let body = parse_stmt(l, m, a, st);
        return ast_add_stmt(a, StmtNode { kind: STMT_FOR, a: init_stmt, b: test_e, c: upd_e, d: body, pos: pos });
    }

    let init_e = parse_expr(l, m, a, st, true);
    if l.cur.kind == TK_KW_IN || (l.cur.kind == TK_IDENT && l.cur.atom == ATOM_OF) {
        let is_of = l.cur.kind != TK_KW_IN;
        lex_next(l, m);
        let rhs = if is_of { parse_assign_expr(l, m, a, st, false) } else { parse_expr(l, m, a, st, false) };
        parse_expect(l, m, TK_RPAREN, "expected ')' after for-in/of");
        let body = parse_stmt(l, m, a, st);
        let pat = parse_expr_to_pat(a, m, init_e);
        let kind = if is_of { STMT_FOR_OF } else { STMT_FOR_IN };
        var flags: i64 = VK_NONE;
        if is_await { flags |= SF_AWAIT; }
        return ast_add_stmt(a, StmtNode { kind: kind, a: pat, b: rhs, c: body, flags: flags, pos: pos });
    }
    parse_expect(l, m, TK_SEMI, "expected ';' after for initializer");
    var test_e: i64 = -1;
    if l.cur.kind != TK_SEMI { test_e = parse_expr(l, m, a, st, false); }
    parse_expect(l, m, TK_SEMI, "expected ';' after for condition");
    var upd_e: i64 = -1;
    if l.cur.kind != TK_RPAREN { upd_e = parse_expr(l, m, a, st, false); }
    parse_expect(l, m, TK_RPAREN, "expected ')' after for update");
    let body = parse_stmt(l, m, a, st);
    return ast_add_stmt(a, StmtNode { kind: STMT_FOR, a: init_e, b: test_e, c: upd_e, d: body, flags: SF_INIT_EXPR, pos: pos });
}

recursive fn parse_stmt(l: Lexer&, m: Model&, a: Ast&, st: ParserState) -> i64 {
    if st.depth > 256 {
        model_error(m, DIAG_SYNTAX, l.cur.start, "maximum nesting depth exceeded");
        return -1;
    }
    var nst = st;
    nst.depth += 1;
    let tok = l.cur;
    let pos = tok.start;

    if tok.kind == TK_SEMI {
        lex_next(l, m);
        return ast_add_stmt(a, StmtNode { kind: STMT_EMPTY, pos: pos });
    }
    if tok.kind == TK_LBRACE {
        return parse_block(l, m, a, nst);
    }
    if tok.kind == TK_KW_VAR {
        return parse_var_decl_stmt(l, m, a, nst, VK_VAR, false, true);
    }
    if tok.kind == TK_KW_CONST {
        return parse_var_decl_stmt(l, m, a, nst, VK_CONST, false, true);
    }
    if tok.kind == TK_KW_LET {
        let pk = lex_peek(l, m);
        if pk.kind == TK_IDENT || pk.kind == TK_LBRACK || pk.kind == TK_LBRACE || pk.kind == TK_KW_YIELD || pk.kind == TK_KW_AWAIT {
            return parse_var_decl_stmt(l, m, a, nst, VK_LET, false, true);
        }
    }
    if tok.kind == TK_KW_FUNCTION {
        let fid = parse_function(l, m, a, nst, false, false);
        return ast_add_stmt(a, StmtNode { kind: STMT_FUNC, a: fid, pos: pos });
    }
    if tok.kind == TK_IDENT && tok.atom == ATOM_ASYNC {
        let pk = lex_peek(l, m);
        if !pk.nl_before && pk.kind == TK_KW_FUNCTION {
            lex_next(l, m);
            let fid = parse_function(l, m, a, nst, false, true);
            return ast_add_stmt(a, StmtNode { kind: STMT_FUNC, a: fid, pos: pos });
        }
    }
    if tok.kind == TK_KW_CLASS {
        let cid = parse_class(l, m, a, nst, false);
        return ast_add_stmt(a, StmtNode { kind: STMT_CLASS, a: cid, pos: pos });
    }
    if tok.kind == TK_KW_IF {
        lex_next(l, m);
        parse_expect(l, m, TK_LPAREN, "expected '(' after 'if'");
        let test_e = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')' after if condition");
        let cons = parse_stmt(l, m, a, nst);
        var alt: i64 = -1;
        if l.cur.kind == TK_KW_ELSE {
            lex_next(l, m);
            alt = parse_stmt(l, m, a, nst);
        }
        return ast_add_stmt(a, StmtNode { kind: STMT_IF, a: test_e, b: cons, c: alt, pos: pos });
    }
    if tok.kind == TK_KW_WHILE {
        lex_next(l, m);
        parse_expect(l, m, TK_LPAREN, "expected '(' after 'while'");
        let test_e = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')' after while condition");
        let body = parse_stmt(l, m, a, nst);
        return ast_add_stmt(a, StmtNode { kind: STMT_WHILE, a: test_e, b: body, pos: pos });
    }
    if tok.kind == TK_KW_DO {
        lex_next(l, m);
        let body = parse_stmt(l, m, a, nst);
        parse_expect(l, m, TK_KW_WHILE, "expected 'while' after do body");
        parse_expect(l, m, TK_LPAREN, "expected '(' after 'while'");
        let test_e = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')' after do-while condition");
        if l.cur.kind == TK_SEMI { lex_next(l, m); }
        return ast_add_stmt(a, StmtNode { kind: STMT_DO_WHILE, a: body, b: test_e, pos: pos });
    }
    if tok.kind == TK_KW_FOR {
        return parse_for_stmt(l, m, a, nst);
    }
    if tok.kind == TK_KW_SWITCH {
        lex_next(l, m);
        parse_expect(l, m, TK_LPAREN, "expected '(' after 'switch'");
        let disc = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')' after switch expression");
        parse_expect(l, m, TK_LBRACE, "expected '{' in switch statement");
        let cmark = a.case_stack.len;
        while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
            let cpos = l.cur.start;
            var test_e: i64 = -1;
            if l.cur.kind == TK_KW_CASE {
                lex_next(l, m);
                test_e = parse_expr(l, m, a, nst, false);
                parse_expect(l, m, TK_COLON, "expected ':' after case expression");
            } else if l.cur.kind == TK_KW_DEFAULT {
                lex_next(l, m);
                parse_expect(l, m, TK_COLON, "expected ':' after default");
            } else {
                model_error(m, DIAG_SYNTAX, l.cur.start, "expected 'case' or 'default'");
                break;
            }
            let smark = a.id_stack.len;
            while l.cur.kind != TK_KW_CASE && l.cur.kind != TK_KW_DEFAULT && l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
                a.id_stack.push(parse_stmt(l, m, a, nst));
            }
            let ss, sc = ast_commit_ids(a, smark);
            a.case_stack.push(SwitchCaseNode { test_expr: test_e, stmts_start: ss, stmts_len: sc, pos: cpos });
        }
        parse_expect(l, m, TK_RBRACE, "expected '}' at end of switch");
        let cs, cc = ast_commit_cases(a, cmark);
        return ast_add_stmt(a, StmtNode { kind: STMT_SWITCH, a: disc, b: cs, c: cc, pos: pos });
    }
    if tok.kind == TK_KW_BREAK || tok.kind == TK_KW_CONTINUE {
        let skind = if tok.kind == TK_KW_BREAK { STMT_BREAK } else { STMT_CONTINUE };
        lex_next(l, m);
        var label: i64 = -1;
        if !l.cur.nl_before && parse_is_ident_like(l.cur) {
            label = parse_ident_atom(l, m, nst);
        }
        parse_semi(l, m);
        return ast_add_stmt(a, StmtNode { kind: skind, a: label, pos: pos });
    }
    if tok.kind == TK_KW_RETURN {
        lex_next(l, m);
        var arg: i64 = -1;
        if !l.cur.nl_before && l.cur.kind != TK_SEMI && l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF {
            arg = parse_expr(l, m, a, nst, false);
        }
        parse_semi(l, m);
        return ast_add_stmt(a, StmtNode { kind: STMT_RETURN, a: arg, pos: pos });
    }
    if tok.kind == TK_KW_THROW {
        lex_next(l, m);
        if l.cur.nl_before {
            model_error(m, DIAG_SYNTAX, l.cur.start, "illegal newline after 'throw'");
        }
        let arg = parse_expr(l, m, a, nst, false);
        parse_semi(l, m);
        return ast_add_stmt(a, StmtNode { kind: STMT_THROW, a: arg, pos: pos });
    }
    if tok.kind == TK_KW_TRY {
        lex_next(l, m);
        let blk = parse_block(l, m, a, nst);
        var catch_pat: i64 = -2;
        var catch_blk: i64 = -1;
        var fin_blk: i64 = -1;
        if l.cur.kind == TK_KW_CATCH {
            lex_next(l, m);
            if l.cur.kind == TK_LPAREN {
                lex_next(l, m);
                catch_pat = parse_pattern(l, m, a, nst, false);
                parse_expect(l, m, TK_RPAREN, "expected ')' after catch parameter");
            } else {
                catch_pat = -1; // optional catch binding (ES2019)
            }
            catch_blk = parse_block(l, m, a, nst);
        }
        if l.cur.kind == TK_KW_FINALLY {
            lex_next(l, m);
            fin_blk = parse_block(l, m, a, nst);
        }
        if catch_blk < 0 && fin_blk < 0 {
            model_error(m, DIAG_SYNTAX, pos, "missing catch or finally after try");
        }
        return ast_add_stmt(a, StmtNode { kind: STMT_TRY, a: blk, b: catch_pat, c: catch_blk, d: fin_blk, pos: pos });
    }
    if tok.kind == TK_KW_WITH {
        lex_next(l, m);
        parse_expect(l, m, TK_LPAREN, "expected '(' after 'with'");
        let obj = parse_expr(l, m, a, nst, false);
        parse_expect(l, m, TK_RPAREN, "expected ')' after with expression");
        let body = parse_stmt(l, m, a, nst);
        return ast_add_stmt(a, StmtNode { kind: STMT_WITH, a: obj, b: body, pos: pos });
    }
    if tok.kind == TK_KW_DEBUGGER {
        lex_next(l, m);
        parse_semi(l, m);
        return ast_add_stmt(a, StmtNode { kind: STMT_DEBUGGER, pos: pos });
    }
    if tok.kind == TK_KW_EXPORT {
        if !a.is_module {
            model_error(m, DIAG_SYNTAX, pos, "'export' may only appear in ES modules");
        }
        lex_next(l, m);
        if l.cur.kind == TK_KW_DEFAULT {
            lex_next(l, m);
            if l.cur.kind == TK_KW_FUNCTION {
                let fid = parse_function(l, m, a, nst, true, false);
                let s = ast_add_stmt(a, StmtNode { kind: STMT_FUNC, a: fid, pos: pos });
                return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DEFAULT, a: s, flags: SF_EXPORT_STMT, pos: pos });
            }
            if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_ASYNC {
                let pk = lex_peek(l, m);
                if !pk.nl_before && pk.kind == TK_KW_FUNCTION {
                    lex_next(l, m);
                    let fid = parse_function(l, m, a, nst, true, true);
                    let s = ast_add_stmt(a, StmtNode { kind: STMT_FUNC, a: fid, pos: pos });
                    return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DEFAULT, a: s, flags: SF_EXPORT_STMT, pos: pos });
                }
            }
            if l.cur.kind == TK_KW_CLASS {
                let cid = parse_class(l, m, a, nst, true);
                let s = ast_add_stmt(a, StmtNode { kind: STMT_CLASS, a: cid, pos: pos });
                return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DEFAULT, a: s, flags: SF_EXPORT_STMT, pos: pos });
            }
            let e = parse_assign_expr(l, m, a, nst, false);
            parse_semi(l, m);
            return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DEFAULT, a: e, pos: pos });
        }
        if l.cur.kind == TK_LBRACE {
            lex_next(l, m);
            let mark = a.id_stack.len;
            while l.cur.kind != TK_RBRACE && l.cur.kind != TK_EOF && !m.has_error {
                let local_atom = parse_prop_name_atom(l, m);
                var exp_atom = local_atom;
                if l.cur.kind == TK_IDENT && l.cur.atom == ATOM_AS {
                    lex_next(l, m);
                    exp_atom = parse_prop_name_atom(l, m);
                }
                a.id_stack.push(local_atom);
                a.id_stack.push(exp_atom);
                if l.cur.kind == TK_COMMA { lex_next(l, m); } else { break; }
            }
            parse_expect(l, m, TK_RBRACE, "expected '}' in export list");
            parse_semi(l, m);
            let s, c = ast_commit_ids(a, mark);
            return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_NAMED, a: s, b: c, pos: pos });
        }
        let decl = parse_stmt(l, m, a, nst);
        return ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DECL, a: decl, pos: pos });
    }
    if tok.kind == TK_KW_IMPORT {
        if !a.is_module {
            model_error(m, DIAG_SYNTAX, pos, "'import' may only appear in ES modules");
        }
        lex_next(l, m);
        while l.cur.kind != TK_SEMI && l.cur.kind != TK_EOF && !l.cur.nl_before {
            if l.cur.kind == TK_STR {
                let src_atom = l.cur.atom;
                lex_next(l, m);
                parse_semi(l, m);
                return ast_add_stmt(a, StmtNode { kind: STMT_IMPORT, a: src_atom, pos: pos });
            }
            lex_next(l, m);
        }
        parse_semi(l, m);
        return ast_add_stmt(a, StmtNode { kind: STMT_IMPORT, a: ATOM_EMPTY, pos: pos });
    }

    // Labeled statement: `ident : stmt`
    if parse_is_ident_like(tok) {
        let pk = lex_peek(l, m);
        if pk.kind == TK_COLON {
            let label_atom = parse_ident_atom(l, m, nst);
            lex_next(l, m); // ':'
            let body = parse_stmt(l, m, a, nst);
            return ast_add_stmt(a, StmtNode { kind: STMT_LABEL, a: label_atom, b: body, pos: pos });
        }
    }

    let expr = parse_expr(l, m, a, nst, false);
    parse_semi(l, m);
    return ast_add_stmt(a, StmtNode { kind: STMT_EXPR, a: expr, pos: pos });
}

fn parse_program(m: Model&, a: Ast&, opts: CompileOptions) {
    var l = Lexer {};
    lex_init(l, m);
    a.is_module = opts.is_module;
    var st = ParserState { strict: opts.is_module, in_async: false, in_gen: false, in_func: false, depth: 0 };
    let mark = a.id_stack.len;
    var saw_directive = true;
    while l.cur.kind != TK_EOF && !m.has_error {
        let s = parse_stmt(l, m, a, st);
        if saw_directive && s >= 0 && a.stmts[s].kind == STMT_EXPR {
            let e = a.stmts[s].a;
            if e >= 0 && a.exprs[e].kind == EXPR_STR && (a.exprs[e].flags & EF_PAREN) == 0 {
                if a.exprs[e].a == ATOM_USE_STRICT {
                    st.strict = true;
                }
            } else {
                saw_directive = false;
            }
        } else {
            saw_directive = false;
        }
        a.id_stack.push(s);
    }
    a.is_strict = st.strict;
    let rs, rc = ast_commit_ids(a, mark);
    a.root_start = rs;
    a.root_len = rc;
}
