// Bytecode compiler: AST -> per-function templates.
import es_parse;
import es_bigint;

// Opcodes.
const OP_NOP: i64 = 0;
const OP_UNDEF: i64 = 1;
const OP_NULL: i64 = 2;
const OP_TRUE: i64 = 3;
const OP_FALSE: i64 = 4;
const OP_CONST: i64 = 5;        // idx
const OP_STR: i64 = 6;          // atom
const OP_POP: i64 = 7;
const OP_DUP: i64 = 8;
const OP_DUP2: i64 = 9;
const OP_SWAP: i64 = 10;
const OP_ROT3: i64 = 11;        // a b c -> c a b
const OP_ROT4: i64 = 12;        // a b c d -> d a b c
const OP_GET_VAR: i64 = 13;     // hops slot
const OP_SET_VAR: i64 = 14;     // hops slot (keeps value)
const OP_GET_VAR_CHK: i64 = 15; // hops slot atom
const OP_GET_GLOBAL: i64 = 16;  // atom
const OP_SET_GLOBAL: i64 = 17;  // atom strict
const OP_TYPEOF_GLOBAL: i64 = 18; // atom
const OP_DECL_GVAR: i64 = 19;   // atom
const OP_DECL_GLEX: i64 = 20;   // atom (pops value)
const OP_PUSH_ENV: i64 = 21;    // n
const OP_POP_ENV: i64 = 22;
const OP_COPY_ENV: i64 = 23;
const OP_GET_PROP: i64 = 24;    // atom
const OP_SET_PROP: i64 = 25;    // atom
const OP_GET_ELEM: i64 = 26;
const OP_SET_ELEM: i64 = 27;
const OP_GET_PROP_KEEP: i64 = 28; // atom: obj -> obj val
const OP_GET_ELEM_KEEP: i64 = 29; // obj key -> obj val
const OP_DEL_PROP: i64 = 30;    // atom
const OP_DEL_ELEM: i64 = 31;
const OP_DEFINE_FIELD: i64 = 32; // atom: obj val -> obj
const OP_DEFINE_ELEM: i64 = 33;  // obj key val -> obj
const OP_DEFINE_ACCESSOR: i64 = 34; // kind(1 get,2 set) enumerable: obj key fn -> obj
const OP_SPREAD_OBJ: i64 = 35;   // obj src -> obj
const OP_NEW_OBJECT: i64 = 36;
const OP_NEW_ARRAY: i64 = 37;
const OP_ARRAY_PUSH: i64 = 38;
const OP_ARRAY_HOLE: i64 = 39;
const OP_ARRAY_SPREAD: i64 = 40;
const OP_CLOSURE: i64 = 41;      // tmpl
const OP_REGEX: i64 = 42;        // src atom, flags atom
const OP_TEMPLATE_OBJ: i64 = 43; // site identified by this instruction’s address
const OP_ADD: i64 = 44;
const OP_SUB: i64 = 45;
const OP_MUL: i64 = 46;
const OP_DIV: i64 = 47;
const OP_MOD: i64 = 48;
const OP_EXP: i64 = 49;
const OP_SHL: i64 = 50;
const OP_SAR: i64 = 51;
const OP_SHR: i64 = 52;
const OP_BAND: i64 = 53;
const OP_BOR: i64 = 54;
const OP_BXOR: i64 = 55;
const OP_EQ: i64 = 56;
const OP_NE: i64 = 57;
const OP_SEQ: i64 = 58;
const OP_SNE: i64 = 59;
const OP_LT: i64 = 60;
const OP_GT: i64 = 61;
const OP_LE: i64 = 62;
const OP_GE: i64 = 63;
const OP_INSTANCEOF: i64 = 64;
const OP_IN: i64 = 65;
const OP_NEG: i64 = 66;
const OP_PLUS: i64 = 67;
const OP_NOT: i64 = 68;
const OP_BNOT: i64 = 69;
const OP_TYPEOF: i64 = 70;
const OP_INC: i64 = 71;
const OP_DEC: i64 = 72;
const OP_TO_NUMERIC: i64 = 73;
const OP_TO_KEY: i64 = 74;
const OP_JMP: i64 = 75;          // target
const OP_JF: i64 = 76;           // pops
const OP_JT: i64 = 77;           // pops
const OP_JF_KEEP: i64 = 78;      // if falsy keep & jump else pop
const OP_JT_KEEP: i64 = 79;      // if truthy keep & jump else pop
const OP_JNN_KEEP: i64 = 80;     // if not nullish keep & jump else pop
const OP_JNULLISH: i64 = 81;     // extra target: if top nullish pop extra+1, push undef, jump
const OP_CALL: i64 = 82;         // argc
const OP_CALL_SPREAD: i64 = 83;  // fn this arr
const OP_NEW: i64 = 84;          // argc: fn args...
const OP_NEW_SPREAD: i64 = 85;   // fn arr
const OP_SUPER_CALL: i64 = 86;   // argc: fnself newtarget args...
const OP_SUPER_CALL_SPREAD: i64 = 87;
const OP_RETURN: i64 = 88;
const OP_THROW: i64 = 89;
const OP_TRY_PUSH: i64 = 90;     // target
const OP_TRY_POP: i64 = 91;
const OP_GET_ITER: i64 = 92;     // iterable -> iter next
const OP_ITER_STEP: i64 = 93;    // target: iter next -> iter next value | jump when done
const OP_ITER_CLOSE: i64 = 94;   // iter next -> (pops both, calls return)
const OP_ITER_VALUE: i64 = 95;   // iter next -> iter next value (undefined when done)
const OP_ITER_REST: i64 = 96;    // iter next -> iter next array
const OP_FOR_IN: i64 = 97;       // obj -> enum
const OP_FOR_IN_NEXT: i64 = 98;  // target: enum -> enum key | jump when done
const OP_COPY_REST: i64 = 99;    // n: src k1..kn -> obj
const OP_ARG: i64 = 100;         // i
const OP_REST_ARGS: i64 = 101;   // i
const OP_AWAIT: i64 = 102;
const OP_CATCH_PUSH: i64 = 148;
const OP_AWAIT_PROMISE: i64 = 149;
const OP_DROP_ENV: i64 = 150;   // pop a block's variables for good
const OP_WITH_HAS: i64 = 151;   // atom; obj -> whether a with statement over obj finds the name there
const OP_TO_OBJECT: i64 = 152;
const OP_LOOP_CATCH: i64 = 153;  // start: handles what a for-of loop's body, from start to here, throws
const OP_CLOSE_THROW: i64 = 154; // iter next error -> closes the iterator and throws the error
const OP_ASYNC_CLOSE: i64 = 155; // iter next -> what the iterator's return() gave
const OP_YIELD: i64 = 103;
const OP_GEN_START: i64 = 104;
const OP_CLASS: i64 = 105;       // ctor_tmpl has_super name_atom: [super] -> ctor proto
const OP_CLASS_METHOD: i64 = 106; // kind static: ctor proto key fn -> ctor proto
const OP_CLASS_FIELD: i64 = 107;  // static: ctor proto key fn|undef -> ctor proto
const OP_INIT_FIELDS: i64 = 108;  // fn this -> (pops)
const OP_GET_SUPER: i64 = 109;    // home this key -> val
const OP_SET_SUPER: i64 = 110;    // home this key val -> val
const OP_THIS_GLOBAL: i64 = 111;
const OP_THROW_CONST: i64 = 112;  // atom
const OP_SET_RET: i64 = 113;      // pops into frame retval
const OP_RETURN_RET: i64 = 114;
const OP_DEBUGGER: i64 = 115;
const OP_SET_FN_NAME: i64 = 116;  // fn key -> fn key  (sets name if anonymous)
const OP_DELEGATE_YIELD: i64 = 117; // (internal) unused
const OP_THROW_REF: i64 = 118;    // atom: ReferenceError
const OP_TYPEOF_VAR_DONE: i64 = 119;
const OP_CHECK_OBJ: i64 = 120;    // throw TypeError if top not object (destructuring)
const OP_INIT_THIS: i64 = 121;    // hops slot: like SET_VAR but errors if already init
const OP_ASYNC_ITER_STEP: i64 = 122;
const OP_GET_ASYNC_ITER: i64 = 123;
const OP_TO_STRING: i64 = 124;
const OP_CHECK_TDZ_THIS: i64 = 125;
const OP_HAS_PRIVATE: i64 = 126;
const OP_RET_UNDEF: i64 = 127;
const OP_PROLOGUE_DONE: i64 = 128;
const OP_SET_HOME: i64 = 129;     // obj fn -> obj fn (sets fn home object)
const OP_DEL_VAR: i64 = 130;
const OP_NEW_TARGET_CHECK: i64 = 131;
const OP_STEP: i64 = 157; // hops, slot, signed skip over generic update
const OP_SCAN: i64 = 159; // loop test, comparison operand
const OP_REDUCE: i64 = 158; // plan index, replaces the back edge
const OP_GET_METHOD: i64 = 156; // atom: receiver -> method receiver

// Binding kinds.
const BK_VAR: i64 = 0;
const BK_LET: i64 = 1;
const BK_CONST: i64 = 2;
const BK_PARAM: i64 = 3;
const BK_FUNC: i64 = 4;
const BK_CLASS: i64 = 5;
const BK_PSEUDO: i64 = 6;
const BK_CATCH: i64 = 7;
const BK_IMPORT: i64 = 8; // the slot holds a module namespace

struct Binding { name: i64, slot: i64, kind: i64, scope: i64, imported: i64 = -1 }
struct Scope {
    parent: i64,
    is_fn: bool,
    materialized: bool,
    first: i64,       // first binding index
    nbind: i64,
    nslots: i64,
    fctx: i64,        // owning function context index
    arrow: bool = false,
    script: bool = false,
    over: bool = false, // the object of a with statement, in slot 0
}
struct Target {
    label: i64,       // atom or -1
    kind: i64,        // 0 loop, 1 switch, 2 block(label only), 3 try-finally, 4 env, 5 iter(for-of), 6 for-in enum, 7 stack item
    brk: i64,         // patch list head for break
    cont: i64,        // patch list head for continue (or continue target)
    cont_pc: i64,     // continue target pc, -1 if forward patch
    fin_node: i64,    // finally block node for kind 3
    is_loop: bool,
    scope: i64 = -1,  // the scope it was pushed in
}
struct FnCtx {
    fi: i64,
    code_mark: i64,
    scope: i64,
    targets_mark: i64,
    tmpl: i64,
    flags: i64,
    class_fields: bool = false,
    inner: i64 = 0,       // functions compiled before this one
}

root struct Cs {
    has_template_site: bool = false,
    hidden: Target[>..] = [],
    jstack: i64[>..] = [],
    scopes: Scope[>..] = [],
    binds: Binding[>..] = [],
    bind_map: dictionary<u64, i64> = dictionary<u64, i64> {},  // (scope, name) -> binding
    targets: Target[>..] = [],
    patches: i64[>..] = [],  // linked patch lists: value = code pos, chain stored in buffer
    code: i64[>..] = [],
    fctx: FnCtx[>..] = [],
    nfns: i64 = 0,           // functions compiled so far
    cur_scope: i64 = -1,
    chain_lists: i64[>..] = [],
    names: i64[>..] = [],
    err: bool = false,
    err_msg: u8[>..] = [],
    global_code: bool = true,
    fin_stack: i64[>..] = [],
    withs: i64 = 0,          // with statements around
    with_jumps: i64[>..] = [],
    base: i64 = 0,
    mark_pc: i64[>..] = [],  // places in code, and where they come from
    mark_pos: i64[>..] = [],
}

fn cs_error(c: Cs&, msg: const u8[:]) {
    if !c.err { c.err = true; c.err_msg.clear(); c.err_msg.append(msg); }
}

fn fn_start(c: const Cs&) -> i64 { return c.fctx[c.fctx.len - 1].code_mark; }
fn here(c: const Cs&) -> i64 { return c.code.len - fn_start(c); }
// What is emitted next is from a place in the source.
fn mark_at(c: Cs&, pos: i64) {
    let n = c.mark_pc.len;
    if n > 0 && c.mark_pc[n - 1] == c.code.len { c.mark_pos[n - 1] = pos; return; }
    c.mark_pc.push(c.code.len);
    c.mark_pos.push(pos);
}
// An opcode or small operand occupies a single word. Each block of 256
// words can also address up to 256 signed operands in wide_code. Keeping
// the two streams separate leaves jump offsets and source positions intact.
const CODE_WIDE: i64 = 65280;
fn code_push(es: Es&, v: i64) {
    if (es.code.len & 255) == 0 { es.wide_base.push(es.wide_code.len as i32); }
    if v >= 0 && v < CODE_WIDE { es.code.push(v as! u16); return; }
    let off = es.wide_code.len - es.wide_base[es.code.len >> 8];
    es.code.push((CODE_WIDE + off) as! u16);
    es.wide_code.push(v as i32);
}
inline fn code_operand(es: const Es&, pc: i64) -> i64 {
    let v = es.code[pc] as i64;
    if v < CODE_WIDE { return v; }
    return es.wide_code[es.wide_base[pc >> 8] + (v & 255)];
}
// A function's code, from mark on, is done: move it and its places to es.
fn code_done(c: Cs&, es: Es&, mark: i64, marks: i64) -> i64 {
    let start = es.code.len;
    for i in mark..c.code.len { code_push(es, c.code[i]); }
    c.code.resize(mark, 0);
    for i in marks..c.mark_pc.len {
        if es.quiet_tmpls == 0 { break; }
        es.mark_pc.push(start + c.mark_pc[i] - mark);
        es.mark_pos.push(c.base + c.mark_pos[i]);
    }
    c.mark_pc.resize(marks, 0);
    c.mark_pos.resize(marks, 0);
    return start;
}
fn emit(c: Cs&, op: i64) { c.code.push(op); }
fn emit1(c: Cs&, op: i64, a: i64) { c.code.push(op); c.code.push(a); }
fn emit2(c: Cs&, op: i64, a: i64, b: i64) { c.code.push(op); c.code.push(a); c.code.push(b); }
fn emit3(c: Cs&, op: i64, a: i64, b: i64, d: i64) { c.code.push(op); c.code.push(a); c.code.push(b); c.code.push(d); }
// Emit jump with placeholder; returns absolute code index of operand.
fn emit_jump(c: Cs&, op: i64) -> i64 { c.code.push(op); c.code.push(-1); return c.code.len - 1; }
fn emit_jnullish(c: Cs&, extra: i64) -> i64 { c.code.push(OP_JNULLISH); c.code.push(extra); c.code.push(-1); return c.code.len - 1; }
fn patch(c: Cs&, at: i64) { c.code[at] = here(c); }
fn patch_to(c: Cs&, at: i64, target: i64) { c.code[at] = target; }

// Patch lists stored in c.patches as (pos, next) pairs; head index or -1.
fn plist_add(c: Cs&, head: i64, pos: i64) -> i64 {
    let id = c.patches.len;
    c.patches.push(pos);
    c.patches.push(head);
    return id;
}
fn plist_patch(c: Cs&, head: i64, target: i64) {
    var h = head;
    while h >= 0 {
        c.code[c.patches[h]] = target;
        h = c.patches[h + 1];
    }
}

fn const_big(es: Es&, text: i64) -> i64 {
    let b = big_parse(es, text);
    let id = es.consts.len;
    es.consts.push(v_big(b));
    return id;
}
fn const_num(es: Es&, n: f64) -> i64 {
    let id = es.consts.len;
    es.consts.push(v_num(n));
    return id;
}

// ---------------------------------------------------------------------------
// Scopes

fn push_scope(c: Cs&, is_fn: bool, materialized: bool) -> i64 {
    let id = c.scopes.len;
    c.scopes.push(Scope { parent: c.cur_scope, is_fn: is_fn, materialized: materialized, first: c.binds.len, nbind: 0, nslots: 0, fctx: c.fctx.len - 1 });
    c.cur_scope = id;
    return id;
}
fn pop_scope(c: Cs&) { c.cur_scope = c.scopes[c.cur_scope].parent; }

// Find binding in a single scope.
fn scope_find(c: const Cs&, s: i64, name: i64) -> i64 {
    let hit = c.bind_map.get(pkey(s, name));
    if hit { return hit; }
    return -1;
}
fn declare(c: Cs&, s: i64, name: i64, kind: i64) -> i64 {
    let ex = scope_find(c, s, name);
    if ex >= 0 {
        if kind == BK_FUNC && c.binds[ex].kind != BK_PSEUDO { c.binds[ex].kind = BK_FUNC; }
        return ex;
    }
    let slot = c.scopes[s].nslots;
    c.scopes[s].nslots += 1;
    let id = c.binds.len;
    c.binds.push(Binding { name: name, slot: slot, kind: kind, scope: s });
    c.bind_map.insert(pkey(s, name), id);
    c.scopes[s].nbind += 1;
    return id;
}
// Nearest function scope (including arrows) from s.
fn fn_scope(c: const Cs&, s: i64) -> i64 {
    var x = s;
    while x >= 0 && !c.scopes[x].is_fn { x = c.scopes[x].parent; }
    return x;
}
// Resolve: returns hops, slot, binding (binding -1 => global).
fn resolve(c: const Cs&, name: i64) -> i64, i64, i64 {
    var s = c.cur_scope;
    var hops = 0;
    while s >= 0 {
        let b = scope_find(c, s, name);
        if b >= 0 {
            if c.scopes[s].script { return 0, 0, -1; }
            return hops, c.binds[b].slot, b;
        }
        if c.scopes[s].materialized { hops += 1; }
        s = c.scopes[s].parent;
    }
    return 0, 0, -1;
}

// Collect var-declared names (and function declarations at nested blocks
// for Annex B) in a statement list without entering nested functions.
recursive fn collect_vars(c: Cs&, p: const Ps&, es: Es&, id: i64, s: i64) {
    if id < 0 { return; }
    let n = p.nodes[id];
    match n.k {
        N_VAR => {
            if n.a == 0 {
                for i in n.c {
                    let d = p.lists[n.b + i];
                    collect_pattern_names(c, p, p.nodes[d].a, s, BK_VAR);
                }
            }
        },
        N_IF => { collect_vars(c, p, es, n.b, s); collect_vars(c, p, es, n.c, s); },
        N_FOR => { collect_vars(c, p, es, n.a, s); collect_vars(c, p, es, n.d, s); },
        N_FOR_IN, N_FOR_OF => { collect_vars(c, p, es, n.a, s); collect_vars(c, p, es, n.c, s); },
        N_WHILE, N_WITH => { collect_vars(c, p, es, n.b, s); },
        N_DO => { collect_vars(c, p, es, n.a, s); },
        N_BLOCK => {
            for i in n.b {
                let st = p.lists[n.a + i];
                collect_vars(c, p, es, st, s);
                if p.nodes[st].k == N_FUNC_DECL {
                    // Annex B: also var-declare in function scope
                    let fr = p.funcs[p.nodes[st].a];
                    if fr.name >= 0 && (fr.flags & (FN_ASYNC | FN_GEN)) == 0 { declare(c, s, fr.name, BK_VAR); }
                }
            }
        },
        N_TRY => { collect_vars(c, p, es, n.a, s); collect_vars(c, p, es, n.c, s); collect_vars(c, p, es, n.d, s); },
        N_SWITCH => {
            for i in n.c {
                let cs = p.lists[n.b + i];
                let cn = p.nodes[cs];
                for j in cn.c {
                    let st = p.lists[cn.b + j];
                    collect_vars(c, p, es, st, s);
                    if p.nodes[st].k == N_FUNC_DECL {
                        let fr = p.funcs[p.nodes[st].a];
                        if fr.name >= 0 { declare(c, s, fr.name, BK_VAR); }
                    }
                }
            }
        },
        N_LABELED => { collect_vars(c, p, es, n.b, s); },
        _ => {},
    }
}
recursive fn collect_pattern_names(c: Cs&, p: const Ps&, id: i64, s: i64, kind: i64) {
    if id < 0 { return; }
    let n = p.nodes[id];
    match n.k {
        N_IDENT => { declare(c, s, n.a, kind); },
        N_ASSIGN_PAT => { collect_pattern_names(c, p, n.a, s, kind); },
        N_REST => { collect_pattern_names(c, p, n.a, s, kind); },
        N_ARRAY_PAT => { for i in n.b { collect_pattern_names(c, p, p.lists[n.a + i], s, kind); } },
        N_OBJ_PAT => {
            for i in n.b {
                let pr = p.lists[n.a + i];
                collect_pattern_names(c, p, p.nodes[pr].b, s, kind);
            }
        },
        _ => {},
    }
}
// Lexical declarations directly in a statement list.
fn collect_lexical(c: Cs&, p: const Ps&, start: i64, count: i64, s: i64, include_funcs: bool) {
    for i in count {
        let st = p.lists[start + i];
        let n = p.nodes[st];
        if n.k == N_VAR && n.a != 0 {
            var kind = BK_LET;
            if n.a == 2 { kind = BK_CONST; }
            for j in n.c {
                let d = p.lists[n.b + j];
                collect_pattern_names(c, p, p.nodes[d].a, s, kind);
            }
        } else if n.k == N_CLASS_DECL {
            let cn = p.nodes[n.a];
            if cn.a >= 0 { declare(c, s, cn.a, BK_CLASS); }
        } else if n.k == N_FUNC_DECL && include_funcs {
            let fr = p.funcs[n.a];
            if fr.name >= 0 { declare(c, s, fr.name, BK_FUNC); }
        }
    }
}
fn has_lexical(p: const Ps&, start: i64, count: i64) -> bool {
    for i in count {
        let n = p.nodes[p.lists[start + i]];
        if (n.k == N_VAR && n.a != 0) || n.k == N_CLASS_DECL || n.k == N_FUNC_DECL { return true; }
    }
    return false;
}
// Instantiate function declarations of a statement list into scope s.
recursive fn hoist_functions(c: Cs&, p: const Ps&, es: Es&, start: i64, count: i64) {
    for i in count {
        let st = p.lists[start + i];
        if p.nodes[st].k != N_FUNC_DECL { continue; }
        let fi = p.nodes[st].a;
        let name = p.funcs[fi].name;
        if name < 0 { continue; }
        let t = compile_function(c, p, es, fi);
        emit1(c, OP_CLOSURE, t);
        emit_store_name(c, es, name, true);
        // Annex B: also assign to the function-level var binding.
        let s = c.cur_scope;
        if !c.scopes[s].is_fn && !c.scopes[s].script {
            let fs = fn_scope(c, c.scopes[s].parent);
            if fs >= 0 {
                let b = scope_find(c, fs, name);
                if b >= 0 && c.binds[b].kind == BK_VAR {
                    // compute hops from current scope to fs
                    var hops = 0;
                    var x = s;
                    while x != fs { if c.scopes[x].materialized { hops += 1; } x = c.scopes[x].parent; }
                    emit2(c, OP_SET_VAR, hops, c.binds[b].slot);
                } else if c.scopes[fs].script {
                    emit2(c, OP_SET_GLOBAL, name, 0);
                }
            }
        }
        emit(c, OP_POP);
    }
}

// Inside with statements a name may be a property of their objects: try each.
// Returns a mark for with_end, once the name itself is dealt with.
const WITH_LOAD: i64 = 0;
const WITH_CALL: i64 = 1;
const WITH_STORE: i64 = 2;
const WITH_DELETE: i64 = 3;
fn with_try(c: Cs&, name: i64, what: i64) -> i64 {
    let mark = c.with_jumps.len;
    if c.withs == 0 || name == A_THIS_PSEUDO || name == A_NEWTARGET_PSEUDO || name == A_HOME_PSEUDO || name == A_FN_PSEUDO { return mark; }
    var s = c.cur_scope;
    var hops = 0;
    while s >= 0 {
        if c.scopes[s].over {
            emit2(c, OP_GET_VAR, hops, 0);
            emit1(c, OP_WITH_HAS, name);
            let no = emit_jump(c, OP_JF);
            emit2(c, OP_GET_VAR, hops, 0);
            if what == WITH_LOAD { emit1(c, OP_GET_PROP, name); }
            if what == WITH_CALL { emit1(c, OP_GET_PROP_KEEP, name); emit(c, OP_SWAP); }
            if what == WITH_STORE { emit(c, OP_SWAP); emit1(c, OP_SET_PROP, name); }
            if what == WITH_DELETE { emit1(c, OP_DEL_PROP, name); }
            let j = emit_jump(c, OP_JMP);
            c.with_jumps.push(j);
            patch(c, no);
        } else if scope_find(c, s, name) >= 0 { break; }
        if c.scopes[s].materialized { hops += 1; }
        s = c.scopes[s].parent;
    }
    return mark;
}
fn with_end(c: Cs&, mark: i64) {
    for i in mark..c.with_jumps.len { patch(c, c.with_jumps[i]); }
    c.with_jumps.resize(mark, 0);
}

// Store top of stack into identifier `name` (keeps value).
fn emit_store_name(c: Cs&, es: Es&, name: i64, init: bool) {
    if c.withs > 0 && !init {
        let mark = with_try(c, name, WITH_STORE);
        store_plain(c, name, init);
        with_end(c, mark);
        return;
    }
    store_plain(c, name, init);
}
fn store_plain(c: Cs&, name: i64, init: bool) {
    let hops, slot, b = resolve(c, name);
    if b < 0 {
        emit2(c, OP_SET_GLOBAL, name, 0);
        return;
    }
    if !init && (c.binds[b].kind == BK_CONST || c.binds[b].kind == BK_IMPORT) {
        emit1(c, OP_THROW_CONST, name);
        return;
    }
    emit2(c, OP_SET_VAR, hops, slot);
}
fn emit_load_name(c: Cs&, es: Es&, name: i64) {
    if c.withs > 0 {
        let mark = with_try(c, name, WITH_LOAD);
        load_plain(c, name);
        with_end(c, mark);
        return;
    }
    load_plain(c, name);
}
fn load_plain(c: Cs&, name: i64) {
    let hops, slot, b = resolve(c, name);
    if b < 0 {
        emit1(c, OP_GET_GLOBAL, name);
        return;
    }
    let k = c.binds[b].kind;
    if k == BK_PSEUDO && name == A_THIS_PSEUDO {
        emit3(c, OP_GET_VAR_CHK, hops, slot, name);
        return;
    }
    emit2(c, OP_GET_VAR, hops, slot);
    if k == BK_IMPORT && c.binds[b].imported >= 0 { emit1(c, OP_GET_PROP, c.binds[b].imported); }
}

var A_THIS_PSEUDO: i64 = -1;
var A_NEWTARGET_PSEUDO: i64 = -1;
var A_HOME_PSEUDO: i64 = -1;
var A_FN_PSEUDO: i64 = -1;

fn init_compiler_atoms(es: Es&) {
    if A_THIS_PSEUDO >= 0 { return; }
    A_THIS_PSEUDO = atom(es, "this");
    A_NEWTARGET_PSEUDO = atom(es, "%newtarget");
    A_HOME_PSEUDO = atom(es, "%home");
    A_FN_PSEUDO = atom(es, "%fn");
}

fn emit_this(c: Cs&, es: Es&) {
    let hops, slot, b = resolve(c, A_THIS_PSEUDO);
    if b < 0 { emit(c, OP_THIS_GLOBAL); return; }
    emit3(c, OP_GET_VAR_CHK, hops, slot, A_THIS_PSEUDO);
}

// ---------------------------------------------------------------------------
// Expressions

fn binop(code: i64) -> i64 {
    match code {
        P_PLUS => OP_ADD, P_MINUS => OP_SUB, P_STAR => OP_MUL, P_SLASH => OP_DIV, P_PERCENT => OP_MOD,
        P_STARSTAR => OP_EXP, P_SHL => OP_SHL, P_SAR => OP_SAR, P_SHR => OP_SHR, P_AMP => OP_BAND,
        P_PIPE => OP_BOR, P_CARET => OP_BXOR, P_EQ => OP_EQ, P_NE => OP_NE, P_SEQ => OP_SEQ, P_SNE => OP_SNE,
        P_LT => OP_LT, P_GT => OP_GT, P_LE => OP_LE, P_GE => OP_GE, BOP_INSTANCEOF => OP_INSTANCEOF, BOP_IN => OP_IN,
        _ => OP_NOP,
    }
}

fn unparen(p: const Ps&, id: i64) -> i64 {
    var x = id;
    while x >= 0 && p.nodes[x].k == N_PAREN { x = p.nodes[x].a; }
    return x;
}

// Is this an anonymous function/class definition (for name inference)?
fn anon_fn(p: const Ps&, id: i64) -> bool {
    let x = unparen(p, id);
    if x < 0 { return false; }
    let n = p.nodes[x];
    if n.k == N_FUNC { return p.funcs[n.a].name < 0; }
    if n.k == N_CLASS { return n.a < 0; }
    return false;
}

// Compile expression with an inferred name for anonymous functions.
recursive fn compile_named(c: Cs&, p: const Ps&, es: Es&, id: i64, name: i64) {
    if name >= 0 && anon_fn(p, id) {
        let x = unparen(p, id);
        if p.nodes[x].k == N_FUNC {
            let t = compile_function(c, p, es, p.nodes[x].a);
            es.tmpls[t].name = name as i32;
            emit1(c, OP_CLOSURE, t);
            return;
        }
        compile_class(c, p, es, x, name);
        return;
    }
    compile_expr(c, p, es, id);
}

recursive fn compile_args(c: Cs&, p: const Ps&, es: Es&, start: i64, count: i64) -> bool {
    // returns true when spread used (args packed in an array)
    var spread = false;
    for i in count { if p.nodes[p.lists[start + i]].k == N_SPREAD { spread = true; } }
    if !spread {
        for i in count { compile_expr(c, p, es, p.lists[start + i]); }
        return false;
    }
    emit(c, OP_NEW_ARRAY);
    for i in count {
        let a = p.lists[start + i];
        if p.nodes[a].k == N_SPREAD {
            compile_expr(c, p, es, p.nodes[a].a);
            emit(c, OP_ARRAY_SPREAD);
        } else {
            compile_expr(c, p, es, a);
            emit(c, OP_ARRAY_PUSH);
        }
    }
    return true;
}

// Compile a callee leaving [fn, this] on the stack.
recursive fn compile_callee(c: Cs&, p: const Ps&, es: Es&, callee: i64) {
    let x = unparen(p, callee);
    let n = p.nodes[x];
    if n.k == N_DOT {
        if p.nodes[n.a].k == N_SUPER {
            emit_load_name(c, es, A_HOME_PSEUDO);
            emit_this(c, es);
            emit1(c, OP_STR, n.b);
            emit(c, OP_GET_SUPER);
            emit_this(c, es);
            return;
        }
        compile_expr(c, p, es, n.a);
        if n.f == 1 { record_chain(c, emit_jnullish(c, 0)); }
        mark_at(c, n.end - es.strs[n.b].len);
        emit1(c, OP_GET_METHOD, n.b);
        return;
    }
    if n.k == N_INDEX {
        if p.nodes[n.a].k == N_SUPER {
            emit_load_name(c, es, A_HOME_PSEUDO);
            emit_this(c, es);
            compile_expr(c, p, es, n.b);
            emit(c, OP_GET_SUPER);
            emit_this(c, es);
            return;
        }
        compile_expr(c, p, es, n.a);
        if n.f == 1 { record_chain(c, emit_jnullish(c, 0)); }
        compile_expr(c, p, es, n.b);
        emit(c, OP_GET_ELEM_KEEP);
        emit(c, OP_SWAP);
        return;
    }
    if n.k == N_IDENT && c.withs > 0 {
        let mark = with_try(c, n.a, WITH_CALL);
        load_plain(c, n.a);
        emit(c, OP_UNDEF);
        with_end(c, mark);
        return;
    }
    compile_expr(c, p, es, callee);
    emit(c, OP_UNDEF);
}

fn record_chain(c: Cs&, at: i64) {
    c.chain_lists.push(at);
}

recursive fn compile_call(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let callee = unparen(p, n.a);
    if p.nodes[callee].k == N_SUPER {
        // super(...args)
        emit_load_name(c, es, A_FN_PSEUDO);
        emit_load_name(c, es, A_NEWTARGET_PSEUDO);
        if compile_args(c, p, es, n.b, n.c) { emit(c, OP_SUPER_CALL_SPREAD); }
        else { emit1(c, OP_SUPER_CALL, n.c); }
        // bind this
        let hops, slot, b = resolve(c, A_THIS_PSEUDO);
        if b >= 0 { emit2(c, OP_INIT_THIS, hops, slot); }
        // run field initializers
        emit(c, OP_DUP);
        emit_load_name(c, es, A_FN_PSEUDO);
        emit(c, OP_SWAP);
        emit(c, OP_INIT_FIELDS);
        return;
    }
    compile_callee(c, p, es, n.a);
    // stack: fn this
    if n.f == 1 {
        // optional call: check fn (below this)
        emit(c, OP_SWAP);
        record_chain(c, emit_jnullish(c, 1));
        emit(c, OP_SWAP);
    }
    let spread = compile_args(c, p, es, n.b, n.c);
    if p.nodes[callee].k == N_DOT { mark_at(c, p.nodes[callee].end - es.strs[p.nodes[callee].b].len); } else { mark_at(c, n.pos); }
    if spread { emit(c, OP_CALL_SPREAD); } else { emit1(c, OP_CALL, n.c); }
}

recursive fn compile_template(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    // quasis a..a+b, exprs c..c+d
    let q0 = p.lists[n.a];
    emit1(c, OP_STR, p.nodes[q0].a);
    for i in n.d {
        compile_expr(c, p, es, p.lists[n.c + i]);
        emit(c, OP_TO_STRING);
        emit(c, OP_ADD);
        let q = p.lists[n.a + i + 1];
        if es.strs[p.nodes[q].a].len > 0 {
            emit1(c, OP_STR, p.nodes[q].a);
            emit(c, OP_ADD);
        }
    }
}

recursive fn compile_expr(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    if id < 0 { emit(c, OP_UNDEF); return; }
    let n = p.nodes[id];
    match n.k {
        N_NUM => { if n.a >= 0 { emit1(c, OP_CONST, const_big(es, n.a)); } else { emit1(c, OP_CONST, const_num(es, n.n)); } },
        N_STR => { emit1(c, OP_STR, n.a); },
        N_NULL => { emit(c, OP_NULL); },
        N_TRUE => { emit(c, OP_TRUE); },
        N_FALSE => { emit(c, OP_FALSE); },
        N_UNDEF_LIT => { emit(c, OP_UNDEF); },
        N_PAREN => { compile_expr(c, p, es, n.a); },
        N_TEMPLATE => { compile_template(c, p, es, id); },
        N_TAGGED => {
            compile_callee(c, p, es, n.a);
            let t = p.nodes[n.b];
            // first argument: template object
            // encode strings: push cooked/raw atoms list via template object op
            emit(c, OP_NEW_ARRAY);
            for i in t.b {
                let q = p.lists[t.a + i];
                if p.nodes[q].f == 1 { emit(c, OP_UNDEF); } else { emit1(c, OP_STR, p.nodes[q].a); }
                emit(c, OP_ARRAY_PUSH);
            }
            emit(c, OP_NEW_ARRAY);
            for i in t.b {
                let q = p.lists[t.a + i];
                emit1(c, OP_STR, p.nodes[q].b);
                emit(c, OP_ARRAY_PUSH);
            }
            c.has_template_site = true;
            emit(c, OP_TEMPLATE_OBJ);
            for i in t.d { compile_expr(c, p, es, p.lists[t.c + i]); }
            emit1(c, OP_CALL, t.d + 1);
        },
        N_REGEX => { emit2(c, OP_REGEX, n.a, n.b); },
        N_IDENT => {
            if n.a == A_UNDEFINED && c.withs == 0 {
                let hops, slot, b = resolve(c, n.a);
                if b < 0 { emit(c, OP_UNDEF); return; }
            }
            mark_at(c, n.pos);
            emit_load_name(c, es, n.a);
        },
        N_THIS => { emit_this(c, es); },
        N_NEW_TARGET => { emit_load_name(c, es, A_NEWTARGET_PSEUDO); },
        N_SUPER => { cs_error(c, "'super' keyword unexpected here"); emit(c, OP_UNDEF); },
        N_ARRAY => {
            emit(c, OP_NEW_ARRAY);
            for i in n.b {
                let e = p.lists[n.a + i];
                if e < 0 { emit(c, OP_ARRAY_HOLE); continue; }
                if p.nodes[e].k == N_SPREAD {
                    compile_expr(c, p, es, p.nodes[e].a);
                    emit(c, OP_ARRAY_SPREAD);
                } else {
                    compile_expr(c, p, es, e);
                    emit(c, OP_ARRAY_PUSH);
                }
            }
        },
        N_OBJECT => { compile_object(c, p, es, id); },
        N_FUNC => {
            let t = compile_function(c, p, es, n.a);
            emit1(c, OP_CLOSURE, t);
        },
        N_CLASS => { compile_class(c, p, es, id, -1); },
        N_UNARY => { compile_unary(c, p, es, id); },
        N_UPDATE => { compile_update(c, p, es, id); },
        N_BINARY => {
            if n.a == BOP_IN && p.nodes[n.b].k == N_STR && es.strs[p.nodes[n.b].a].len > 0 && str_units(es, p.nodes[n.b].a)[0] == ('#' as u16) {
                // #priv in obj
                compile_expr(c, p, es, n.c);
                emit1(c, OP_HAS_PRIVATE, p.nodes[n.b].a);
                return;
            }
            compile_expr(c, p, es, n.b);
            compile_expr(c, p, es, n.c);
            emit(c, binop(n.a));
        },
        N_LOGICAL => {
            compile_expr(c, p, es, n.b);
            var op = OP_JF_KEEP;
            if n.a == P_OROR { op = OP_JT_KEEP; }
            if n.a == P_QQ { op = OP_JNN_KEEP; }
            let j = emit_jump(c, op);
            compile_expr(c, p, es, n.c);
            patch(c, j);
        },
        N_ASSIGN => { compile_assign(c, p, es, id); },
        N_COND => {
            compile_expr(c, p, es, n.a);
            let jf = emit_jump(c, OP_JF);
            compile_expr(c, p, es, n.b);
            let je = emit_jump(c, OP_JMP);
            patch(c, jf);
            compile_expr(c, p, es, n.c);
            patch(c, je);
        },
        N_CALL => { compile_call(c, p, es, id); },
        N_NEW => {
            compile_expr(c, p, es, n.a);
            let spread = compile_args(c, p, es, n.b, n.c);
            mark_at(c, n.pos);
            if spread { emit(c, OP_NEW_SPREAD); } else { emit1(c, OP_NEW, n.c); }
        },
        N_DOT => {
            if p.nodes[n.a].k == N_SUPER {
                emit_load_name(c, es, A_HOME_PSEUDO);
                emit_this(c, es);
                emit1(c, OP_STR, n.b);
                emit(c, OP_GET_SUPER);
                return;
            }
            compile_expr(c, p, es, n.a);
            if n.f == 1 { record_chain(c, emit_jnullish(c, 0)); }
            mark_at(c, n.end - es.strs[n.b].len);
            emit1(c, OP_GET_PROP, n.b);
        },
        N_INDEX => {
            if p.nodes[n.a].k == N_SUPER {
                emit_load_name(c, es, A_HOME_PSEUDO);
                emit_this(c, es);
                compile_expr(c, p, es, n.b);
                emit(c, OP_GET_SUPER);
                return;
            }
            compile_expr(c, p, es, n.a);
            if n.f == 1 { record_chain(c, emit_jnullish(c, 0)); }
            compile_expr(c, p, es, n.b);
            emit(c, OP_GET_ELEM);
        },
        N_CHAIN => {
            let mark = c.chain_lists.len;
            compile_expr(c, p, es, n.a);
            let target = here(c);
            for i in mark..c.chain_lists.len { patch_to(c, c.chain_lists[i], target); }
            c.chain_lists.resize(mark, 0);
        },
        N_SEQ => {
            for i in n.b {
                if i > 0 { emit(c, OP_POP); }
                compile_expr(c, p, es, p.lists[n.a + i]);
            }
        },
        N_AWAIT => {
            compile_expr(c, p, es, n.a);
            emit(c, OP_AWAIT);
        },
        N_YIELD => {
            if n.f == 1 { compile_yield_star(c, p, es, n.a); }
            else {
                compile_expr(c, p, es, n.a);
                if (c.fctx[c.fctx.len - 1].flags & FN_ASYNC) != 0 { emit(c, OP_AWAIT); }
                emit(c, OP_YIELD);
            }
        },
        N_SPREAD => { cs_error(c, "Unexpected spread"); emit(c, OP_UNDEF); },
        _ => { cs_error(c, "Unsupported expression"); emit(c, OP_UNDEF); },
    }
}

recursive fn compile_yield_star(c: Cs&, p: const Ps&, es: Es&, x: i64) {
    // iter = GetIterator(x); received = undefined;
    // loop { r = iter.next(received); if r.done break r.value; received = yield r.value }
    let async_gen = (c.fctx[c.fctx.len - 1].flags & FN_ASYNC) != 0;
    compile_expr(c, p, es, x);
    if async_gen { emit(c, OP_GET_ASYNC_ITER); } else { emit(c, OP_GET_ITER); }
    emit(c, OP_UNDEF);
    let top = here(c);
    // stack: iter next received -> iter next result
    emit(c, OP_DELEGATE_YIELD);
    if async_gen { emit(c, OP_AWAIT); }
    emit(c, OP_CHECK_OBJ);
    emit(c, OP_DUP);
    emit1(c, OP_GET_PROP, A_DONE);
    let jdone = emit_jump(c, OP_JT);
    emit1(c, OP_GET_PROP, A_VALUE);
    emit(c, OP_YIELD);
    // stack: iter next received
    emit1(c, OP_JMP, top);
    patch(c, jdone);
    emit1(c, OP_GET_PROP, A_VALUE);
    emit(c, OP_ROT3);
    emit(c, OP_POP);
    emit(c, OP_POP);
}

recursive fn compile_object(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    emit(c, OP_NEW_OBJECT);
    for i in n.b {
        let pr = p.lists[n.a + i];
        let pn = p.nodes[pr];
        if pn.c == PK_SPREAD {
            compile_expr(c, p, es, pn.b);
            emit(c, OP_SPREAD_OBJ);
            continue;
        }
        let computed = (pn.f & PF_COMPUTED) != 0;
        let key = pn.a;
        if pn.c == PK_GET || pn.c == PK_SET {
            compile_key(c, p, es, key, computed);
            let t = compile_function(c, p, es, p.nodes[pn.b].a);
            emit1(c, OP_CLOSURE, t);
            emit(c, OP_SET_HOME_OBJ_K);
            var kind = 1;
            if pn.c == PK_SET { kind = 2; }
            emit2(c, OP_DEFINE_ACCESSOR, kind, 1);
            continue;
        }
        if !computed && p.nodes[key].k == N_STR && str_eq_ascii(es, p.nodes[key].a, "__proto__") && pn.d != 1 && (pn.f & PF_SHORTHAND) == 0 {
            compile_expr(c, p, es, pn.b);
            emit(c, OP_SET_PROTO_LIT);
            continue;
        }
        if !computed && p.nodes[key].k == N_STR {
            if pn.d == 1 {
                let t = compile_function(c, p, es, p.nodes[pn.b].a);
                emit1(c, OP_CLOSURE, t);
                emit(c, OP_SET_HOME_OBJ);
            } else {
                compile_named(c, p, es, pn.b, p.nodes[key].a);
            }
            emit1(c, OP_DEFINE_FIELD, p.nodes[key].a);
            continue;
        }
        compile_key(c, p, es, key, computed);
        if pn.d == 1 {
            let t = compile_function(c, p, es, p.nodes[pn.b].a);
            emit1(c, OP_CLOSURE, t);
            emit(c, OP_SET_HOME_OBJ_K);
        } else {
            compile_expr(c, p, es, pn.b);
            if anon_fn(p, pn.b) { emit(c, OP_SET_FN_NAME); }
        }
        emit(c, OP_DEFINE_ELEM);
    }
}
const OP_SET_HOME_OBJ: i64 = 140;   // obj fn -> obj fn (home = obj)
const OP_SET_HOME_OBJ_K: i64 = 141; // obj key fn -> obj key fn
const OP_SET_PROTO_LIT: i64 = 142;  // obj proto -> obj

recursive fn compile_key(c: Cs&, p: const Ps&, es: Es&, key: i64, computed: bool) {
    if computed {
        compile_expr(c, p, es, key);
        emit(c, OP_TO_KEY);
        return;
    }
    let k = p.nodes[key];
    if k.k == N_NUM {
        var s: i64 = 0;
        if k.a >= 0 { let b = big_parse(es, k.a); s = big_text(es, b, 10); } else { s = num_to_str(es, k.n); }
        emit1(c, OP_STR, intern(es, s));
        return;
    }
    emit1(c, OP_STR, k.a);
}

recursive fn compile_unary(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let op = n.a;
    if op == 200 {
        // typeof: undeclared identifiers do not throw
        let x = unparen(p, n.b);
        if p.nodes[x].k == N_IDENT {
            let hops, slot, b = resolve(c, p.nodes[x].a);
            if b < 0 {
                let mark = with_try(c, p.nodes[x].a, WITH_LOAD);
                if c.with_jumps.len == mark { emit1(c, OP_TYPEOF_GLOBAL, p.nodes[x].a); return; }
                // a name of no with object: its type is there already
                emit1(c, OP_TYPEOF_GLOBAL, p.nodes[x].a);
                let j = emit_jump(c, OP_JMP);
                with_end(c, mark);
                emit(c, OP_TYPEOF);
                patch(c, j);
                return;
            }
        }
        compile_expr(c, p, es, n.b);
        emit(c, OP_TYPEOF);
        return;
    }
    if op == 202 {
        let x = unparen(p, n.b);
        let xn = p.nodes[x];
        if xn.k == N_DOT {
            compile_expr(c, p, es, xn.a);
            emit1(c, OP_DEL_PROP, xn.b);
            return;
        }
        if xn.k == N_INDEX {
            compile_expr(c, p, es, xn.a);
            compile_expr(c, p, es, xn.b);
            emit(c, OP_DEL_ELEM);
            return;
        }
        if xn.k == N_IDENT {
            let hops, slot, b = resolve(c, xn.a);
            let mark = with_try(c, xn.a, WITH_DELETE);
            if b < 0 { emit1(c, OP_DEL_VAR, xn.a); } else { emit(c, OP_FALSE); }
            with_end(c, mark);
            return;
        }
        if xn.k == N_CHAIN {
            compile_expr(c, p, es, n.b);
            emit(c, OP_POP);
            emit(c, OP_TRUE);
            return;
        }
        compile_expr(c, p, es, n.b);
        emit(c, OP_POP);
        emit(c, OP_TRUE);
        return;
    }
    compile_expr(c, p, es, n.b);
    match op {
        P_MINUS => emit(c, OP_NEG),
        P_PLUS => emit(c, OP_PLUS),
        P_BANG => emit(c, OP_NOT),
        P_TILDE => emit(c, OP_BNOT),
        201 => { emit(c, OP_POP); emit(c, OP_UNDEF); },
        _ => {},
    }
}

// Reference handling for assignment targets.
// kind 0 ident, 1 dot, 2 index, 3 super dot/index
recursive fn compile_ref_prepare(c: Cs&, p: const Ps&, es: Es&, target: i64) -> i64 {
    let x = unparen(p, target);
    let n = p.nodes[x];
    if n.k == N_IDENT { return 0; }
    if n.k == N_DOT {
        if p.nodes[n.a].k == N_SUPER {
            emit_load_name(c, es, A_HOME_PSEUDO);
            emit_this(c, es);
            emit1(c, OP_STR, n.b);
            return 3;
        }
        compile_expr(c, p, es, n.a);
        return 1;
    }
    if n.k == N_INDEX {
        if p.nodes[n.a].k == N_SUPER {
            emit_load_name(c, es, A_HOME_PSEUDO);
            emit_this(c, es);
            compile_expr(c, p, es, n.b);
            emit(c, OP_TO_KEY);
            return 3;
        }
        compile_expr(c, p, es, n.a);
        compile_expr(c, p, es, n.b);
        emit(c, OP_TO_KEY);
        return 2;
    }
    cs_error(c, "Invalid assignment target");
    return 0;
}
// Read current value keeping the reference parts on the stack.
fn compile_ref_get(c: Cs&, p: const Ps&, es: Es&, target: i64, kind: i64) {
    let x = unparen(p, target);
    let n = p.nodes[x];
    if kind == 0 { emit_load_name(c, es, n.a); return; }
    if kind == 1 { emit(c, OP_DUP); emit1(c, OP_GET_PROP, n.b); return; }
    if kind == 2 { emit(c, OP_DUP2); emit(c, OP_GET_ELEM); return; }
    // super: home this key
    emit(c, OP_DUP3);
    emit(c, OP_GET_SUPER);
}
const OP_DUP3: i64 = 143;
// Store top value into reference (consuming reference parts), leaving value.
fn compile_ref_set(c: Cs&, p: const Ps&, es: Es&, target: i64, kind: i64) {
    let x = unparen(p, target);
    let n = p.nodes[x];
    if kind == 0 { emit_store_name(c, es, n.a, false); return; }
    if kind == 1 { emit1(c, OP_SET_PROP, n.b); return; }
    if kind == 2 { emit(c, OP_SET_ELEM); return; }
    emit(c, OP_SET_SUPER);
}

recursive fn compile_update(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let prefix = n.f == 1;
    var op = OP_INC;
    if n.a == P_DEC { op = OP_DEC; }
    let kind = compile_ref_prepare(c, p, es, n.b);
    compile_ref_get(c, p, es, n.b, kind);
    emit(c, OP_TO_NUMERIC);
    if prefix {
        emit(c, op);
        compile_ref_set(c, p, es, n.b, kind);
        return;
    }
    // postfix: keep old value below the reference
    // stack: ref... old
    if kind == 0 {
        emit(c, OP_DUP);
        emit(c, op);
        compile_ref_set(c, p, es, n.b, kind);
        emit(c, OP_POP);
        return;
    }
    if kind == 1 {
        // obj old -> old obj old+1
        emit(c, OP_DUP);      // obj old old
        emit(c, OP_ROT3);     // old obj old
        emit(c, op);          // old obj new
        compile_ref_set(c, p, es, n.b, kind); // old new
        emit(c, OP_POP);
        return;
    }
    if kind == 2 {
        // obj key old -> old obj key new
        emit(c, OP_DUP);      // obj key old old
        emit(c, OP_ROT4);     // old obj key old
        emit(c, op);
        compile_ref_set(c, p, es, n.b, kind);
        emit(c, OP_POP);
        return;
    }
    // super: home this key old
    emit(c, OP_DUP);
    emit(c, OP_ROT5);
    emit(c, op);
    compile_ref_set(c, p, es, n.b, kind);
    emit(c, OP_POP);
}
const OP_ROT5: i64 = 144; // a b c d e -> e a b c d

recursive fn compile_assign(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let op = n.a;
    let target = n.b;
    let tk = p.nodes[unparen(p, target)].k;
    if op == 0 && (tk == N_ARRAY_PAT || tk == N_OBJ_PAT) {
        compile_expr(c, p, es, n.c);
        emit(c, OP_DUP);
        compile_pattern(c, p, es, target, 0);
        return;
    }
    let kind = compile_ref_prepare(c, p, es, target);
    if op == 0 {
        var name: i64 = -1;
        if kind == 0 { name = p.nodes[unparen(p, target)].a; }
        compile_named(c, p, es, n.c, name);
        compile_ref_set(c, p, es, target, kind);
        return;
    }
    compile_ref_get(c, p, es, target, kind);
    if op == P_ANDAND || op == P_OROR || op == P_QQ {
        var jop = OP_JF_KEEP;
        if op == P_OROR { jop = OP_JT_KEEP; }
        if op == P_QQ { jop = OP_JNN_KEEP; }
        let j = emit_jump(c, jop);
        var name: i64 = -1;
        if kind == 0 { name = p.nodes[unparen(p, target)].a; }
        compile_named(c, p, es, n.c, name);
        compile_ref_set(c, p, es, target, kind);
        let je = emit_jump(c, OP_JMP);
        patch(c, j);
        // short-circuit: drop reference parts under value
        if kind == 1 { emit(c, OP_SWAP); emit(c, OP_POP); }
        if kind == 2 { emit(c, OP_ROT3); emit(c, OP_POP); emit(c, OP_POP); }
        if kind == 3 { emit(c, OP_ROT4); emit(c, OP_POP); emit(c, OP_POP); emit(c, OP_POP); }
        patch(c, je);
        return;
    }
    compile_expr(c, p, es, n.c);
    emit(c, binop(op));
    compile_ref_set(c, p, es, target, kind);
}

// Destructure the value on top of stack into pattern; mode 0 assign,
// 1 declare var/let (init), 2 const (init). Consumes the value.
recursive fn compile_pattern(c: Cs&, p: const Ps&, es: Es&, pat: i64, mode: i64) {
    let x = unparen(p, pat);
    let n = p.nodes[x];
    if n.k == N_IDENT {
        if mode == 0 { emit_store_name(c, es, n.a, false); }
        else { emit_store_name(c, es, n.a, true); }
        emit(c, OP_POP);
        return;
    }
    if n.k == N_ASSIGN_PAT {
        // value; if undefined use default
        emit(c, OP_DUP);
        emit(c, OP_UNDEF);
        emit(c, OP_SEQ);
        let j = emit_jump(c, OP_JF);
        emit(c, OP_POP);
        var name: i64 = -1;
        if p.nodes[unparen(p, n.a)].k == N_IDENT { name = p.nodes[unparen(p, n.a)].a; }
        compile_named(c, p, es, n.b, name);
        patch(c, j);
        compile_pattern(c, p, es, n.a, mode);
        return;
    }
    if n.k == N_ARRAY_PAT {
        emit(c, OP_GET_ITER);
        // stack: iter next
        for i in n.b {
            let e = p.lists[n.a + i];
            if e < 0 {
                emit(c, OP_ITER_VALUE);
                emit(c, OP_POP);
                continue;
            }
            if p.nodes[e].k == N_REST {
                emit(c, OP_ITER_REST);
                compile_pattern_target(c, p, es, p.nodes[e].a, mode);
                continue;
            }
            emit(c, OP_ITER_VALUE);
            compile_pattern_target(c, p, es, e, mode);
        }
        emit(c, OP_ITER_CLOSE);
        return;
    }
    if n.k == N_OBJ_PAT {
        emit(c, OP_CHECK_OBJ);
        var nkeys = 0;
        let has_rest = n.b > 0 && p.nodes[p.lists[n.a + n.b - 1]].c == PK_SPREAD;
        for i in n.b {
            let pr = p.lists[n.a + i];
            let pn = p.nodes[pr];
            if pn.c == PK_SPREAD {
                // stack: src k1..kn
                emit1(c, OP_COPY_REST, nkeys);
                compile_pattern_target(c, p, es, pn.b, mode);
                return;
            }
            let computed = (pn.f & PF_COMPUTED) != 0;
            if has_rest {
                // keep keys on stack under the source: src k... -> we need src on top
                compile_key(c, p, es, pn.a, computed);
                // stack: src k1..ki ; bring src up
                emit1(c, OP_PICK, nkeys + 1);
                emit1(c, OP_PICK, 1);
                emit(c, OP_GET_ELEM);
                compile_pattern_target(c, p, es, pn.b, mode);
                nkeys += 1;
            } else {
                emit(c, OP_DUP);
                if !computed && p.nodes[pn.a].k == N_STR {
                    emit1(c, OP_GET_PROP, p.nodes[pn.a].a);
                } else {
                    compile_key(c, p, es, pn.a, computed);
                    emit(c, OP_GET_ELEM);
                }
                compile_pattern_target(c, p, es, pn.b, mode);
            }
        }
        emit(c, OP_POP);
        return;
    }
    if n.k == N_DOT || n.k == N_INDEX {
        // assignment target member: value on stack
        let kind = compile_ref_prepare(c, p, es, x);
        // stack: value ref... -> rotate value to top
        if kind == 1 { emit(c, OP_SWAP); }
        else if kind == 2 { emit(c, OP_ROT3); emit(c, OP_ROT3); }
        else if kind == 3 { emit(c, OP_ROT4); emit(c, OP_ROT4); emit(c, OP_ROT4); }
        compile_ref_set(c, p, es, x, kind);
        emit(c, OP_POP);
        return;
    }
    cs_error(c, "Invalid destructuring target");
    emit(c, OP_POP);
}
const OP_PICK: i64 = 145; // n: push copy of stack[sp-1-n]

recursive fn compile_pattern_target(c: Cs&, p: const Ps&, es: Es&, t: i64, mode: i64) {
    compile_pattern(c, p, es, t, mode);
}

// ---------------------------------------------------------------------------
// Statements

fn push_target(c: Cs&, label: i64, kind: i64, is_loop: bool) -> i64 {
    let id = c.targets.len;
    c.targets.push(Target { label: label, kind: kind, brk: -1, cont: -1, cont_pc: -1, fin_node: -1, is_loop: is_loop, scope: c.cur_scope });
    return id;
}

// Emit cleanup for leaving targets above index `to` (exclusive).
recursive fn emit_unwind(c: Cs&, p: const Ps&, es: Es&, to: i64, keep_iter: bool) {
    var i = c.targets.len - 1;
    let fmark = c.fctx[c.fctx.len - 1].targets_mark;
    while i > to && i >= fmark {
        let t = c.targets[i];
        if t.kind == 3 {
            emit(c, OP_TRY_POP);
            if t.fin_node >= 0 {
                // compile finally inline with targets truncated so nested
                // jumps inside finally don't re-run it
                // in the scope of the try statement: inner ones are popped by now
                let inner = c.cur_scope;
                c.cur_scope = t.scope;
                compile_finally_inline(c, p, es, t.fin_node, i);
                c.cur_scope = inner;
            }
        } else if t.kind == 8 {
            emit(c, OP_TRY_POP);
        } else if t.kind == 4 {
            emit(c, OP_POP_ENV);
        } else if t.kind == 5 {
            emit(c, OP_TRY_POP);
            emit(c, OP_ITER_CLOSE);
        } else if t.kind == 9 {
            emit(c, OP_TRY_POP);
            emit_async_close(c);
        } else if t.kind == 6 || t.kind == 7 {
            emit(c, OP_POP);
        }
        i -= 1;
    }
}
fn emit_async_close(c: Cs&) {
    emit(c, OP_ASYNC_CLOSE);
    emit(c, OP_AWAIT);
    emit(c, OP_POP);
}
recursive fn compile_finally_inline(c: Cs&, p: const Ps&, es: Es&, fin: i64, at: i64) {
    // Temporarily hide targets at and above `at` while compiling finally.
    let mark = c.targets.len;
    let hb = c.hidden.len;
    for j in at..mark { c.hidden.push(c.targets[j]); }
    c.targets.resize(at, Target { label: -1, kind: 0, brk: -1, cont: -1, cont_pc: -1, fin_node: -1, is_loop: false });
    compile_stmt(c, p, es, fin);
    for j in hb..c.hidden.len { c.targets.push(c.hidden[j]); }
    c.hidden.resize(hb, Target { label: -1, kind: 0, brk: -1, cont: -1, cont_pc: -1, fin_node: -1, is_loop: false });
}

fn find_break(c: const Cs&, label: i64) -> i64 {
    var i = c.targets.len - 1;
    let fmark = c.fctx[c.fctx.len - 1].targets_mark;
    while i >= fmark {
        let t = c.targets[i];
        if label < 0 {
            if t.kind == 0 || t.kind == 1 { return i; }
        } else if t.label == label && (t.kind == 0 || t.kind == 1 || t.kind == 2) { return i; }
        i -= 1;
    }
    return -1;
}
fn find_continue(c: const Cs&, label: i64) -> i64 {
    var i = c.targets.len - 1;
    let fmark = c.fctx[c.fctx.len - 1].targets_mark;
    while i >= fmark {
        let t = c.targets[i];
        if t.kind == 0 && (label < 0 || t.label == label) { return i; }
        i -= 1;
    }
    return -1;
}

recursive fn compile_block_list(c: Cs&, p: const Ps&, es: Es&, start: i64, count: i64) {
    for i in count {
        let st = p.lists[start + i];
        if p.nodes[st].k == N_FUNC_DECL { continue; } // hoisted
        compile_stmt(c, p, es, st);
    }
}

// Enter a block scope for a statement list; returns true if env pushed.
recursive fn enter_block(c: Cs&, p: const Ps&, es: Es&, start: i64, count: i64) -> bool {
    if !has_lexical(p, start, count) {
        push_scope(c, false, false);
        return false;
    }
    let s = push_scope(c, false, true);
    collect_lexical(c, p, start, count, s, true);
    emit1(c, OP_PUSH_ENV, 0);
    let at = c.code.len - 1;
    push_target(c, -1, 4, false);
    // patch env size after (scope may grow)
    c.names.push(c.nfns);
    c.names.push(at);
    c.names.push(s);
    hoist_functions(c, p, es, start, count);
    return true;
}
fn leave_block(c: Cs&, pushed: bool) {
    if pushed {
        c.targets.pop();
        // patch PUSH_ENV size
        let s = c.names.pop();
        let at = c.names.pop();
        // without functions in the block nothing can hold on to its variables
        if c.names.pop() == c.nfns { emit(c, OP_DROP_ENV); } else { emit(c, OP_POP_ENV); }
        c.code[at] = c.scopes[s].nslots;
    }
    pop_scope(c);
}

recursive fn compile_stmt(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    if id < 0 { return; }
    let n = p.nodes[id];
    match n.k {
        N_EXPR => {
            compile_expr(c, p, es, n.a);
            emit(c, OP_POP);
        },
        N_VAR => { compile_var(c, p, es, id); },
        N_FUNC_DECL => {},
        N_CLASS_DECL => {
            let cn = p.nodes[n.a];
            compile_class(c, p, es, n.a, cn.a);
            emit_store_name(c, es, cn.a, true);
            emit(c, OP_POP);
        },
        N_RETURN => {
            let fl = c.fctx[c.fctx.len - 1].flags;
            if n.a >= 0 { compile_expr(c, p, es, n.a); } else { emit(c, OP_UNDEF); }
            if (fl & FN_ASYNC) != 0 && (fl & FN_GEN) != 0 && n.a >= 0 { emit(c, OP_AWAIT); }
            if needs_unwind(c) {
                emit(c, OP_SET_RET);
                emit_unwind(c, p, es, c.fctx[c.fctx.len - 1].targets_mark - 1, false);
                emit(c, OP_RETURN_RET);
            } else {
                emit(c, OP_RETURN);
            }
        },
        N_IF => {
            compile_expr(c, p, es, n.a);
            let jf = emit_jump(c, OP_JF);
            compile_stmt(c, p, es, n.b);
            if n.c >= 0 {
                let je = emit_jump(c, OP_JMP);
                patch(c, jf);
                compile_stmt(c, p, es, n.c);
                patch(c, je);
            } else {
                patch(c, jf);
            }
        },
        N_BLOCK => {
            let pushed = enter_block(c, p, es, n.a, n.b);
            compile_block_list(c, p, es, n.a, n.b);
            leave_block(c, pushed);
        },
        N_EMPTY, N_DEBUGGER => {},
        N_THROW => {
            compile_expr(c, p, es, n.a);
            mark_at(c, n.pos);
            emit(c, OP_THROW);
        },
        N_WITH => {
            compile_expr(c, p, es, n.a);
            emit(c, OP_TO_OBJECT);
            let s = push_scope(c, false, true);
            c.scopes[s].over = true;
            c.scopes[s].nslots = 1;
            emit1(c, OP_PUSH_ENV, 1);
            push_target(c, -1, 4, false);
            emit2(c, OP_SET_VAR, 0, 0);
            emit(c, OP_POP);
            c.withs += 1;
            compile_stmt(c, p, es, n.b);
            c.withs -= 1;
            c.targets.pop();
            emit(c, OP_POP_ENV);
            pop_scope(c);
        },
        N_WHILE => { compile_while(c, p, es, id, -1); },
        N_DO => { compile_do(c, p, es, id, -1); },
        N_FOR => { compile_for(c, p, es, id, -1); },
        N_FOR_IN, N_FOR_OF => { compile_for_in_of(c, p, es, id, -1); },
        N_LABELED => { compile_labeled(c, p, es, id); },
        N_BREAK => {
            let t = find_break(c, n.a);
            if t < 0 { cs_error(c, "Illegal break statement"); return; }
            emit_unwind(c, p, es, t, false);
            let j = emit_jump(c, OP_JMP);
            c.targets[t].brk = plist_add(c, c.targets[t].brk, j);
        },
        N_CONTINUE => {
            let t = find_continue(c, n.a);
            if t < 0 { cs_error(c, "Illegal continue statement"); return; }
            emit_unwind(c, p, es, t, true);
            let j = emit_jump(c, OP_JMP);
            c.targets[t].cont = plist_add(c, c.targets[t].cont, j);
        },
        N_TRY => { compile_try(c, p, es, id); },
        N_SWITCH => { compile_switch(c, p, es, id, -1); },
        _ => { cs_error(c, "Unsupported statement"); },
    }
}

fn needs_unwind(c: const Cs&) -> bool {
    let fmark = c.fctx[c.fctx.len - 1].targets_mark;
    for i in fmark..c.targets.len {
        let k = c.targets[i].kind;
        if k == 3 || (k >= 5 && k <= 9) { return true; }
    }
    return false;
}

recursive fn compile_var(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    for i in n.c {
        let d = p.lists[n.b + i];
        let dn = p.nodes[d];
        if dn.b < 0 {
            if n.a == 0 { continue; } // var x;
            emit(c, OP_UNDEF);
        } else {
            var name: i64 = -1;
            if p.nodes[dn.a].k == N_IDENT { name = p.nodes[dn.a].a; }
            compile_named(c, p, es, dn.b, name);
        }
        var mode: i64 = 1;
        if n.a == 2 { mode = 2; }
        compile_pattern(c, p, es, dn.a, mode);
    }
}

recursive fn compile_labeled(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let body = n.b;
    let bk = p.nodes[body].k;
    if bk == N_WHILE { compile_while(c, p, es, body, n.a); return; }
    if bk == N_DO { compile_do(c, p, es, body, n.a); return; }
    if bk == N_FOR { compile_for(c, p, es, body, n.a); return; }
    if bk == N_FOR_IN || bk == N_FOR_OF { compile_for_in_of(c, p, es, body, n.a); return; }
    if bk == N_SWITCH { compile_switch(c, p, es, body, n.a); return; }
    let t = push_target(c, n.a, 2, false);
    compile_stmt(c, p, es, body);
    plist_patch(c, c.targets[t].brk, here(c));
    c.targets.pop();
}

recursive fn compile_while(c: Cs&, p: const Ps&, es: Es&, id: i64, label: i64) {
    let n = p.nodes[id];
    let t = push_target(c, label, 0, true);
    let top = here(c);
    compile_expr(c, p, es, n.a);
    let jf = emit_jump(c, OP_JF);
    compile_stmt(c, p, es, n.b);
    plist_patch(c, c.targets[t].cont, top);
    emit1(c, OP_JMP, top);
    patch(c, jf);
    plist_patch(c, c.targets[t].brk, here(c));
    c.targets.pop();
}

recursive fn compile_do(c: Cs&, p: const Ps&, es: Es&, id: i64, label: i64) {
    let n = p.nodes[id];
    let t = push_target(c, label, 0, true);
    let top = here(c);
    compile_stmt(c, p, es, n.a);
    plist_patch(c, c.targets[t].cont, here(c));
    compile_expr(c, p, es, n.b);
    emit1(c, OP_JT, top);
    plist_patch(c, c.targets[t].brk, here(c));
    c.targets.pop();
}

// Recognize a reduction only when the entire emitted test and body are
// accounted for. The original code stays available for every side exit.
fn same_var(code: const i64[:], a: i64, b: i64) -> bool {
    return code[a + 1] == code[b + 1] && code[a + 2] == code[b + 2];
}
// A term is a literal, a local or an array indexed by the loop variable, optionally
// followed by an own-field read. Return the next opcode, or -1 on mismatch.
fn reduction_term(code: const i64[:], i: i64, acc: i64) -> i64 {
    if i + 2 <= code.len && code[i] == OP_CONST { return i + 2; }
    if i + 3 > code.len || code[i] != OP_GET_VAR { return -1; }
    if same_var(code, i, acc) { return -1; }
    if i + 7 > code.len || code[i + 3] != OP_GET_VAR || code[i + 6] != OP_GET_ELEM { return i + 3; }
    if same_var(code, i, 0) || !same_var(code, i + 3, 0) { return -1; }
    if i + 9 <= code.len && code[i + 7] == OP_GET_PROP { return i + 9; }
    return i + 7;
}
// A failed strict comparison must go directly to the single increment.
// The matching branch stays ordinary bytecode: it can run arbitrary JS,
// including changing the list or index before the next iteration.
fn scan_operand(c: const Cs&, top: i64, jf: i64, hops: i64, slot: i64) -> i64 {
    let code = c.code[fn_start(c) + top..];
    if code.len < 23 || jf != fn_start(c) + top + 10 ||
       code[0] != OP_GET_VAR || code[1] != hops || code[2] != slot ||
       code[3] != OP_GET_VAR || same_var(code, 0, 3) ||
       code[6] != OP_GET_PROP || code[7] != A_LENGTH || code[8] != OP_LT || code[9] != OP_JF { return -1; }
    var a: i64 = 11;
    var needle: i64 = 18;
    if code[a] != OP_GET_VAR || !same_var(code, a, 3) || code[a + 3] != OP_GET_VAR || !same_var(code, a + 3, 0) {
        needle = 11;
        a = if code[needle] == OP_CONST { 13 } else { 14 };
    }
    if code[a] != OP_GET_VAR || !same_var(code, a, 3) || code[a + 3] != OP_GET_VAR ||
       !same_var(code, a + 3, 0) || code[a + 6] != OP_GET_ELEM { return -1; }
    if code[needle] != OP_CONST && (code[needle] != OP_GET_VAR || same_var(code, needle, 0)) { return -1; }
    let test: i64 = if code[needle] == OP_CONST { 20 } else { 21 };
    if code.len < test + 3 || code[test] != OP_SEQ || code[test + 1] != OP_JF || code[test + 2] != here(c) { return -1; }
    return top + needle;
}
fn lower_reduction(c: const Cs&, es: Es&, top: i64, jf: i64, hops: i64, slot: i64) -> i64 {
    let code = c.code[fn_start(c) + top..];
    if code.len < 19 || code[0] != OP_GET_VAR || code[1] != hops || code[2] != slot { return -1; }
    var i: i64 = 3;
    if code[i] == OP_CONST { i += 2; }
    else if code[i] == OP_GET_VAR {
        if same_var(code, i, 0) { return -1; }
        i += 3;
        if code[i] == OP_GET_PROP && code[i + 1] == A_LENGTH { i += 2; }
    } else { return -1; }
    if fn_start(c) + top + i + 2 != jf || code[i] != OP_LT || code[i + 1] != OP_JF { return -1; }
    let acc = i + 3;
    if code[acc] != OP_GET_VAR || same_var(code, acc, 0) { return -1; }
    let left = acc + 3;
    var right: i64 = -1;
    var term_op: i64 = 0;
    i = reduction_term(code, left, acc);
    if i < 0 || i >= code.len { return -1; }
    if code[i] == OP_GET_VAR || code[i] == OP_CONST {
        right = top + i;
        i = reduction_term(code, i, acc);
        if i < 0 || i >= code.len || code[i] < OP_ADD || code[i] > OP_DIV { return -1; }
        term_op = code[i];
        i += 1;
    }
    if i + 5 != code.len || code[i] < OP_ADD || code[i] > OP_DIV || code[i + 1] != OP_SET_VAR ||
        !same_var(code, i + 1, acc) || code[i + 4] != OP_POP { return -1; }
    if code[3] == OP_GET_VAR && same_var(code, 3, acc) { return -1; }
    let plan = es.reductions.len;
    es.reductions.push(Reduction { top: top, limit: top + 3, acc: top + acc,
        left: top + left, right: right, exit: top + acc - 1, term_op: term_op, acc_op: code[i] });
    return plan;
}

recursive fn compile_for(c: Cs&, p: const Ps&, es: Es&, id: i64, label: i64) {
    let n = p.nodes[id];
    var pushed = false;
    let init = n.a;
    var lexical = false;
    let fns = c.nfns;
    if init >= 0 && p.nodes[init].k == N_VAR && p.nodes[init].a != 0 {
        lexical = true;
        let s = push_scope(c, false, true);
        let in_ = p.nodes[init];
        for i in in_.c {
            var kind = BK_LET;
            if in_.a == 2 { kind = BK_CONST; }
            collect_pattern_names(c, p, p.nodes[p.lists[in_.b + i]].a, s, kind);
        }
        emit1(c, OP_PUSH_ENV, c.scopes[s].nslots);
        push_target(c, -1, 4, false);
        pushed = true;
    }
    if init >= 0 {
        if p.nodes[init].k == N_VAR { compile_var(c, p, es, init); }
        else { compile_expr(c, p, es, init); emit(c, OP_POP); }
    }
    let t = push_target(c, label, 0, true);
    let top = here(c);
    var jf: i64 = -1;
    if n.b >= 0 {
        compile_expr(c, p, es, n.b);
        jf = emit_jump(c, OP_JF);
    }
    compile_stmt(c, p, es, n.d);
    plist_patch(c, c.targets[t].cont, here(c));
    // A closure can retain the old binding. Keep the environment copy in
    // that case and never batch across it.
    var step: i64 = -1;
    var plan: i64 = -1;
    var needle: i64 = -1;
    var down = false;
    let copy = c.code.len;
    if n.c >= 0 {
        let update = p.nodes[n.c];
        if update.k == N_UPDATE && c.withs == 0 && fns == c.nfns {
            let ref = p.nodes[unparen(p, update.b)];
            if ref.k == N_IDENT {
                let hops, slot, binding = resolve(c, ref.a);
                if binding >= 0 && c.binds[binding].kind != BK_CONST && c.binds[binding].kind != BK_IMPORT {
                    down = update.a == P_DEC;
                    if !down && jf >= 0 {
                        plan = lower_reduction(c, es, top, jf, hops, slot);
                        if plan < 0 { needle = scan_operand(c, top, jf, hops, slot); }
                    }
                    step = c.code.len;
                    emit3(c, OP_STEP, hops, slot, 0);
                }
            }
        }
        // An update expression can itself create a closure.
        if lexical && step < 0 { emit(c, OP_COPY_ENV); }
        compile_expr(c, p, es, n.c);
        if lexical && step < 0 && fns == c.nfns { c.code[copy] = OP_NOP; }
        emit(c, OP_POP);
        if step >= 0 {
            let skip = c.code.len - step - 4;
            c.code[step + 3] = if down { -skip } else { skip };
        }
    }
    if n.c < 0 && lexical && fns != c.nfns { emit(c, OP_COPY_ENV); }
    if plan >= 0 { emit1(c, OP_REDUCE, plan); }
    else if needle >= 0 { emit2(c, OP_SCAN, top, needle); }
    else { emit1(c, OP_JMP, top); }
    if jf >= 0 { patch(c, jf); }
    plist_patch(c, c.targets[t].brk, here(c));
    c.targets.pop();
    if pushed {
        if fns == c.nfns { emit(c, OP_DROP_ENV); } else { emit(c, OP_POP_ENV); }
        c.targets.pop();
        pop_scope(c);
    }
}

recursive fn compile_for_in_of(c: Cs&, p: const Ps&, es: Es&, id: i64, label: i64) {
    let n = p.nodes[id];
    let is_of = n.k == N_FOR_OF;
    let is_await = n.f == 1;
    let left = n.a;
    var lexical = false;
    var decl_kind: i64 = -1;
    if p.nodes[left].k == N_VAR {
        decl_kind = p.nodes[left].a;
        if decl_kind != 0 { lexical = true; }
    }
    // Evaluate the iterable (with TDZ scope for lexical names; skipped).
    compile_expr(c, p, es, n.b);
    if is_of {
        if is_await { emit(c, OP_GET_ASYNC_ITER); } else { emit(c, OP_GET_ITER); }
    } else { emit(c, OP_FOR_IN); }
    var kind = 6;
    if is_of { kind = if is_await { 9 } else { 5 }; }
    var jcatch: i64 = -1;
    if is_of { jcatch = emit_jump(c, OP_TRY_PUSH); }
    push_target(c, -1, kind, false);
    let t = push_target(c, label, 0, true);
    let top = here(c);
    var jdone: i64 = -1;
    if is_of {
        if is_await {
            emit(c, OP_ASYNC_ITER_STEP);
            emit(c, OP_AWAIT);
            // stack: iter next result
            emit(c, OP_DUP);
            emit1(c, OP_GET_PROP, A_DONE);
            let jnd = emit_jump(c, OP_JF);
            emit(c, OP_POP);
            jdone = emit_jump(c, OP_JMP);
            patch(c, jnd);
            emit1(c, OP_GET_PROP, A_VALUE);
            emit(c, OP_AWAIT_PROMISE);
        } else {
            jdone = emit_jump(c, OP_ITER_STEP);
        }
    } else {
        jdone = emit_jump(c, OP_FOR_IN_NEXT);
    }
    // stack: ... value
    let body_pc = here(c);
    var pushed = false;
    if lexical {
        let s = push_scope(c, false, true);
        let ln = p.nodes[left];
        var bk = BK_LET;
        if decl_kind == 2 { bk = BK_CONST; }
        collect_pattern_names(c, p, p.nodes[p.lists[ln.b]].a, s, bk);
        emit1(c, OP_PUSH_ENV, c.scopes[s].nslots);
        push_target(c, -1, 4, false);
        pushed = true;
    }
    if p.nodes[left].k == N_VAR {
        let ln = p.nodes[left];
        let d = p.lists[ln.b];
        var mode: i64 = 1;
        if decl_kind == 2 { mode = 2; }
        compile_pattern(c, p, es, p.nodes[d].a, mode);
    } else {
        compile_pattern(c, p, es, left, 0);
    }
    compile_stmt(c, p, es, n.c);
    if pushed {
        emit(c, OP_POP_ENV);
        c.targets.pop();
        pop_scope(c);
    }
    let cont_pc = here(c);
    emit1(c, OP_JMP, top);
    plist_patch(c, c.targets[t].cont, cont_pc);
    // iteration finished: iterator exhausted, just drop it
    patch(c, jdone);
    if is_of { emit(c, OP_TRY_POP); emit(c, OP_POP); emit(c, OP_POP); } else { emit(c, OP_POP); }
    let jend = emit_jump(c, OP_JMP);
    // break: close the iterator
    plist_patch(c, c.targets[t].brk, here(c));
    if is_of {
        emit(c, OP_TRY_POP);
        if is_await { emit_async_close(c); } else { emit(c, OP_ITER_CLOSE); }
        let jover = emit_jump(c, OP_JMP);
        // an error in the body: close the iterator too
        patch(c, jcatch);
        emit1(c, OP_LOOP_CATCH, body_pc);
        if is_await {
            let jfailed = emit_jump(c, OP_CATCH_PUSH);
            emit1(c, OP_PICK, 2);
            emit1(c, OP_PICK, 2);
            emit_async_close(c);
            emit(c, OP_TRY_POP);
            let jthrow = emit_jump(c, OP_JMP);
            patch(c, jfailed);
            emit(c, OP_POP);
            patch(c, jthrow);
            emit(c, OP_THROW);
        } else { emit(c, OP_CLOSE_THROW); }
        patch(c, jover);
    } else { emit(c, OP_POP); }
    patch(c, jend);
    c.targets.pop();
    c.targets.pop();
}

recursive fn compile_switch(c: Cs&, p: const Ps&, es: Es&, id: i64, label: i64) {
    let n = p.nodes[id];
    compile_expr(c, p, es, n.a);
    // lexical scope across all case bodies
    let mark = p.stk.len;
    var has_lex = false;
    for i in n.c {
        let cn = p.nodes[p.lists[n.b + i]];
        if has_lexical(p, cn.b, cn.c) { has_lex = true; }
    }
    var pushed = false;
    if has_lex {
        let s = push_scope(c, false, true);
        for i in n.c {
            let cn = p.nodes[p.lists[n.b + i]];
            collect_lexical(c, p, cn.b, cn.c, s, true);
        }
        emit1(c, OP_PUSH_ENV, c.scopes[s].nslots);
        push_target(c, -1, 4, false);
        pushed = true;
        for i in n.c {
            let cn = p.nodes[p.lists[n.b + i]];
            hoist_functions(c, p, es, cn.b, cn.c);
        }
    } else {
        push_scope(c, false, false);
        for i in n.c {
            let cn = p.nodes[p.lists[n.b + i]];
            hoist_functions(c, p, es, cn.b, cn.c);
        }
    }
    push_target(c, -1, 7, false); // discriminant on stack
    let t = push_target(c, label, 1, false);
    // dispatch
    let jb = c.jstack.len;
    var default_idx: i64 = -1;
    for i in n.c {
        let cn = p.nodes[p.lists[n.b + i]];
        if cn.a < 0 { default_idx = i; c.jstack.push(-1); continue; }
        emit(c, OP_DUP);
        compile_expr(c, p, es, cn.a);
        emit(c, OP_SEQ);
        let j = emit_jump(c, OP_JT);
        c.jstack.push(j);
    }
    let jdefault = emit_jump(c, OP_JMP);
    for i in n.c {
        let cn = p.nodes[p.lists[n.b + i]];
        if c.jstack[jb + i] >= 0 { let j = c.jstack[jb + i]; patch(c, j); }
        if i == default_idx { patch(c, jdefault); }
        compile_block_list(c, p, es, cn.b, cn.c);
    }
    if default_idx < 0 { patch(c, jdefault); }
    c.jstack.resize(jb);
    plist_patch(c, c.targets[t].brk, here(c));
    c.targets.pop();
    c.targets.pop();
    emit(c, OP_POP);
    if pushed {
        emit(c, OP_POP_ENV);
        c.targets.pop();
    }
    pop_scope(c);
    let _m = mark;
}

recursive fn compile_try(c: Cs&, p: const Ps&, es: Es&, id: i64) {
    let n = p.nodes[id];
    let blk_node = n.a;
    let param = n.b;
    let handler = n.c;
    let fin = n.d;
    var jfin_handler: i64 = -1;
    var tfin: i64 = -1;
    if fin >= 0 {
        jfin_handler = emit_jump(c, OP_TRY_PUSH);
        tfin = push_target(c, -1, 3, false);
        c.targets[tfin].fin_node = fin;
    }
    if handler >= 0 {
        let jcatch = emit_jump(c, OP_CATCH_PUSH);
        push_target(c, -1, 8, false);
        compile_stmt(c, p, es, blk_node);
        c.targets.pop();
        emit(c, OP_TRY_POP);
        let jover = emit_jump(c, OP_JMP);
        patch(c, jcatch);
        // exception on stack
        if param >= 0 {
            let s = push_scope(c, false, true);
            collect_pattern_names(c, p, param, s, BK_CATCH);
            emit1(c, OP_PUSH_ENV, c.scopes[s].nslots);
            push_target(c, -1, 4, false);
            compile_pattern(c, p, es, param, 1);
            compile_stmt(c, p, es, handler);
            emit(c, OP_POP_ENV);
            c.targets.pop();
            pop_scope(c);
        } else {
            emit(c, OP_POP);
            compile_stmt(c, p, es, handler);
        }
        patch(c, jover);
    } else {
        compile_stmt(c, p, es, blk_node);
    }
    if fin >= 0 {
        c.targets.pop();
        emit(c, OP_TRY_POP);
        compile_stmt(c, p, es, fin);
        let jend = emit_jump(c, OP_JMP);
        patch(c, jfin_handler);
        // exception on stack: run finally then rethrow
        compile_stmt(c, p, es, fin);
        emit(c, OP_THROW);
        patch(c, jend);
    }
}

// ---------------------------------------------------------------------------
// Functions and classes

// Does the function (excluding nested non-arrow functions) reference a name?
recursive fn uses_name(p: const Ps&, es: const Es&, id: i64, name: i64) -> bool {
    if id < 0 { return false; }
    let n = p.nodes[id];
    if n.k == N_IDENT { return n.a == name; }
    if n.k == N_FUNC || n.k == N_FUNC_DECL {
        let fr = p.funcs[n.a];
        if (fr.flags & FN_ARROW) == 0 { return false; }
        for i in fr.nparams { if uses_name(p, es, p.lists[fr.params + i], name) { return true; } }
        if fr.expr >= 0 { return uses_name(p, es, fr.expr, name); }
        for i in fr.nbody { if uses_name(p, es, p.lists[fr.body + i], name) { return true; } }
        return false;
    }
    if n.k == N_CLASS {
        if uses_name(p, es, n.b, name) { return true; }
        // computed keys evaluated in outer scope
        for i in n.d {
            let m = p.nodes[p.lists[n.c + i]];
            if (m.f & 2) != 0 && uses_name(p, es, m.a, name) { return true; }
        }
        return false;
    }
    // generic traversal over child fields by kind
    match n.k {
        N_NUM, N_STR, N_REGEX, N_THIS, N_SUPER, N_NEW_TARGET, N_NULL, N_TRUE, N_FALSE, N_UNDEF_LIT, N_EMPTY, N_DEBUGGER, N_BREAK, N_CONTINUE => { return false; },
        N_TEMPLATE => {
            for i in n.d { if uses_name(p, es, p.lists[n.c + i], name) { return true; } }
            return false;
        },
        N_TAGGED => { return uses_name(p, es, n.a, name) || uses_name(p, es, n.b, name); },
        N_ARRAY, N_ARRAY_PAT, N_SEQ, N_OBJECT, N_OBJ_PAT, N_BLOCK => {
            for i in n.b { if uses_name(p, es, p.lists[n.a + i], name) { return true; } }
            return false;
        },
        N_PROP => { return uses_name(p, es, n.a, name) || uses_name(p, es, n.b, name) || (n.c == PK_SHORTHAND_INIT && uses_name(p, es, n.d, name)); },
        N_CALL, N_NEW => {
            if uses_name(p, es, n.a, name) { return true; }
            for i in n.c { if uses_name(p, es, p.lists[n.b + i], name) { return true; } }
            return false;
        },
        N_VAR => {
            for i in n.c { if uses_name(p, es, p.lists[n.b + i], name) { return true; } }
            return false;
        },
        N_SWITCH => {
            if uses_name(p, es, n.a, name) { return true; }
            for i in n.c { if uses_name(p, es, p.lists[n.b + i], name) { return true; } }
            return false;
        },
        N_CASE => {
            if uses_name(p, es, n.a, name) { return true; }
            for i in n.c { if uses_name(p, es, p.lists[n.b + i], name) { return true; } }
            return false;
        },
        N_UNARY, N_UPDATE => { return uses_name(p, es, n.b, name); },
        N_BINARY, N_LOGICAL, N_ASSIGN => { return uses_name(p, es, n.b, name) || uses_name(p, es, n.c, name); },
        N_DOT => { return uses_name(p, es, n.a, name); },
        N_LABELED => { return uses_name(p, es, n.b, name); },
        N_FOR => { return uses_name(p, es, n.a, name) || uses_name(p, es, n.b, name) || uses_name(p, es, n.c, name) || uses_name(p, es, n.d, name); },
        N_TRY => { return uses_name(p, es, n.a, name) || uses_name(p, es, n.b, name) || uses_name(p, es, n.c, name) || uses_name(p, es, n.d, name); },
        _ => { return uses_name(p, es, n.a, name) || uses_name(p, es, n.b, name) || uses_name(p, es, n.c, name); },
    }
}

recursive fn uses_kind(p: const Ps&, id: i64, kind: i64) -> bool {
    if id < 0 { return false; }
    let n = p.nodes[id];
    if n.k == kind { return true; }
    if n.k == N_FUNC || n.k == N_FUNC_DECL {
        let fr = p.funcs[n.a];
        if (fr.flags & FN_ARROW) == 0 { return false; }
        for i in fr.nparams { if uses_kind(p, p.lists[fr.params + i], kind) { return true; } }
        if fr.expr >= 0 { return uses_kind(p, fr.expr, kind); }
        for i in fr.nbody { if uses_kind(p, p.lists[fr.body + i], kind) { return true; } }
        return false;
    }
    if n.k == N_CLASS {
        if uses_kind(p, n.b, kind) { return true; }
        for i in n.d {
            let m = p.nodes[p.lists[n.c + i]];
            if (m.f & 2) != 0 && uses_kind(p, m.a, kind) { return true; }
        }
        return false;
    }
    match n.k {
        N_NUM, N_STR, N_REGEX, N_IDENT, N_NULL, N_TRUE, N_FALSE, N_UNDEF_LIT, N_EMPTY, N_DEBUGGER, N_BREAK, N_CONTINUE => { return false; },
        N_TEMPLATE => {
            for i in n.d { if uses_kind(p, p.lists[n.c + i], kind) { return true; } }
            return false;
        },
        N_TAGGED => { return uses_kind(p, n.a, kind) || uses_kind(p, n.b, kind); },
        N_ARRAY, N_ARRAY_PAT, N_SEQ, N_OBJECT, N_OBJ_PAT, N_BLOCK => {
            for i in n.b { if uses_kind(p, p.lists[n.a + i], kind) { return true; } }
            return false;
        },
        N_PROP => { return uses_kind(p, n.a, kind) || uses_kind(p, n.b, kind) || (n.c == PK_SHORTHAND_INIT && uses_kind(p, n.d, kind)); },
        N_CALL, N_NEW => {
            if uses_kind(p, n.a, kind) { return true; }
            for i in n.c { if uses_kind(p, p.lists[n.b + i], kind) { return true; } }
            return false;
        },
        N_VAR, N_SWITCH, N_CASE => {
            if n.k != N_VAR && uses_kind(p, n.a, kind) { return true; }
            for i in n.c { if uses_kind(p, p.lists[n.b + i], kind) { return true; } }
            return false;
        },
        N_UNARY, N_UPDATE => { return uses_kind(p, n.b, kind); },
        N_BINARY, N_LOGICAL, N_ASSIGN => { return uses_kind(p, n.b, kind) || uses_kind(p, n.c, kind); },
        N_DOT => { return uses_kind(p, n.a, kind); },
        N_LABELED => { return uses_kind(p, n.b, kind); },
        N_FOR, N_TRY => { return uses_kind(p, n.a, kind) || uses_kind(p, n.b, kind) || uses_kind(p, n.c, kind) || uses_kind(p, n.d, kind); },
        _ => { return uses_kind(p, n.a, kind) || uses_kind(p, n.b, kind) || uses_kind(p, n.c, kind); },
    }
}

fn fn_uses(p: const Ps&, es: const Es&, fi: i64, kind: i64, name: i64) -> bool {
    let fr = p.funcs[fi];
    for i in fr.nparams {
        let x = p.lists[fr.params + i];
        if kind > 0 && uses_kind(p, x, kind) { return true; }
        if name >= 0 && uses_name(p, es, x, name) { return true; }
    }
    if fr.expr >= 0 {
        if kind > 0 && uses_kind(p, fr.expr, kind) { return true; }
        if name >= 0 && uses_name(p, es, fr.expr, name) { return true; }
    }
    for i in fr.nbody {
        let x = p.lists[fr.body + i];
        if kind > 0 && uses_kind(p, x, kind) { return true; }
        if name >= 0 && uses_name(p, es, x, name) { return true; }
    }
    return false;
}

// Compile a function record into a template; returns template id.
recursive fn compile_function(c: Cs&, p: const Ps&, es: Es&, fi: i64) -> i64 {
    let fr = p.funcs[fi];
    let t = es.tmpls.len;
    es.tmpls.push(Tmpl { world: es.compile_world });
    var tf: i64 = 0;
    if (fr.flags & FN_ARROW) != 0 { tf = tf | TF_ARROW; }
    if (fr.flags & FN_ASYNC) != 0 { tf = tf | TF_ASYNC; }
    if (fr.flags & FN_GEN) != 0 { tf = tf | TF_GEN; }
    if (fr.flags & FN_CTOR) != 0 { tf = tf | TF_CTOR; }
    if (fr.flags & FN_DERIVED) != 0 { tf = tf | TF_DERIVED; }
    if (fr.flags & (FN_METHOD | FN_GETTER | FN_SETTER)) != 0 && (fr.flags & FN_CTOR) == 0 { tf = tf | TF_METHOD; }
    let parent_strict = c.fctx.len > 0 && (es.tmpls[c.fctx[c.fctx.len - 1].tmpl].flags & TF_STRICT) != 0;
    if (fr.flags & FN_STRICT) != 0 || parent_strict || (fr.flags & (FN_METHOD | FN_CTOR)) != 0 { tf = tf | TF_STRICT; }
    let mark = c.code.len;
    let marks = c.mark_pc.len;
    c.nfns += 1;
    c.fctx.push(FnCtx { fi: fi, code_mark: mark, scope: -1, targets_mark: c.targets.len, tmpl: t, flags: fr.flags, inner: c.nfns });
    es.tmpls[t].flags = tf as i32;
    let arrow = (fr.flags & FN_ARROW) != 0;
    let s = push_scope(c, true, true);
    c.scopes[s].arrow = arrow;
    c.fctx[c.fctx.len - 1].scope = s;
    // pseudo bindings
    if !arrow {
        let b_this = declare(c, s, A_THIS_PSEUDO, BK_PSEUDO);
        es.tmpls[t].this_slot = c.binds[b_this].slot as i32;
        let b_nt = declare(c, s, A_NEWTARGET_PSEUDO, BK_PSEUDO);
        es.tmpls[t].newtarget_slot = c.binds[b_nt].slot as i32;
        let b_home = declare(c, s, A_HOME_PSEUDO, BK_PSEUDO);
        es.tmpls[t].home_slot = c.binds[b_home].slot as i32;
        let b_fn = declare(c, s, A_FN_PSEUDO, BK_PSEUDO);
        es.tmpls[t].func_slot = c.binds[b_fn].slot as i32;
        if fn_uses(p, es, fi, 0, A_ARGUMENTS) {
            let b_args = declare(c, s, A_ARGUMENTS, BK_VAR);
            es.tmpls[t].args_slot = c.binds[b_args].slot as i32;
        }
    }
    // self-name for named function expressions
    if (fr.flags & FN_EXPR) != 0 && fr.name >= 0 {
        let b_self = declare(c, s, fr.name, BK_FUNC);
        es.tmpls[t].self_slot = c.binds[b_self].slot as i32;
    }
    // Distinct simple parameters occupy a consecutive range. A duplicate
    // name or a collision with a pseudo binding must keep the normal prologue.
    let first_param = c.scopes[s].nslots;
    var direct = fr.nparams == fr.length;
    for i in fr.nparams {
        let x = p.lists[fr.params + i];
        if p.nodes[x].k != N_IDENT { direct = false; }
        collect_pattern_names(c, p, x, s, BK_PARAM);
    }
    if c.scopes[s].nslots - first_param != fr.nparams { direct = false; }
    if direct { es.tmpls[t].param_start = first_param as i32; }
    // vars & function-level lexicals
    if (fr.flags & FN_MODULE_BODY) == 0 {
        for i in fr.nbody { collect_vars(c, p, es, p.lists[fr.body + i], s); }
        collect_lexical(c, p, fr.body, fr.nbody, s, true);
    }
    if fr.nparams > 0 && fn_uses(p, es, fi, 0, A_ARGUMENTS) && es.tmpls[t].args_slot < 0 && !arrow {
        let b_args = declare(c, s, A_ARGUMENTS, BK_VAR);
        es.tmpls[t].args_slot = c.binds[b_args].slot as i32;
    }
    // Destructuring, defaults, rest or aliased slots need bytecode.
    if !direct { for i in fr.nparams {
        let x = p.lists[fr.params + i];
        if p.nodes[x].k == N_REST {
            emit1(c, OP_REST_ARGS, i);
            compile_pattern(c, p, es, p.nodes[x].a, 1);
        } else {
            emit1(c, OP_ARG, i);
            compile_pattern(c, p, es, x, 1);
        }
    } }
    if (fr.flags & FN_CTOR) != 0 && (fr.flags & FN_DERIVED) == 0 && c.fctx.len >= 1 {
        // base constructor: initialize fields
        emit_load_name(c, es, A_FN_PSEUDO);
        emit_this(c, es);
        emit(c, OP_INIT_FIELDS);
    }
    if (fr.flags & FN_GEN) != 0 { emit(c, OP_GEN_START); }
    if (fr.flags & FN_MODULE_BODY) == 0 { hoist_functions(c, p, es, fr.body, fr.nbody); }
    if fr.expr >= 0 {
        compile_expr(c, p, es, fr.expr);
        emit(c, OP_RETURN);
    } else {
        compile_block_list(c, p, es, fr.body, fr.nbody);
        emit(c, OP_RET_UNDEF);
    }
    pop_scope(c);
    // move code into es.code
    let start = code_done(c, es, mark, marks);
    if c.fctx[c.fctx.len - 1].inner == c.nfns && (tf & (TF_ASYNC | TF_GEN)) == 0 { es.tmpls[t].flags = es.tmpls[t].flags | TF_CLOSED as i32; }
    c.fctx.pop();
    es.tmpls[t].code_start = start;
    es.tmpls[t].code_len = es.code.len - start;
    es.tmpls[t].nparams = fr.length as i32;
    es.tmpls[t].nslots = c.scopes[s].nslots as i32;
    es.tmpls[t].name = fr.name as i32;
    es.tmpls[t].src_start = fr.src_start;
    es.tmpls[t].src_end = fr.src_end;
    return t;
}

// Class: leaves constructor on the stack.
recursive fn compile_class(c: Cs&, p: const Ps&, es: Es&, id: i64, name: i64) {
    let n = p.nodes[id];
    // class scope with inner name binding
    let s = push_scope(c, false, true);
    var inner_name: i64 = -1;
    if n.a >= 0 { inner_name = declare(c, s, n.a, BK_CONST); }
    emit1(c, OP_PUSH_ENV, c.scopes[s].nslots);
    push_target(c, -1, 4, false);
    var has_fields = false;
    var ctor_m: i64 = -1;
    for i in n.d {
        let m = p.nodes[p.lists[n.c + i]];
        if m.c == CM_FIELD && (m.f & 1) == 0 { has_fields = true; }
        if m.d == 1 { ctor_m = p.lists[n.c + i]; }
    }
    if n.b >= 0 { compile_expr(c, p, es, n.b); }
    var ctor_t: i64 = -1;
    if ctor_m >= 0 {
        ctor_t = compile_function(c, p, es, p.nodes[p.nodes[ctor_m].b].a);
    } else {
        ctor_t = default_ctor(c, es, n.b >= 0, has_fields);
        c.nfns += 1;
    }
    var nm = name;
    if n.a >= 0 { nm = n.a; }
    if nm < 0 { nm = A_EMPTY; }
    es.tmpls[ctor_t].name = nm as i32;
    es.tmpls[ctor_t].src_start = (n.n as i64);
    es.tmpls[ctor_t].src_end = p.nodes[id].end + p.base;
    var has_super: i64 = 0;
    if n.b >= 0 { has_super = 1; }
    emit3(c, OP_CLASS, ctor_t, has_super, nm);
    // stack: ctor proto
    if inner_name >= 0 {
        emit(c, OP_SWAP);
        emit2(c, OP_SET_VAR, 0, c.binds[inner_name].slot);
        emit(c, OP_SWAP);
    }
    for i in n.d {
        let mi = p.lists[n.c + i];
        let m = p.nodes[mi];
        if m.d == 1 { continue; }
        let is_static = (m.f & 1) != 0;
        let computed = (m.f & 2) != 0;
        var st: i64 = 0;
        if is_static { st = 1; }
        if m.c == CM_STATIC_BLOCK {
            compile_expr(c, p, es, m.b);
            emit(c, OP_CLASS_STATIC_BLOCK);
            continue;
        }
        compile_key(c, p, es, m.a, computed);
        if m.c == CM_FIELD {
            if m.b >= 0 {
                let t = compile_function(c, p, es, p.nodes[m.b].a);
                emit1(c, OP_CLOSURE, t);
            } else {
                emit(c, OP_UNDEF);
            }
            emit1(c, OP_CLASS_FIELD, st);
            continue;
        }
        let t = compile_function(c, p, es, p.nodes[m.b].a);
        emit1(c, OP_CLOSURE, t);
        emit2(c, OP_CLASS_METHOD, m.c, st);
    }
    emit(c, OP_POP); // proto
    emit(c, OP_POP_ENV);
    c.targets.pop();
    pop_scope(c);
}
const OP_CLASS_STATIC_BLOCK: i64 = 146; // ctor proto fn -> ctor proto

fn default_ctor(c: Cs&, es: Es&, derived: bool, has_fields: bool) -> i64 {
    let t = es.tmpls.len;
    var flags = TF_CTOR | TF_STRICT;
    if derived { flags = flags | TF_DERIVED; }
    es.tmpls.push(Tmpl { flags: flags as i32 });
    let start = es.code.len;
    // slots: this, newtarget, home, fn
    es.tmpls[t].this_slot = 0;
    es.tmpls[t].newtarget_slot = 1;
    es.tmpls[t].home_slot = 2;
    es.tmpls[t].func_slot = 3;
    es.tmpls[t].nslots = 4;
    if derived {
        code_push(es, OP_DEFAULT_SUPER);
    } else {
        code_push(es, OP_GET_VAR); code_push(es, 0); code_push(es, 3);
        code_push(es, OP_GET_VAR); code_push(es, 0); code_push(es, 0);
        code_push(es, OP_INIT_FIELDS);
    }
    code_push(es, OP_RET_UNDEF);
    es.tmpls[t].code_start = start;
    es.tmpls[t].code_len = es.code.len - start;
    return t;
}
const OP_DEFAULT_SUPER: i64 = 147; // derived default ctor: super(...arguments), init fields

// Compile a whole script (global code). Returns template id.
fn compile_script(c: Cs&, p: const Ps&, es: Es&, fi: i64, eval_mode: bool) -> i64 {
    c.base = p.base;
    init_compiler_atoms(es);
    let fr = p.funcs[fi];
    let t = es.tmpls.len;
    es.tmpls.push(Tmpl { world: es.compile_world });
    var tf: i64 = 0;
    if (fr.flags & FN_STRICT) != 0 { tf = TF_STRICT; }
    if (fr.flags & FN_ASYNC) != 0 { tf = tf | TF_ASYNC; }
    es.tmpls[t].flags = tf as i32;
    let mark = c.code.len;
    let marks = c.mark_pc.len;
    c.fctx.push(FnCtx { fi: fi, code_mark: mark, scope: -1, targets_mark: c.targets.len, tmpl: t, flags: fr.flags });
    // script scope: names resolve globally
    let s = push_scope(c, true, false);
    c.scopes[s].script = true;
    c.fctx[c.fctx.len - 1].scope = s;
    // declare globals
    let tmp_s = push_scope(c, true, false);
    for i in fr.nbody { collect_vars(c, p, es, p.lists[fr.body + i], tmp_s); }
    var gnames: i64[>..] = [];
    for b in c.binds { if b.scope == tmp_s { gnames.push(b.name); } }
    for g in gnames { emit1(c, OP_DECL_GVAR, g); }
    // lexical top-level declarations become global lexical bindings
    let lex_s = push_scope(c, true, false);
    collect_lexical(c, p, fr.body, fr.nbody, lex_s, false);
    gnames.clear();
    for b in c.binds { if b.scope == lex_s { gnames.push(b.name); } }
    for g in gnames { emit(c, OP_UNDEF); emit1(c, OP_DECL_GLEX, g); }
    pop_scope(c);
    pop_scope(c);
    // function declarations
    for i in fr.nbody {
        let st = p.lists[fr.body + i];
        if p.nodes[st].k != N_FUNC_DECL { continue; }
        let f = p.nodes[st].a;
        let tt = compile_function(c, p, es, f);
        emit1(c, OP_CLOSURE, tt);
        emit2(c, OP_SET_GLOBAL, p.funcs[f].name, 2);
        emit(c, OP_POP);
    }
    // body; the completion value of the last expression statement is returned
    emit(c, OP_UNDEF);
    for i in fr.nbody {
        let st = p.lists[fr.body + i];
        let k = p.nodes[st].k;
        if k == N_FUNC_DECL { continue; }
        if k == N_EXPR {
            emit(c, OP_POP);
            compile_expr(c, p, es, p.nodes[st].a);
        } else {
            compile_stmt(c, p, es, st);
        }
    }
    emit(c, OP_RETURN);
    pop_scope(c);
    let start = code_done(c, es, mark, marks);
    c.fctx.pop();
    es.tmpls[t].code_start = start;
    es.tmpls[t].code_len = es.code.len - start;
    es.tmpls[t].src_start = fr.src_start;
    es.tmpls[t].src_end = fr.src_end;
    let _e = eval_mode;
    return t;
}

// A module becomes a function of (import.meta, import(), namespaces of its
// requests...) that sets up its scope and returns [body, export getters...]:
// the getters work before the body has run, as cyclic imports need.
fn compile_module(c: Cs&, p: const Ps&, es: Es&, fi: i64) -> i64 {
    c.base = p.base;
    init_compiler_atoms(es);
    let fr = p.funcs[fi];
    let t = es.tmpls.len;
    es.tmpls.push(Tmpl { world: es.compile_world });
    es.tmpls[t].flags = TF_STRICT as i32;
    let mark = c.code.len;
    let marks = c.mark_pc.len;
    c.fctx.push(FnCtx { fi: fi, code_mark: mark, scope: -1, targets_mark: c.targets.len, tmpl: t, flags: FN_STRICT });
    let s = push_scope(c, true, true);
    c.fctx[c.fctx.len - 1].scope = s;
    let b_this = declare(c, s, A_THIS_PSEUDO, BK_PSEUDO);
    es.tmpls[t].this_slot = c.binds[b_this].slot as i32;
    let b_nt = declare(c, s, A_NEWTARGET_PSEUDO, BK_PSEUDO);
    es.tmpls[t].newtarget_slot = c.binds[b_nt].slot as i32;
    let b_home = declare(c, s, A_HOME_PSEUDO, BK_PSEUDO);
    es.tmpls[t].home_slot = c.binds[b_home].slot as i32;
    let b_fn = declare(c, s, A_FN_PSEUDO, BK_PSEUDO);
    es.tmpls[t].func_slot = c.binds[b_fn].slot as i32;
    let b_meta = declare(c, s, atom(es, "%meta"), BK_CONST);
    let b_import = declare(c, s, atom(es, "%import"), BK_CONST);
    module_arg(c, 0, c.binds[b_meta].slot);
    module_arg(c, 1, c.binds[b_import].slot);
    let ndeps = p.reqs.len / 2;
    let first = c.scopes[s].nslots;
    c.scopes[s].nslots += ndeps;
    for i in ndeps { module_arg(c, 2 + i, first + i); }
    for m in p.imps {
        let id = c.binds.len;
        c.binds.push(Binding { name: m.local, slot: first + m.dep, kind: BK_IMPORT, scope: s, imported: m.name });
        c.bind_map.insert(pkey(s, m.local), id);
        c.scopes[s].nbind += 1;
    }
    for i in fr.nbody { collect_vars(c, p, es, p.lists[fr.body + i], s); }
    collect_lexical(c, p, fr.body, fr.nbody, s, true);
    hoist_functions(c, p, es, fr.body, fr.nbody);
    emit(c, OP_NEW_ARRAY);
    let body = compile_function(c, p, es, p.funcs.len - 1);
    emit1(c, OP_CLOSURE, body);
    emit(c, OP_ARRAY_PUSH);
    for x in p.exps {
        if x.get < 0 { continue; }
        let g = compile_function(c, p, es, x.get);
        emit1(c, OP_CLOSURE, g);
        emit(c, OP_ARRAY_PUSH);
    }
    emit(c, OP_RETURN);
    pop_scope(c);
    let start = code_done(c, es, mark, marks);
    c.fctx.pop();
    es.tmpls[t].code_start = start;
    es.tmpls[t].code_len = es.code.len - start;
    es.tmpls[t].nslots = c.scopes[s].nslots as i32;
    es.tmpls[t].src_start = fr.src_start;
    es.tmpls[t].src_end = fr.src_end;
    return t;
}
fn module_arg(c: Cs&, i: i64, slot: i64) {
    emit1(c, OP_ARG, i);
    emit2(c, OP_SET_VAR, 0, slot);
    emit(c, OP_POP);
}
