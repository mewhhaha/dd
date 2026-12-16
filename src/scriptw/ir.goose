namespace sw;
// Spec & Lowering IR for Scriptw: structured, typed intermediate representation
// sitting between ECMAScript lowering and WebAssembly binary emission.
import std;
import scriptw.model;
import scriptw.ast;
import scriptw.resolve;

// IR opcodes.
const IR_NOP: i64 = 0;
const IR_UNDEF: i64 = 1;
const IR_NULL: i64 = 2;
const IR_BOOL: i64 = 3;         // a = 0/1
const IR_NUM: i64 = 4;          // num = f64
const IR_STR: i64 = 5;          // a = atom
const IR_BIGINT: i64 = 6;       // a = atom
const IR_REGEX: i64 = 7;        // a = pat_atom, b = flags_atom
const IR_TDZ_VAL: i64 = 8;

const IR_POP: i64 = 10;
const IR_DUP: i64 = 11;

const IR_LOCAL_GET: i64 = 15;   // a = local slot
const IR_LOCAL_SET: i64 = 16;   // a = local slot (consumes value)
const IR_LOCAL_TEE: i64 = 17;   // a = local slot (leaves value)
const IR_CELL_NEW: i64 = 18;    // consumes init val -> pushes i64(cell_ptr)
const IR_CELL_GET: i64 = 19;    // a = local slot holding cell ptr -> pushes JSVal
const IR_CELL_SET: i64 = 20;    // a = local slot holding cell ptr, consumes val
const IR_UPVAL_GET: i64 = 21;   // a = upval idx -> pushes JSVal
const IR_UPVAL_SET: i64 = 22;   // a = upval idx, consumes val
const IR_CHECK_TDZ: i64 = 23;   // top JSVal -> checks not TDZ, passes through
const IR_GLOBAL_GET: i64 = 24;  // a = atom
const IR_GLOBAL_SET: i64 = 25;  // a = atom, b = strict (0/1)
const IR_GLOBAL_DECL: i64 = 26; // a = atom (declares var on global if absent)
const IR_GLOBAL_TYPEOF: i64 = 27; // a = atom (returns undefined if missing, never throws)
const IR_GLOBAL_DEL: i64 = 28;  // a = atom -> pushes bool

const IR_THIS: i64 = 30;
const IR_NEW_TARGET: i64 = 31;
const IR_ARG_GET: i64 = 32;     // a = arg index -> pushes JSVal (undefined if oob)
const IR_ARG_COUNT: i64 = 33;   // pushes num(argc)
const IR_REST_ARR: i64 = 34;    // a = start index -> pushes Array of remaining args
const IR_ARGUMENTS_OBJ: i64 = 35; // pushes arguments array-like object

// Operators.
const IR_ADD: i64 = 40;
const IR_SUB: i64 = 41;
const IR_MUL: i64 = 42;
const IR_DIV: i64 = 43;
const IR_MOD: i64 = 44;
const IR_EXP: i64 = 45;
const IR_SHL: i64 = 46;
const IR_SAR: i64 = 47;
const IR_SHR: i64 = 48;
const IR_BAND: i64 = 49;
const IR_BOR: i64 = 50;
const IR_BXOR: i64 = 51;
const IR_EQ: i64 = 52;
const IR_NE: i64 = 53;
const IR_SEQ: i64 = 54;
const IR_SNE: i64 = 55;
const IR_LT: i64 = 56;
const IR_LE: i64 = 57;
const IR_GT: i64 = 58;
const IR_GE: i64 = 59;
const IR_IN: i64 = 60;
const IR_INSTANCEOF: i64 = 61;
const IR_NEG: i64 = 62;
const IR_POS: i64 = 63;
const IR_NOT: i64 = 64;
const IR_BITNOT: i64 = 65;
const IR_TYPEOF: i64 = 66;
const IR_TO_BOOL: i64 = 67;     // JSVal -> i32 (0/1) on Wasm stack (used right before IF/BR_IF)
const IR_IS_NULLISH: i64 = 68;  // JSVal -> i32 (0/1)
const IR_IS_UNDEF: i64 = 69;    // JSVal -> i32 (0/1)
const IR_TO_NUM: i64 = 70;
const IR_TO_STR: i64 = 71;
const IR_INC_VAL: i64 = 72;     // JSVal -> ToNumber(v) + 1
const IR_DEC_VAL: i64 = 73;     // JSVal -> ToNumber(v) - 1

// Objects, arrays, properties, iteration.
const IR_NEW_OBJ: i64 = 80;
const IR_NEW_ARR: i64 = 81;     // a = initial capacity hint
const IR_ARR_PUSH: i64 = 82;    // [arr, val] -> [arr]
const IR_ARR_HOLE: i64 = 83;    // [arr] -> [arr]
const IR_ARR_SPREAD: i64 = 84;  // [arr, iter] -> [arr]
const IR_PROP_GET: i64 = 85;    // a = atom; [obj] -> [val]
const IR_PROP_SET: i64 = 86;    // a = atom, b = strict; [obj, val] -> [val]
const IR_PROP_DEL: i64 = 87;    // a = atom; [obj] -> [bool]
const IR_ELEM_GET: i64 = 88;    // [obj, key] -> [val]
const IR_ELEM_SET: i64 = 89;    // b = strict; [obj, key, val] -> [val]
const IR_ELEM_DEL: i64 = 90;    // [obj, key] -> [bool]
const IR_DEF_PROP: i64 = 91;    // a = atom; [obj, val] -> [obj]
const IR_DEF_ELEM: i64 = 92;    // [obj, key, val] -> [obj]
const IR_DEF_ACCESSOR: i64 = 93;// a = kind (0=get, 1=set); [obj, key, fn] -> [obj]
const IR_OBJ_SPREAD: i64 = 94;  // [dst, src] -> [dst]
const IR_SET_PROTO: i64 = 95;   // [obj, proto] -> [obj]
const IR_GET_PROTO: i64 = 96;   // [obj] -> [proto]
const IR_KEYS_ARR: i64 = 97;    // [obj] -> [arr of enumerable keys]
const IR_ITER_TO_ARR: i64 = 98; // [iterable] -> [array of items]
const IR_ARR_SLICE: i64 = 99;   // a = start_idx; [arr] -> [sub_arr]
const IR_OBJ_REST: i64 = 100;   // [src, excluded_arr] -> [rest_obj]

// Functions, closures, calls, classes.
const IR_CLOSURE: i64 = 105;    // a = ir_func_id (upvalues described in func's upval spec!)
const IR_CALL: i64 = 106;       // a = argc; stack: [callee, this_val, arg0..argN-1] -> [res]
const IR_CALL_SPREAD: i64 = 107;// stack: [callee, this_val, args_arr] -> [res]
const IR_NEW: i64 = 108;        // a = argc; stack: [callee, arg0..argN-1] -> [obj]
const IR_NEW_SPREAD: i64 = 109; // stack: [callee, args_arr] -> [obj]
const IR_CLASS_INIT: i64 = 110; // [ctor_fn, super_val] -> [ctor_fn] (sets prototype inheritance & constructor)
const IR_SUPER_CALL: i64 = 111; // a = argc; stack: [super_ctor, new_target, arg0..argN-1] -> [this_obj]
const IR_SUPER_CALL_SPREAD: i64 = 112; // stack: [super_ctor, new_target, args_arr] -> [this_obj]

// Direct print / WASI fast paths & explicit unsupported dynamic eval.
const IR_PRINT_STR_LIT: i64 = 115; // a = atom (writes literal + '\n' directly via WASI fd_write!)
const IR_PRINT_ARGS: i64 = 116;    // a = argc; prints space-separated args + '\n' -> pushes undef
const IR_UNSUPPORTED_EVAL: i64 = 117; // throws explicit UnsupportedDynamicEval error

// Structured control flow (maps cleanly to Wasm structured blocks & try_table).
const IR_BLOCK: i64 = 120;      // void block
const IR_LOOP: i64 = 121;       // void loop
const IR_IF: i64 = 122;         // consumes i32 cond (void block)
const IR_IF_VAL: i64 = 123;     // consumes i32 cond (result i64)
const IR_ELSE: i64 = 124;
const IR_END: i64 = 125;
const IR_BR: i64 = 126;         // a = relative depth
const IR_BR_IF: i64 = 127;      // a = relative depth; consumes i32 cond
const IR_TRY_BEGIN: i64 = 128;  // a = local slot to store caught JSVal
const IR_TRY_CATCH: i64 = 129;  // transitions from try body to catch body
const IR_TRY_END: i64 = 130;
const IR_THROW: i64 = 131;      // consumes JSVal, throws Wasm tag $js_exn
const IR_THROW_TYPE_ERR: i64 = 132; // a = msg atom
const IR_RETURN: i64 = 133;     // consumes JSVal, returns from function

// Async / Promise helpers.
const IR_AWAIT: i64 = 135;      // [val] -> [unwrapped value]
const IR_PROMISE_RESOLVE: i64 = 136; // [val] -> [promise]
const IR_PROMISE_REJECT: i64 = 137;  // [err] -> [rejected promise]

// Runtime capability flags (bitmask) so unused runtime helpers are never emitted!
const NEED_WASI_WRITE: i64 = 1;
const NEED_WASI_EXIT: i64 = 2;
const NEED_WASI_CLOCK: i64 = 4;
const NEED_HEAP: i64 = 8;
const NEED_STR: i64 = 16;
const NEED_OBJ: i64 = 32;
const NEED_ARR: i64 = 64;
const NEED_FUNC: i64 = 128;
const NEED_EXN: i64 = 256;
const NEED_REALM: i64 = 512;
const NEED_BIGINT: i64 = 1024;
const NEED_REGEX: i64 = 2048;

struct IrOp {
    code: i64 = 0,
    a: i64 = 0,
    b: i64 = 0,
    c: i64 = 0,
    num: f64 = 0.0,
}

struct IrFunc {
    id: i64 = 0,
    name_atom: i64 = -1,
    arity: i64 = 0,
    local_count: i64 = 0,
    upval_start: i64 = 0,
    upval_len: i64 = 0,
    flags: i64 = 0,
    ops_start: i64 = 0,
    ops_len: i64 = 0,
    is_strict: bool = false,
}

root struct IrModule {
    funcs: IrFunc[>..] = [],
    ops: IrOp[>..] = [],
    upvals: UpvalueSpec[>..] = [],
    needs: i64 = 0,
    // Ordered list of static string atoms referenced in the IR (mapped to Wasm data offsets).
    str_atoms: i64[>..] = [],
    atom_to_str_idx: i64[>..] = [],
}

fn ir_emit(ir: IrModule&, code: i64, a: i64, b: i64, c: i64) {
    ir.ops.push(IrOp { code: code, a: a, b: b, c: c, num: 0.0 });
}

fn ir_emit_num(ir: IrModule&, v: f64) {
    ir.ops.push(IrOp { code: IR_NUM, a: 0, b: 0, c: 0, num: v });
}

fn ir_intern_str_atom(ir: IrModule&, m: const Model&, atom: i64) -> i64 {
    if ir.atom_to_str_idx.len < m.atoms.len {
        ir.atom_to_str_idx.resize(m.atoms.len, -1);
    }
    if atom < 0 || atom >= m.atoms.len { return 0; }
    let existing = ir.atom_to_str_idx[atom];
    if existing >= 0 { return existing; }
    let idx = ir.str_atoms.len;
    ir.str_atoms.push(atom);
    ir.atom_to_str_idx[atom] = idx;
    return idx;
}

fn ir_op_name(code: i64) -> const u8[:] {
    if code == IR_NOP { return "nop"; }
    if code == IR_UNDEF { return "undef"; }
    if code == IR_NULL { return "null"; }
    if code == IR_BOOL { return "bool"; }
    if code == IR_NUM { return "num"; }
    if code == IR_STR { return "str"; }
    if code == IR_BIGINT { return "bigint"; }
    if code == IR_REGEX { return "regex"; }
    if code == IR_TDZ_VAL { return "tdz_val"; }
    if code == IR_POP { return "pop"; }
    if code == IR_DUP { return "dup"; }
    if code == IR_LOCAL_GET { return "local.get"; }
    if code == IR_LOCAL_SET { return "local.set"; }
    if code == IR_LOCAL_TEE { return "local.tee"; }
    if code == IR_CELL_NEW { return "cell.new"; }
    if code == IR_CELL_GET { return "cell.get"; }
    if code == IR_CELL_SET { return "cell.set"; }
    if code == IR_UPVAL_GET { return "upval.get"; }
    if code == IR_UPVAL_SET { return "upval.set"; }
    if code == IR_CHECK_TDZ { return "check_tdz"; }
    if code == IR_GLOBAL_GET { return "global.get"; }
    if code == IR_GLOBAL_SET { return "global.set"; }
    if code == IR_GLOBAL_DECL { return "global.decl"; }
    if code == IR_GLOBAL_TYPEOF { return "global.typeof"; }
    if code == IR_GLOBAL_DEL { return "global.del"; }
    if code == IR_THIS { return "this"; }
    if code == IR_NEW_TARGET { return "new.target"; }
    if code == IR_ARG_GET { return "arg.get"; }
    if code == IR_ARG_COUNT { return "arg.count"; }
    if code == IR_REST_ARR { return "rest.arr"; }
    if code == IR_ARGUMENTS_OBJ { return "arguments.obj"; }
    if code == IR_ADD { return "add"; }
    if code == IR_SUB { return "sub"; }
    if code == IR_MUL { return "mul"; }
    if code == IR_DIV { return "div"; }
    if code == IR_MOD { return "mod"; }
    if code == IR_EXP { return "exp"; }
    if code == IR_SHL { return "shl"; }
    if code == IR_SAR { return "sar"; }
    if code == IR_SHR { return "shr"; }
    if code == IR_BAND { return "band"; }
    if code == IR_BOR { return "bor"; }
    if code == IR_BXOR { return "bxor"; }
    if code == IR_EQ { return "eq"; }
    if code == IR_NE { return "ne"; }
    if code == IR_SEQ { return "seq"; }
    if code == IR_SNE { return "sne"; }
    if code == IR_LT { return "lt"; }
    if code == IR_LE { return "le"; }
    if code == IR_GT { return "gt"; }
    if code == IR_GE { return "ge"; }
    if code == IR_IN { return "in"; }
    if code == IR_INSTANCEOF { return "instanceof"; }
    if code == IR_NEG { return "neg"; }
    if code == IR_POS { return "pos"; }
    if code == IR_NOT { return "not"; }
    if code == IR_BITNOT { return "bitnot"; }
    if code == IR_TYPEOF { return "typeof"; }
    if code == IR_TO_BOOL { return "to_bool"; }
    if code == IR_IS_NULLISH { return "is_nullish"; }
    if code == IR_IS_UNDEF { return "is_undef"; }
    if code == IR_TO_NUM { return "to_num"; }
    if code == IR_TO_STR { return "to_str"; }
    if code == IR_INC_VAL { return "inc"; }
    if code == IR_DEC_VAL { return "dec"; }
    if code == IR_NEW_OBJ { return "new_obj"; }
    if code == IR_NEW_ARR { return "new_arr"; }
    if code == IR_ARR_PUSH { return "arr.push"; }
    if code == IR_ARR_HOLE { return "arr.hole"; }
    if code == IR_ARR_SPREAD { return "arr.spread"; }
    if code == IR_PROP_GET { return "prop.get"; }
    if code == IR_PROP_SET { return "prop.set"; }
    if code == IR_PROP_DEL { return "prop.del"; }
    if code == IR_ELEM_GET { return "elem.get"; }
    if code == IR_ELEM_SET { return "elem.set"; }
    if code == IR_ELEM_DEL { return "elem.del"; }
    if code == IR_DEF_PROP { return "def.prop"; }
    if code == IR_DEF_ELEM { return "def.elem"; }
    if code == IR_DEF_ACCESSOR { return "def.accessor"; }
    if code == IR_OBJ_SPREAD { return "obj.spread"; }
    if code == IR_SET_PROTO { return "set_proto"; }
    if code == IR_GET_PROTO { return "get_proto"; }
    if code == IR_KEYS_ARR { return "keys_arr"; }
    if code == IR_ITER_TO_ARR { return "iter_to_arr"; }
    if code == IR_ARR_SLICE { return "arr.slice"; }
    if code == IR_OBJ_REST { return "obj.rest"; }
    if code == IR_CLOSURE { return "closure"; }
    if code == IR_CALL { return "call"; }
    if code == IR_CALL_SPREAD { return "call.spread"; }
    if code == IR_NEW { return "new"; }
    if code == IR_NEW_SPREAD { return "new.spread"; }
    if code == IR_CLASS_INIT { return "class.init"; }
    if code == IR_SUPER_CALL { return "super.call"; }
    if code == IR_SUPER_CALL_SPREAD { return "super.call.spread"; }
    if code == IR_PRINT_STR_LIT { return "print.str_lit"; }
    if code == IR_PRINT_ARGS { return "print.args"; }
    if code == IR_UNSUPPORTED_EVAL { return "unsupported.eval"; }
    if code == IR_BLOCK { return "block"; }
    if code == IR_LOOP { return "loop"; }
    if code == IR_IF { return "if"; }
    if code == IR_IF_VAL { return "if.val"; }
    if code == IR_ELSE { return "else"; }
    if code == IR_END { return "end"; }
    if code == IR_BR { return "br"; }
    if code == IR_BR_IF { return "br_if"; }
    if code == IR_TRY_BEGIN { return "try.begin"; }
    if code == IR_TRY_CATCH { return "try.catch"; }
    if code == IR_TRY_END { return "try.end"; }
    if code == IR_THROW { return "throw"; }
    if code == IR_THROW_TYPE_ERR { return "throw.type_error"; }
    if code == IR_RETURN { return "return"; }
    if code == IR_AWAIT { return "await"; }
    if code == IR_PROMISE_RESOLVE { return "promise.resolve"; }
    if code == IR_PROMISE_REJECT { return "promise.reject"; }
    return "unknown";
}

fn ir_dump(m: const Model&, ir: const IrModule&, out: u8[>..]&) {
    format(out, "; Scriptw IR (needs=", ir.needs, ", funcs=", ir.funcs.len, ", strings=", ir.str_atoms.len, ")\n");
    for f in ir.funcs {
        out.append("func $");
        if f.name_atom >= 0 { out.append(model_atom_bytes(m, f.name_atom)); }
        else if f.id == 0 { out.append("__script_main"); }
        else { format(out, "fn_", f.id); }
        format(out, " (id=", f.id, " arity=", f.arity, " locals=", f.local_count, " upvals=", f.upval_len, ")\n");
        var indent: i64 = 1;
        for i in f.ops_len {
            let op = ir.ops[f.ops_start + i];
            if op.code == IR_END || op.code == IR_ELSE || op.code == IR_TRY_CATCH || op.code == IR_TRY_END {
                if indent > 1 { indent -= 1; }
            }
            for _ in indent { out.append("  "); }
            out.append(ir_op_name(op.code));
            if op.code == IR_NUM {
                format(out, " ", op.num);
            } else if op.code == IR_STR || op.code == IR_GLOBAL_GET || op.code == IR_GLOBAL_SET || op.code == IR_GLOBAL_DECL || op.code == IR_GLOBAL_TYPEOF || op.code == IR_PROP_GET || op.code == IR_PROP_SET || op.code == IR_DEF_PROP || op.code == IR_PRINT_STR_LIT || op.code == IR_BIGINT {
                out.append(" \"");
                out.append(model_atom_bytes(m, op.a));
                out.push('"');
            } else if op.a != 0 || op.b != 0 || op.code == IR_LOCAL_GET || op.code == IR_LOCAL_SET || op.code == IR_BR || op.code == IR_BR_IF || op.code == IR_CALL || op.code == IR_CLOSURE || op.code == IR_BOOL {
                format(out, " ", op.a);
                if op.b != 0 { format(out, " ", op.b); }
            }
            out.push('\n');
            if op.code == IR_BLOCK || op.code == IR_LOOP || op.code == IR_IF || op.code == IR_IF_VAL || op.code == IR_ELSE || op.code == IR_TRY_BEGIN || op.code == IR_TRY_CATCH {
                indent += 1;
            }
        }
        out.append("end\n\n");
    }
}
