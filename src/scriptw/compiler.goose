namespace sw;
import std;
import scriptw.model;
import scriptw.ast;
import scriptw.parser;
import scriptw.prepare;
import scriptw.resolve;
import scriptw.ir;
import scriptw.lower;
import scriptw.opt;
import scriptw.codegen;

fn compile_dd_worker_js(m: Model&, out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
    var opts = CompileOptions {};
    opts.is_module = true;
    var a = Ast {};
    parse_program(m, a, opts, 0);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    // dd only accepts a self-contained worker. Never run the CLI's
    // filesystem module resolver on a deployed module specifier.
    var has_default = false;
    for stmt in a.stmts {
        if stmt.kind == STMT_IMPORT || stmt.kind == STMT_EXPORT_NAMED {
            out_err.append("Scriptw requires a bundled worker without imports or re-exports");
            return false;
        }
        if stmt.kind == STMT_EXPORT_DEFAULT {
            let decl = a.stmts[stmt.a];
            if has_default || decl.kind != STMT_VAR {
                out_err.append("Scriptw expects one default export expression");
                return false;
            }
            has_default = true;
        }
    }
    if !has_default {
        out_err.append("Scriptw worker must export default { fetch() { ... } }");
        return false;
    }
    let async_entry = prepare_program(m, a);
    // Include expressions in prepared eval and Function sources too.
    for expr in a.exprs {
        if expr.kind == EXPR_IMPORT || expr.kind == EXPR_META {
            out_err.append("Scriptw requires a bundled worker without import() or import.meta");
            return false;
        }
    }
    if async_entry { out_err.append("Scriptw worker cannot use top-level await"); return false; }
    if !m.has_error { ee_empty_constructors(m, a); }
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var r = Res {};
    resolve_program(a, r);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var ir = IrModule {};
    lower_program(m, a, r, ir);
    if m.has_error { model_format_diags(m, out_err); return false; }
    optimize_ir(m, ir, false, false);
    codegen_module(m, ir, out_wasm, false, false, false);
    return true;
}
