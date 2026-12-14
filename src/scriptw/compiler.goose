namespace sw;
import std;
import scriptw.model;
import scriptw.ast;
import scriptw.parser;
import scriptw.early_errors;
import scriptw.resolve;
import scriptw.ir;
import scriptw.lower;
import scriptw.opt;
import scriptw.codegen;

// One-shot helper: compile JS source into a dd-ABI Wasm 3.0 binary!
fn compile_dd_worker_js(src: const u8[:], source_start: i64, out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
    var m = Model {};
    model_init(m);
    m.src.append(src);
    m.src.append("\n;if (!globalThis.__dd_handler || typeof globalThis.__dd_handler.fetch !== 'function') throw new TypeError('missing fetch handler');");
    var opts = CompileOptions {};
    m.source_start = source_start;
    opts.is_module = true;
    var a = Ast {};
    parse_program(m, a, opts);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    // Scriptw currently parses static imports without linking them. Do not
    // silently execute a partially linked worker.
    var has_default = false;
    for stmt in a.stmts {
        if stmt.kind == STMT_IMPORT || stmt.kind == STMT_EXPORT_NAMED {
            out_err.append("Scriptw requires a bundled worker without imports or re-exports");
            return false;
        }
        if stmt.kind == STMT_EXPORT_DEFAULT {
            if has_default || (stmt.flags & SF_EXPORT_STMT) != 0 {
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
    check_early_errors(m, a);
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
    optimize_ir(m, ir);
    codegen_dd_worker(m, ir, out_wasm);
    return true;
}
