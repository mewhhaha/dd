namespace sw;
import std;
import scriptw.model;
import scriptw.modules;
import scriptw.manifest;
import scriptw.ast;
import scriptw.parser;
import scriptw.prepare;
import scriptw.resolve;
import scriptw.ir;
import scriptw.lower;
import scriptw.opt;
import scriptw.codegen;

fn compile_dd_worker_js(m: Model&, worker: const u8[:], modules: const u8[:],
                        out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
    if modules.len == 0 || modules == "[]" {
        m.src.append(worker);
        return compile_single_worker(m, out_wasm, out_err);
    }
    var files = WorkerManifest {};
    if !read_manifest(m, files, worker, modules, out_err) {
        if out_err.len == 0 { out_err.append("invalid Scriptw server module manifest"); }
        return false;
    }
    // Install the Web API prelude before evaluating the entry's dependencies.
    var a = Ast {};
    a.entry_unit = 1;
    parse_program(m, a, CompileOptions {}, 0);
    if !m.has_error { a.entry_await = prepare_program(m, a); }
    if !m.has_error { discover_modules(m, a, "/", files); }
    if !m.has_error && a.units[a.entry_unit].async_graph {
        out_err.append("Scriptw worker cannot use top-level await");
        return false;
    }
    return compile_worker_ast(m, a, out_wasm, out_err);
}

fn compile_single_worker(m: Model&, out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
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
    var alias: i64 = -1;
    var position: i64 = 0;
    for stmt in a.stmts {
        // Vite emits export { handler as default }. A local alias has no
        // source specifier. Never accept a star or an export from a file.
        if stmt.kind == STMT_EXPORT_NAMED && stmt.c < 0 && stmt.b == 2 && a.ids[stmt.a + 1] == ATOM_DEFAULT {
            if has_default { out_err.append("Scriptw expects one default export expression"); return false; }
            alias = a.ids[stmt.a];
            position = stmt.pos;
            has_default = true;
            continue;
        }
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
    if alias >= 0 {
        // Read the binding after all initializers, even when the export
        // list precedes its declaration. parse_program commits the module
        // body as the last list in ids.
        let expr = ast_add_expr(a, ExprNode { kind: EXPR_IDENT, a: alias, pos: position });
        let pat = ast_add_pat(a, PatNode { synthetic_default: true, kind: PAT_IDENT, a: ATOM_DEFAULT, pos: position });
        let index = a.var_decls.len;
        a.var_decls.push(VarDecl { pat: pat, init: expr, pos: position });
        let decl = ast_add_stmt(a, StmtNode { kind: STMT_VAR, a: index, b: 1, flags: VK_CONST, pos: position });
        let handler = ast_add_stmt(a, StmtNode { kind: STMT_EXPORT_DEFAULT, a: decl, flags: SF_EXPORT_STMT, pos: position });
        a.ids.push(handler);
        a.root_len += 1;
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
    return compile_worker_ast(m, a, out_wasm, out_err);
}

fn compile_worker_ast(m: Model&, a: Ast&, out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
    if !m.has_error { ee_empty_constructors(m, a); }
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var r = Res {};
    resolve_program(a, r);
    if !m.has_error { link_modules(m, a, r); }
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var ir = IrModule {};
    lower_program(m, a, r, ir, false);
    if m.has_error { model_format_diags(m, out_err); return false; }
    optimize_ir(m, ir, false, false);
    codegen_module(m, ir, out_wasm, false, false, false, "");
    return true;
}
