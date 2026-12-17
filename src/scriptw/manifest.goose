namespace sw;
import std;
import json;
import base64;
import dd_common;
import scriptw.model;
import scriptw.ast;

// A compile-time virtual filesystem. Paths are atoms, never host filenames.
// Keep binary contents out of the JS parser and the path interner.
struct PrivateFile {
    path: i64,
    format_id: i64,
    start: i64,
    end: i64,
}

root struct WorkerManifest {
    files: PrivateFile[>..] = [],
    bytes: u8[>..] = [],
}

fn manifest_file(files: WorkerManifest&, path: i64, format_id: i64, start: i64) -> bool {
    for f in files.files { if f.path == path { return false; } }
    files.files.push(PrivateFile { path: path, format_id: format_id, start: start, end: files.bytes.len });
    return true;
}

fn read_manifest(m: Model&, files: WorkerManifest&, worker: const u8[:], modules: const u8[:], err: u8[>..]&) -> bool {
    var doc: json::Node[>..] = [];
    var decoded: u8[>..] = [];
    let root, problem = json::parse(modules, doc, decoded);
    if problem.len != 0 { return false; }
    guard root else { return false; }
    if !json_is_arr(root) { return false; }
    files.bytes.append(worker);
    if !manifest_file(files, model_intern(m, "/worker.js"), MODULE_JS, 0) { return false; }
    var item .= root.first;
    while item {
        let path = json::member(item, "path");
        let body = json::member(item, "content_base64");
        guard path else { return false; }
        guard body else { return false; }
        let name, valid_name = json::as_string(path);
        let b64, valid_body = json::as_string(body);
        var normalized: u8[>..] = ['/'];
        if !valid_name || !valid_body || find_byte(name, 0, 0) >= 0 || !normalize_module_path(name, normalized) { return false; }
        var format_id = MODULE_JS;
        var kind .= json::member(item, "type");
        if !kind { kind .= json::member(item, "kind"); }
        if kind {
            let value, ok = json::as_string(kind);
            if !ok { return false; }
            if value == "Json" || value == "json" || value == "JSON" { format_id = MODULE_JSON; }
            else if value == "Data" || value == "data" || value == "bytes" { format_id = MODULE_BYTES; }
            else if value == "Text" || value == "text" { format_id = MODULE_TEXT; }
            else if value != "ESModule" {
                err.append("Scriptw server modules support ESModule, Json, Text and Data");
                return false;
            }
        }
        var bytes: u8[>..] = [];
        if !base64::decode(bytes, b64) { return false; }
        let start = files.bytes.len;
        files.bytes.append(bytes[..]);
        if !manifest_file(files, model_intern(m, normalized[..]), format_id, start) {
            err.append("duplicate Scriptw module path");
            return false;
        }
        item .= item.next;
    }
    return true;
}

fn manifest_read(files: const WorkerManifest&, path: i64, format_id: i64, source: u8[>..]&) -> bool {
    for f in files.files {
        if f.path == path && f.format_id == format_id {
            source.append(files.bytes[f.start..f.end]);
            return true;
        }
    }
    return false;
}

// Canonical relative specifier from an importing module to a manifest file.
fn relative_spec(m: Model&, parent: i64, target: i64) -> i64 {
    let a = model_atom_bytes(m, parent);
    let b = model_atom_bytes(m, target);
    var common: i64 = 0;
    for i in min(a.len, b.len) {
        if a[i] != b[i] { break; }
        if a[i] == '/' { common = i + 1; }
    }
    var spec: u8[>..] = [];
    for c in a[common..] { if c == '/' { spec.append("../"); } }
    if spec.len == 0 { spec.append("./"); }
    spec.append(b[common..]);
    return model_intern(m, spec[..]);
}
