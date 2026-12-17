// `dd` CLI — Control-plane client & deploy packager rewritten in Goose.

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import platform.process;
import platform.http;
import platform.curl;

fn print_usage() {
    write_stdout("Usage: dd [--server URL] <command> [options]\n\nCommands:\n  deploy <name> <file> [--public] [--scriptw] [--cache] [--egress-allow-host HOST] [--assets-dir DIR] [--kv-binding NAME] [--memory-binding NAME] [--service-binding NAME=TARGET] [--server-module TYPE:PATH[=FILE]] [--temporary] [--raw-source]\n  deploy-config <config.json> [--temporary] [--raw-source]\n  package-deploy <name> <file> [deploy options] (print request JSON offline)\n  package-deploy-config <config.json> [deploy-config options] (print request JSON offline)\n  invoke <name> [--method M] [--path P] [--header K:V] [--body-file F]\n  list-deployments [--worker NAME]\n  inspect-deployment <id>\n  undeploy <worker>\n  rollback <worker> <deployment_id>\n  mint-token [--id ID] [--name NAME] [--worker W] [--any-worker] [--public] [--private] [--any-binding] [--max-asset-bytes N] [--max-uses N] [--expires-in-seconds S]\n  list-tokens\n  get-token <id>\n  delete-token <id>\n  auth login --token <TOKEN> | auth logout | auth status\n");
}

// Keep each server in its own atomic file so independent logins cannot
// overwrite one another. The old auth.json has no verifiable server.
fn auth_file_path(server: const u8[:], create: bool, out: u8[>..]&) -> bool {
    if server.len == 0 || !env("HOME", out) || out.len == 0 { return false; }
    out.append("/.config");
    if create && !make_dir(out[..]) { return false; }
    out.append("/dd");
    if create && !make_dir(out[..]) { return false; }
    out.append("/auth-");
    sha256_hex(server, out);
    out.append(".json");
    return true;
}

fn resolve_auth_token(server: const u8[:], out: u8[>..]&) -> bool {
    var tmp: u8[>..] = [];
    if env("DD_TOKEN", tmp) && ascii_trim(tmp[..]).len > 0 { out.append(ascii_trim(tmp[..])); return true; }
    tmp.clear();
    if env("DD_PRIVATE_TOKEN", tmp) && ascii_trim(tmp[..]).len > 0 { out.append(ascii_trim(tmp[..])); return true; }
    tmp.clear();
    if env("PRIVATE_BEARER_TOKEN", tmp) && ascii_trim(tmp[..]).len > 0 { out.append(ascii_trim(tmp[..])); return true; }
    var path: u8[>..] = [];
    if !auth_file_path(server, false, path) { return false; }
    var raw: u8[>..] = [];
    if !read_file(path[..], raw) { return false; }
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(raw[..], doc, dec);
    if err.len > 0 || !root { return false; }
    let sn = json::member(root, "server");
    guard sn else { return false; }
    let saved_server, valid = json::as_string(sn);
    if !valid || saved_server != server { return false; }
    let tn = json::member(root, "token");
    guard tn else { return false; }
    let s, ok = json::as_string(tn);
    if ok && ascii_trim(s).len > 0 { out.append(ascii_trim(s)); return true; }
    return false;
}

fn normalized_server(raw: const u8[:]) -> const u8[:] {
    var s = ascii_trim(raw);
    while s.len > 0 && s[s.len - 1] == '/' { s = s[..s.len - 1]; }
    return s;
}

fn resolve_server_url(explicit: const u8[:], out: u8[>..]&) {
    if explicit.len > 0 {
        out.append(normalized_server(explicit));
        return;
    }
    var env_s: u8[>..] = [];
    if env("DD_SERVER", env_s) && ascii_trim(env_s[..]).len > 0 {
        out.append(normalized_server(env_s[..]));
        return;
    }
    // Check dd.json in current directory for base_url.
    var cfg_raw: u8[>..] = [];
    if read_file("dd.json", cfg_raw) {
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(cfg_raw[..], doc, dec);
        if err.len == 0 && root {
            let bn = json::member(root, "base_url");
            if bn {
                let s, ok = json::as_string(bn);
                if ok && ascii_trim(s).len > 0 {
                    out.append(normalized_server(s));
                    return;
                }
            }
        }
    }
    out.append(DEFAULT_PRIVATE_SERVER_URL);
}

fn http_call(
    method: const u8[:],
    server: const u8[:],
    endpoint: const u8[:],
    content_type: const u8[:],
    extra_headers: const u8[:],
    body: const u8[:],
    out_status: i64&,
    out_body: u8[>..]&,
    out_err: u8[>..]&,
) -> bool {
    // Resolve only after command-specific --server overrides are final.
    var url: u8[>..] = [];
    url.append(server);
    url.append(endpoint);
    var token: u8[>..] = [];
    var req = client::Request { timeout_ms: 60000 };
    if resolve_auth_token(server, token) {
        var auth: u8[>..] = [];
        auth.append("Bearer ");
        auth.append(token[..]);
        client::header(req, "authorization", auth[..]);
    }
    if content_type.len > 0 { client::header(req, "content-type", content_type); }
    var pos: i64 = 0;
    while pos < extra_headers.len {
        var nl = find_byte(extra_headers, '\n', pos);
        if nl < 0 { nl = extra_headers.len; }
        let line = ascii_trim(extra_headers[pos..nl]);
        let col = find_byte(line, ':', 0);
        if col > 0 { client::header(req, ascii_trim(line[..col]), ascii_trim(line[col + 1..])); }
        pos = nl + 1;
    }
    var res = client::Response {};
    if !client::send(req, method, url[..], body, res) {
        out_err.append(res.error[..]);
        return false;
    }
    out_status = res.status;
    out_body.append(res.body[..]);
    return true;
}

// All paths in this set are normalized before directory traversal.
root struct AssetFilter {
    inputs: u8[>..] = [],
    paths: u8[>..] = [],
    entries: Span[>..] = [],
}

fn exclude_asset(filter: AssetFilter&, path: const u8[:]) -> bool {
    var normalized: u8[>..] = [];
    if !normalize_module_path(path, normalized) { return false; }
    filter.entries.push(Span { off: filter.paths.len, len: normalized.len });
    filter.paths.append(normalized[..]);
    return true;
}

fn asset_excluded(filter: const AssetFilter&, path: const u8[:]) -> bool {
    for entry in filter.entries {
        if filter.paths[entry.off..entry.off + entry.len] == path { return true; }
    }
    return false;
}

fn asset_error(action: const u8[:], path: const u8[:]) -> bool {
    write_stderr("dd: failed to "); write_stderr(action);
    write_stderr(": "); write_stderr(path); write_stderr("\n");
    return false;
}

fn exclude_input(filter: AssetFilter&, path: const u8[:]) -> bool {
    var id: u8[16] = [0; 16];
    if !process::file_id(path, id[..]) { return asset_error("identify deployment input", path); }
    filter.inputs.append(id[..]);
    return true;
}

fn is_deployment_input(filter: const AssetFilter&, id: const u8[:]) -> bool {
    var off: i64 = 0;
    while off < filter.inputs.len {
        if filter.inputs[off..off + id.len] == id[..] { return true; }
        off += id.len;
    }
    return false;
}

fn collect_assets_dir(root_dir: const u8[:], filter: const AssetFilter&, out_assets: u8[>..]&, count: i64&, asset_headers_out: u8[>..]&) -> bool {
    var rel_buf: u8[>..] = [];
    var stack: Span[>..<] = [];
    stack.push(Span {});

    while stack.len > 0 {
        let top = stack.pop();
        let rel = rel_buf[top.off..top.off + top.len];
        var cur_dir: u8[>..] = [];
        cur_dir.append(root_dir);
        if rel.len > 0 { cur_dir.push('/'); cur_dir.append(rel); }
        var listing: u8[>..] = [];
        if !list_dir(cur_dir[..], listing) { return asset_error("list asset directory", cur_dir[..]); }
        var pos: i64 = 0;
        while pos < listing.len {
            var nl = find_byte(listing[..], '\n', pos);
            if nl < 0 { nl = listing.len; }
            let entry = listing[pos..nl];
            pos = nl + 1;
            if entry.len == 0 { continue; }
            var next_rel: u8[>..] = [];
            if rel.len > 0 { next_rel.append(rel); next_rel.push('/'); }
            next_rel.append(entry);
            if asset_excluded(filter, next_rel[..]) { continue; }
            var full: u8[>..] = [];
            full.append(root_dir);
            full.push('/');
            full.append(next_rel[..]);
            if is_dir(full[..]) {
                let noff = rel_buf.len;
                rel_buf.append(next_rel[..]);
                stack.push(Span { off: noff, len: next_rel.len });
            } else {
                var id: u8[16] = [0; 16];
                if !file_exists(full[..]) || !process::file_id(full[..], id[..]) {
                    return asset_error("inspect asset", full[..]);
                }
                if is_deployment_input(filter, id[..]) { continue; }
                var data: u8[>..] = [];
                if !read_file(full[..], data) { return asset_error("read asset", full[..]); }
                if next_rel[..] == "_headers" {
                    asset_headers_out.append(data[..]);
                    continue;
                }
                if count > 0 { out_assets.push(','); }
                count += 1;
                var b64: u8[>..] = [];
                base64::encode(b64, data[..]);
                var web_path: u8[>..] = [];
                web_path.push('/');
                web_path.append(next_rel[..]);
                out_assets.append("{\"path\":");
                json::format_string(out_assets, web_path[..]);
                out_assets.append(",\"content_base64\":");
                json::format_string(out_assets, b64[..]);
                out_assets.push('}');
            }
        }
    }
    return true;
}

fn dir_of(path: const u8[:], out: u8[>..]&) {
    var last: i64 = -1;
    for i in path.len { if path[i] == '/' { last = i; } }
    if last >= 0 { out.append(path[..last]); }
    else { out.push('.'); }
}

fn join_rel(base_dir: const u8[:], rel: const u8[:], out: u8[>..]&) {
    if rel.len > 0 && rel[0] == '/' {
        out.append(rel);
        return;
    }
    if base_dir.len > 0 && base_dir != "." {
        out.append(base_dir);
        out.push('/');
    }
    out.append(rel);
}

fn append_server_module(modules: u8[>..]&, filter: AssetFilter&, kind: const u8[:], path: const u8[:], file: const u8[:]) -> bool {
    var normalized: u8[>..] = [];
    if !normalize_module_path(path, normalized) { write_stderr("invalid server module path\n"); return false; }
    var bytes: u8[>..] = [];
    if !file_exists(file) || !read_file(file, bytes) {
        write_stderr("failed to read server module: "); write_stderr(file); write_stderr("\n");
        return false;
    }
    if !exclude_input(filter, file) { return false; }
    var b64: u8[>..] = [];
    base64::encode(b64, bytes[..]);
    if modules.len > 0 { modules.push(','); }
    modules.append("{\"path\":");
    json::format_string(modules, normalized[..]);
    modules.append(",\"type\":");
    json::format_string(modules, kind);
    modules.append(",\"content_base64\":");
    json::format_string(modules, b64[..]);
    modules.push('}');
    return true;
}

fn package_config_modules(cfg: const json::Node&, base_dir: const u8[:], allow_outside: bool,
                          filter: AssetFilter&, modules: u8[>..]&) -> bool {
    let list = json::member(cfg, "server_modules");
    if !list { return true; }
    if !json_is_arr(list) { return false; }
    var item .= list.first;
    while item {
        let path_node = json::member(item, "path");
        var type_node .= json::member(item, "type");
        let alias = json::member(item, "kind");
        if type_node && alias { return false; }
        if !type_node { type_node .= alias; }
        guard path_node else { return false; }
        guard type_node else { return false; }
        let path, ok = json::as_string(path_node);
        let kind, valid = json::as_string(type_node);
        if !ok || !valid || (kind != "ESModule" && kind != "Json" && kind != "Text" && kind != "Data" && kind != "CompiledWasm") {
            return false;
        }
        var file_node .= json::member(item, "file");
        if !file_node || json_is_null(file_node) { file_node .= path_node; }
        let file, present = json::as_string(file_node);
        if !present || file.len == 0 { return false; }
        var full: u8[>..] = [];
        join_rel(base_dir, file, full);
        if !allow_outside && !process::file_within(base_dir, full[..]) {
            write_stderr("server module missing or outside config directory: "); write_stderr(file); write_stderr("\n");
            return false;
        }
        if !append_server_module(modules, filter, kind, path, full[..]) { return false; }
        item .= item.next;
    }
    return true;
}

// As in dd-vite, presence at the top level replaces the entire nested
// field, even when the replacement is false, [] or {}.
fn deployment_field(root: json::Node?, key: const u8[:]) -> json::Node? {
    let field = json::member(root, key);
    if field { return field; }
    return json::member(json::member(root, "config"), key);
}

fn package_runtime_config(root: json::Node?, out: u8[>..]&) -> bool {
    let nested = json::member(root, "config");
    var nested_error: u8[>..] = [];
    if !validate_deploy_config_json(nested, nested_error) {
        write_stderr("dd deploy-config: "); write_stderr(nested_error[..]); write_stderr("\n");
        return false;
    }
    let runtime = json::member(nested, "runtime");
    let public_field = deployment_field(root, "public");
    let cache = deployment_field(root, "cache");
    let bindings = deployment_field(root, "bindings");
    let hosts = deployment_field(root, "egress_allow_hosts");
    let internal = deployment_field(root, "internal");

    out.append("{\"public\":");
    if public_field { json_serialize_node(public_field, out); } else { out.append("false"); }
    if runtime { out.append(",\"runtime\":"); json_serialize_node(runtime, out); }
    out.append(",\"cache\":");
    if cache && (!json_is_obj(cache) || cache.first) { json_serialize_node(cache, out); }
    else { out.append("{\"enabled\":false}"); }
    out.append(",\"bindings\":");
    if bindings { json_serialize_node(bindings, out); } else { out.append("[]"); }
    out.append(",\"egress_allow_hosts\":");
    if hosts { json_serialize_node(hosts, out); } else { out.append("[]"); }
    out.append(",\"internal\":");
    if internal && (!json_is_obj(internal) || internal.first) { json_serialize_node(internal, out); }
    else { out.append("{\"trace\":null}"); }
    out.push('}');

    var doc: json::Node[>..] = [];
    var decoded: u8[>..] = [];
    let config, err = json::parse(out[..], doc, decoded);
    var message: u8[>..] = [];
    if err.len > 0 || !validate_deploy_config_json(config, message) {
        write_stderr("dd deploy-config: "); write_stderr(message[..]); write_stderr("\n");
        return false;
    }
    return true;
}

fn finish_deploy(cmd: const u8[:], server: const u8[:], body: const u8[:]) {
    if cmd == "package-deploy" || cmd == "package-deploy-config" {
        write_stdout(body);
        write_stdout("\n");
        return;
    }
    var st: i64 = 0;
    var rbody: u8[>..] = [];
    var rerr: u8[>..] = [];
    if !http_call("POST", server, "/v1/deploy", "application/json", "", body, st, rbody, rerr) {
        write_stderr("dd "); write_stderr(cmd); write_stderr(" error: "); write_stderr(rerr[..]); write_stderr("\n");
        process::exit(1);
        return;
    }
    write_stdout(rbody[..]);
    write_stdout("\n");
    if st < 200 || st >= 300 { process::exit(1); }
}

fn main() {
    process::install_signals();
    let argc = arg_count();
    if argc < 2 {
        print_usage();
        process::exit(2);
        return;
    }

    var explicit_server: u8[>..] = [];
    var cmd_idx: i64 = 1;
    while cmd_idx < argc {
        var a: u8[>..] = [];
        arg(cmd_idx, a);
        if a[..] == "--server" && cmd_idx + 1 < argc {
            cmd_idx += 1; explicit_server.clear(); arg(cmd_idx, explicit_server); cmd_idx += 1;
        } else if ascii_starts_with(a[..], "--server=") {
            explicit_server.clear(); explicit_server.append(a[9..]); cmd_idx += 1;
        } else if a[..] == "--help" || a[..] == "-h" {
            print_usage();
            return;
        } else if ascii_starts_with(a[..], "--wtime-max-") {
            if find_byte(a[..], '=', 0) < 0 && cmd_idx + 1 < argc { cmd_idx += 2; }
            else { cmd_idx += 1; }
        } else {
            break;
        }
    }
    if cmd_idx >= argc { print_usage(); process::exit(2); return; }

    var cmd: u8[>..] = [];
    arg(cmd_idx, cmd);
    var server: u8[>..] = [];
    resolve_server_url(explicit_server[..], server);

    // --- auth subcommand ---
    if cmd[..] == "auth" {
        if cmd_idx + 1 >= argc { write_stderr("dd auth: expected login|logout|status\n"); process::exit(2); return; }
        var sub: u8[>..] = [];
        arg(cmd_idx + 1, sub);
        if sub[..] == "status" {
            var token: u8[>..] = [];
            if resolve_auth_token(server[..], token) { write_stdout("authenticated\n"); }
            else { write_stdout("not authenticated\n"); }
            return;
        }
        var apath: u8[>..] = [];
        if sub[..] == "logout" {
            if !auth_file_path(server[..], false, apath) || (file_exists(apath[..]) && !delete_file(apath[..])) {
                write_stderr("dd auth logout: failed to remove saved login\n");
                process::exit(1);
                return;
            }
            write_stdout("logged out\n");
            return;
        }
        if sub[..] == "login" {
            var new_tok: u8[>..] = [];
            var j = cmd_idx + 2;
            while j < argc {
                var f: u8[>..] = []; arg(j, f);
                if f[..] == "--token" && j + 1 < argc { j += 1; arg(j, new_tok); }
                else if ascii_starts_with(f[..], "--token=") { new_tok.append(f[8..]); }
                j += 1;
            }
            if ascii_trim(new_tok[..]).len == 0 { write_stderr("dd auth login: --token required\n"); process::exit(2); return; }
            var doc: u8[>..] = [];
            doc.append("{\"server\":");
            json::format_string(doc, server[..]);
            doc.append(",\"token\":");
            json::format_string(doc, ascii_trim(new_tok[..]));
            doc.append("}\n");
            if !auth_file_path(server[..], true, apath) || !write_file_atomic(apath[..], doc[..]) {
                write_stderr("dd auth login: failed to save server login\n");
                process::exit(1);
                return;
            }
            write_stdout("saved token\n");
            return;
        }
        write_stderr("dd auth: unknown subcommand\n");
        process::exit(2);
        return;
    }

    // --- deploy ---
    if cmd[..] == "deploy" || cmd[..] == "package-deploy" {
        if cmd_idx + 2 >= argc { write_stderr("usage: dd deploy <name> <file> [flags]\n"); process::exit(2); return; }
        var wname: u8[>..] = []; arg(cmd_idx + 1, wname);
        var file_path: u8[>..] = []; arg(cmd_idx + 2, file_path);
        var scriptw = false;
        var is_pub = false;
        var cache_on = false;
        var temporary = false;
        var assets_dir: u8[>..] = [];
        var hosts: u8[>..] = [];
        var bindings_json: u8[>..] = [];
        var binding_count: i64 = 0;
        var smods_json: u8[>..] = [];
        var filter = AssetFilter {};
        var trace_worker: u8[>..] = [];
        var trace_path: u8[>..] = [];
        trace_path.append("/ingest");

        var j = cmd_idx + 3;
        while j < argc {
            var fl: u8[>..] = []; arg(j, fl);
            if fl[..] == "--public" { is_pub = true; }
            else if fl[..] == "--scriptw" { scriptw = true; }
            else if fl[..] == "--cache" { cache_on = true; }
            else if fl[..] == "--temporary" { temporary = true; }
            else if fl[..] == "--raw-source" { }
            else if fl[..] == "--assets-dir" {
                j += 1;
                assets_dir.clear();
                if j < argc { arg(j, assets_dir); }
                if assets_dir.len == 0 { write_stderr("dd deploy: --assets-dir requires a directory\n"); process::exit(2); return; }
            }
            else if fl[..] == "--egress-allow-host" && j + 1 < argc {
                j += 1;
                var host: u8[>..] = []; arg(j, host);
                if hosts.len > 0 { hosts.push(','); }
                json::format_string(hosts, host[..]);
            }
            else if fl[..] == "--kv-binding" && j + 1 < argc {
                j += 1; var b: u8[>..] = []; arg(j, b);
                if binding_count > 0 { bindings_json.push(','); }
                binding_count += 1;
                bindings_json.append("{\"type\":\"kv\",\"binding\":");
                json::format_string(bindings_json, b[..]);
                bindings_json.push('}');
            } else if fl[..] == "--memory-binding" && j + 1 < argc {
                j += 1; var b: u8[>..] = []; arg(j, b);
                if binding_count > 0 { bindings_json.push(','); }
                binding_count += 1;
                bindings_json.append("{\"type\":\"memory\",\"binding\":");
                json::format_string(bindings_json, b[..]);
                bindings_json.push('}');
            } else if fl[..] == "--service-binding" && j + 1 < argc {
                j += 1; var spec: u8[>..] = []; arg(j, spec);
                let eq = find_byte(spec[..], '=', 0);
                if eq <= 0 || eq + 1 >= spec.len { write_stderr("invalid --service-binding (expected NAME=TARGET)\n"); process::exit(2); return; }
                if binding_count > 0 { bindings_json.push(','); }
                binding_count += 1;
                bindings_json.append("{\"type\":\"service\",\"binding\":");
                json::format_string(bindings_json, spec[..eq]);
                bindings_json.append(",\"service\":");
                json::format_string(bindings_json, spec[eq + 1..]);
                bindings_json.push('}');
            } else if fl[..] == "--server-module" && j + 1 < argc {
                j += 1; var spec: u8[>..] = []; arg(j, spec);
                let col = find_byte(spec[..], ':', 0);
                if col <= 0 { write_stderr("invalid --server-module\n"); process::exit(2); return; }
                let mkind = spec[..col];
                let rest = spec[col + 1..];
                let eq = find_byte(rest, '=', 0);
                var mpath = rest;
                var mfile = rest;
                if eq >= 0 { mpath = rest[..eq]; mfile = rest[eq + 1..]; }
                if !append_server_module(smods_json, filter, mkind, mpath, mfile) { process::exit(1); return; }
            } else if fl[..] == "--trace-worker" && j + 1 < argc {
                j += 1; trace_worker.clear(); arg(j, trace_worker);
            } else if fl[..] == "--trace-path" && j + 1 < argc {
                j += 1; trace_path.clear(); arg(j, trace_path);
            } else if fl[..] == "--server" && j + 1 < argc {
                j += 1; explicit_server.clear(); arg(j, explicit_server);
                server.clear(); resolve_server_url(explicit_server[..], server);
            } else {
                write_stderr("unknown flag: "); write_stderr(fl[..]); write_stderr("\n");
                process::exit(2);
                return;
            }
            j += 1;
        }

        var file_bytes: u8[>..] = [];
        if !read_file(file_path[..], file_bytes) {
            write_stderr("dd deploy: failed to read "); write_stderr(file_path[..]); write_stderr("\n");
            process::exit(1);
            return;
        }
        let is_wasm_file = ascii_ends_with(file_path[..], ".wasm") || (file_bytes.len >= 4 && file_bytes[0] == 0 && file_bytes[1] == 'a' && file_bytes[2] == 's' && file_bytes[3] == 'm');

        var assets_json: u8[>..] = [];
        var asset_count: i64 = 0;
        var asset_headers: u8[>..] = [];
        if assets_dir.len > 0 {
            if !exclude_input(filter, file_path[..]) ||
                !collect_assets_dir(assets_dir[..], filter, assets_json, asset_count, asset_headers) {
                process::exit(1);
                return;
            }
        }

        var body: u8[>..] = [];
        body.append("{\"name\":");
        json::format_string(body, wname[..]);
        body.append(",\"source\":");
        if is_wasm_file {
            body.append("\"\"");
            var wb64: u8[>..] = [];
            base64::encode(wb64, file_bytes[..]);
            if smods_json.len > 0 { smods_json.push(','); }
            smods_json.append("{\"path\":\"worker.wasm\",\"type\":\"CompiledWasm\",\"content_base64\":");
            json::format_string(smods_json, wb64[..]);
            smods_json.push('}');
        } else {
            json::format_string(body, file_bytes[..]);
        }
        body.append(",\"config\":{\"public\":");
        json::format_bool(body, is_pub);
        if scriptw { body.append(",\"runtime\":\"scriptw\""); }
        body.append(",\"cache\":{\"enabled\":");
        json::format_bool(body, cache_on);
        body.append("},\"bindings\":[");
        body.append(bindings_json[..]);
        body.append("]");
        if hosts.len > 0 {
            body.append(",\"egress_allow_hosts\":["); body.append(hosts[..]); body.push(']');
        }
        if trace_worker.len > 0 {
            body.append(",\"internal\":{\"trace\":{\"worker\":");
            json::format_string(body, trace_worker[..]);
            body.append(",\"path\":");
            json::format_string(body, trace_path[..]);
            body.append("}}");
        }
        body.append("},\"assets\":[");
        body.append(assets_json[..]);
        body.append("],\"server_modules\":[");
        body.append(smods_json[..]);
        body.append("]");
        if asset_headers.len > 0 {
            body.append(",\"asset_headers\":");
            json::format_string(body, asset_headers[..]);
        }
        body.append(",\"temporary\":");
        json::format_bool(body, temporary);
        body.push('}');

        finish_deploy(cmd[..], server[..], body[..]);
        return;
    }

    // --- deploy-config ---
    if cmd[..] == "deploy-config" || cmd[..] == "package-deploy-config" {
        if cmd_idx + 1 >= argc { write_stderr("usage: dd deploy-config <config.json>\n"); process::exit(2); return; }
        var cfg_path: u8[>..] = []; arg(cmd_idx + 1, cfg_path);
        var temporary = false;
        var allow_outside = false;
        var j = cmd_idx + 2;
        while j < argc {
            var fl: u8[>..] = []; arg(j, fl);
            if fl[..] == "--temporary" { temporary = true; }
            else if fl[..] == "--allow-outside-config-root" { allow_outside = true; }
            else if fl[..] == "--server" && j + 1 < argc {
                j += 1; explicit_server.clear(); arg(j, explicit_server);
                server.clear(); resolve_server_url(explicit_server[..], server);
            }
            j += 1;
        }
        var raw_cfg: u8[>..] = [];
        if !read_file(cfg_path[..], raw_cfg) { write_stderr("failed to read config file\n"); process::exit(1); return; }
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(raw_cfg[..], doc, dec);
        if err.len > 0 || !root || !json_is_obj(root) { write_stderr("invalid JSON config\n"); process::exit(1); return; }

        let name_n = json::member(root, "name");
        let ep_n = json::member(root, "entrypoint");
        guard name_n else { write_stderr("config missing name\n"); process::exit(1); return; }
        guard ep_n else { write_stderr("config missing entrypoint\n"); process::exit(1); return; }
        let wname, _okn = json::as_string(name_n);
        let ep_rel, _oke = json::as_string(ep_n);
        var base_dir: u8[>..] = [];
        dir_of(cfg_path[..], base_dir);
        var ep_full: u8[>..] = [];
        join_rel(base_dir[..], ep_rel, ep_full);
        var ep_bytes: u8[>..] = [];
        if !read_file(ep_full[..], ep_bytes) { write_stderr("failed to read entrypoint\n"); process::exit(1); return; }

        var runtime_config: u8[>..] = [];
        if !package_runtime_config(root, runtime_config) { process::exit(1); return; }
        let temp_n = json::member(root, "temporary");
        if temp_n { let b, ok = json::as_bool(temp_n); if ok && b { temporary = true; } }

        var filter = AssetFilter {};
        var smods_json: u8[>..] = [];
        if !package_config_modules(root, base_dir[..], allow_outside, filter, smods_json) {
            write_stderr("dd deploy-config: invalid server_modules\n");
            process::exit(1);
            return;
        }
        var assets_json: u8[>..] = [];
        var acount: i64 = 0;
        var ahdrs: u8[>..] = [];
        let adir_n = json::member(root, "assets_dir");
        if adir_n && !json_is_null(adir_n) {
            let adir_rel, oka = json::as_string(adir_n);
            if !oka || adir_rel.len == 0 {
                write_stderr("dd deploy-config: assets_dir requires a directory\n");
                process::exit(2);
                return;
            }
            var adir_full: u8[>..] = [];
            join_rel(base_dir[..], adir_rel, adir_full);
            if !exclude_input(filter, ep_full[..]) || !exclude_input(filter, cfg_path[..]) {
                process::exit(1);
                return;
            }
            let excludes = json::member(root, "asset_excludes");
            if excludes {
                if !json_is_arr(excludes) { write_stderr("asset_excludes must be an array\n"); process::exit(1); return; }
                var cur .= excludes.first;
                while cur {
                    let path, ok = json::as_string(cur);
                    if !ok || !exclude_asset(filter, path) { write_stderr("invalid asset exclusion\n"); process::exit(1); return; }
                    cur .= cur.next;
                }
            }
            if !collect_assets_dir(adir_full[..], filter, assets_json, acount, ahdrs) {
                process::exit(1);
                return;
            }
        }

        var body: u8[>..] = [];
        body.append("{\"name\":");
        json::format_string(body, wname);
        body.append(",\"source\":");
        json::format_string(body, ep_bytes[..]);
        body.append(",\"config\":");
        body.append(runtime_config[..]);
        body.append(",\"assets\":[");
        body.append(assets_json[..]);
        body.append("],\"server_modules\":[");
        body.append(smods_json[..]);
        body.append("]");
        if ahdrs.len > 0 { body.append(",\"asset_headers\":"); json::format_string(body, ahdrs[..]); }
        body.append(",\"temporary\":");
        json::format_bool(body, temporary);
        body.push('}');

        finish_deploy(cmd[..], server[..], body[..]);
        return;
    }

    // --- invoke ---
    if cmd[..] == "invoke" {
        if cmd_idx + 1 >= argc { write_stderr("usage: dd invoke <name> [--method M] [--path P] [--header K:V] [--body-file F]\n"); process::exit(2); return; }
        var wname: u8[>..] = []; arg(cmd_idx + 1, wname);
        var method: u8[>..] = []; method.append("GET");
        var path: u8[>..] = []; path.append("/");
        var extra_hdrs: u8[>..] = [];
        var req_body: u8[>..] = [];
        var j = cmd_idx + 2;
        while j < argc {
            var fl: u8[>..] = []; arg(j, fl);
            if fl[..] == "--method" && j + 1 < argc { j += 1; method.clear(); arg(j, method); }
            else if fl[..] == "--path" && j + 1 < argc { j += 1; path.clear(); arg(j, path); }
            else if fl[..] == "--header" && j + 1 < argc { j += 1; arg(j, extra_hdrs); extra_hdrs.push('\n'); }
            else if fl[..] == "--body-file" && j + 1 < argc {
                j += 1; var bf: u8[>..] = []; arg(j, bf);
                if !read_file(bf[..], req_body) { write_stderr("failed to read body file\n"); process::exit(1); return; }
            }
            j += 1;
        }
        var endpoint: u8[>..] = [];
        endpoint.append("/v1/invoke/");
        endpoint.append(wname[..]);
        if path.len == 0 || path[0] != '/' { endpoint.push('/'); }
        endpoint.append(path[..]);
        var st: i64 = 0;
        var rbody: u8[>..] = [];
        var rerr: u8[>..] = [];
        if !http_call(method[..], server[..], endpoint[..], "", extra_hdrs[..], req_body[..], st, rbody, rerr) {
            write_stderr("dd invoke error: "); write_stderr(rerr[..]); write_stderr("\n");
            process::exit(1);
            return;
        }
        write_stdout(rbody[..]);
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    // --- list-deployments ---
    if cmd[..] == "list-deployments" {
        var endpoint: u8[>..] = [];
        endpoint.append("/v1/admin/deployments");
        var j = cmd_idx + 1;
        while j < argc {
            var fl: u8[>..] = []; arg(j, fl);
            if fl[..] == "--worker" && j + 1 < argc {
                j += 1; var w: u8[>..] = []; arg(j, w);
                endpoint.append("?worker="); endpoint.append(w[..]);
            }
            j += 1;
        }
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("GET", server[..], endpoint[..], "", "", "", st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    // --- inspect-deployment ---
    if cmd[..] == "inspect-deployment" {
        if cmd_idx + 1 >= argc { write_stderr("usage: dd inspect-deployment <id>\n"); process::exit(2); return; }
        var id: u8[>..] = []; arg(cmd_idx + 1, id);
        var endpoint: u8[>..] = [];
        endpoint.append("/v1/admin/deployment?id="); endpoint.append(id[..]);
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("GET", server[..], endpoint[..], "", "", "", st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    // --- undeploy ---
    if cmd[..] == "undeploy" {
        if cmd_idx + 1 >= argc { write_stderr("usage: dd undeploy <worker>\n"); process::exit(2); return; }
        var w: u8[>..] = []; arg(cmd_idx + 1, w);
        var body: u8[>..] = [];
        body.append("{\"worker\":"); json::format_string(body, w[..]); body.push('}');
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("POST", server[..], "/v1/admin/undeploy", "application/json", "", body[..], st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    // --- rollback ---
    if cmd[..] == "rollback" {
        if cmd_idx + 2 >= argc { write_stderr("usage: dd rollback <worker> <deployment_id>\n"); process::exit(2); return; }
        var w: u8[>..] = []; arg(cmd_idx + 1, w);
        var did: u8[>..] = []; arg(cmd_idx + 2, did);
        var body: u8[>..] = [];
        body.append("{\"worker\":"); json::format_string(body, w[..]);
        body.append(",\"deployment_id\":"); json::format_string(body, did[..]); body.push('}');
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("POST", server[..], "/v1/admin/rollback", "application/json", "", body[..], st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    // --- mint-token ---
    if cmd[..] == "mint-token" || cmd[..] == "mint-deploy-token" {
        var id: u8[>..] = [];
        var workers_json: u8[>..] = [];
        var wcount: i64 = 0;
        var any_worker = false;
        var allow_pub = false;
        var allow_priv = false;
        var any_bind = false;
        var max_asset_bytes: i64 = -1;
        var max_uses: i64 = -1;
        var exp_in: i64 = -1;
        var j = cmd_idx + 1;
        while j < argc {
            var fl: u8[>..] = []; arg(j, fl);
            if (fl[..] == "--id" || fl[..] == "--name") && j + 1 < argc { j += 1; id.clear(); arg(j, id); }
            else if fl[..] == "--worker" && j + 1 < argc {
                j += 1; var w: u8[>..] = []; arg(j, w);
                if wcount > 0 { workers_json.push(','); }
                wcount += 1;
                json::format_string(workers_json, w[..]);
            }
            else if fl[..] == "--any-worker" { any_worker = true; }
            else if fl[..] == "--public" { allow_pub = true; }
            else if fl[..] == "--private" { allow_priv = true; }
            else if fl[..] == "--any-binding" { any_bind = true; }
            else if fl[..] == "--max-asset-bytes" {
                j += 1;
                var v: u8[>..] = [];
                if j < argc { arg(j, v); }
                let n, ok = parse_i64_decimal(v[..]);
                if !ok || n < 0 { write_stderr("expected nonnegative --max-asset-bytes\n"); process::exit(2); return; }
                max_asset_bytes = n;
            }
            else if fl[..] == "--max-uses" && j + 1 < argc { j += 1; var v: u8[>..] = []; arg(j, v); let n, ok = parse_i64_decimal(v[..]); if ok { max_uses = n; } }
            else if fl[..] == "--expires-in-seconds" && j + 1 < argc { j += 1; var v: u8[>..] = []; arg(j, v); let n, ok = parse_i64_decimal(v[..]); if ok { exp_in = n; } }
            j += 1;
        }
        var body: u8[>..] = [];
        body.push('{');
        if id.len > 0 { body.append("\"id\":"); json::format_string(body, id[..]); body.push(','); }
        if max_uses > 0 { body.append("\"max_uses\":"); format_int(body, max_uses); body.push(','); }
        if exp_in > 0 { body.append("\"expires_in_seconds\":"); format_int(body, exp_in); body.push(','); }
        body.append("\"capabilities\":{\"workers\":[");
        body.append(workers_json[..]);
        body.append("],\"allow_any_worker\":"); json::format_bool(body, any_worker);
        body.append(",\"allow_public\":"); json::format_bool(body, allow_pub);
        body.append(",\"allow_private\":"); json::format_bool(body, allow_priv);
        body.append(",\"allow_any_bindings\":"); json::format_bool(body, any_bind);
        if max_asset_bytes >= 0 { body.append(",\"max_asset_bytes\":"); format_int(body, max_asset_bytes); }
        body.append("}}");
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("POST", server[..], "/v1/admin/tokens", "application/json", "", body[..], st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    if cmd[..] == "list-tokens" {
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call("GET", server[..], "/v1/admin/tokens", "", "", "", st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    if cmd[..] == "get-token" || cmd[..] == "delete-token" {
        if cmd_idx + 1 >= argc { write_stderr("missing token id\n"); process::exit(2); return; }
        var id: u8[>..] = []; arg(cmd_idx + 1, id);
        var endpoint: u8[>..] = []; endpoint.append("/v1/admin/tokens/"); endpoint.append(id[..]);
        let method: const u8[:] = if cmd[..] == "delete-token" { "DELETE" } else { "GET" };
        var st: i64 = 0; var rbody: u8[>..] = []; var rerr: u8[>..] = [];
        if !http_call(method, server[..], endpoint[..], "", "", "", st, rbody, rerr) {
            write_stderr(rerr[..]); write_stderr("\n"); process::exit(1); return;
        }
        write_stdout(rbody[..]); write_stdout("\n");
        if st < 200 || st >= 300 { process::exit(1); }
        return;
    }

    write_stderr("dd: unknown command "); write_stderr(cmd[..]); write_stderr("\n");
    print_usage();
    process::exit(2);
}
