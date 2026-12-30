// Standalone Goose unit test suite for `dd` core modules (`dd_crypto`,
// `dd_common`, `dd_http`). Compiled directly via `goosew` + `wtime-aot --backend x64`
// into a zero-host, zero-libc native binary (`out/dd_test`).

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import dd_http;
import dd_sessions;

var g_passed: i64 = 0;
var g_failed: i64 = 0;

fn check(cond: bool, label: const u8[:]) {
    if cond {
        g_passed = g_passed + 1;
    } else {
        g_failed = g_failed + 1;
        var msg: u8[>..] = [];
        msg.append("FAIL: ");
        msg.append(label);
        print(msg[..]);
    }
}

fn check_eq_str(actual: const u8[:], expected: const u8[:], label: const u8[:]) {
    if actual == expected {
        g_passed = g_passed + 1;
    } else {
        g_failed = g_failed + 1;
        var msg: u8[>..] = [];
        msg.append("FAIL: ");
        msg.append(label);
        msg.append(" expected=");
        msg.append(expected);
        msg.append(" actual=");
        msg.append(actual);
        print(msg[..]);
    }
}

fn check_eq_i64(actual: i64, expected: i64, label: const u8[:]) {
    if actual == expected {
        g_passed = g_passed + 1;
    } else {
        g_failed = g_failed + 1;
        var msg: u8[>..] = [];
        msg.append("FAIL: ");
        msg.append(label);
        msg.append(" expected=");
        format_int(msg, expected);
        msg.append(" actual=");
        format_int(msg, actual);
        print(msg[..]);
    }
}

fn test_crypto() {
    // SHA-256 test vectors (FIPS 180-4)
    var h1: u8[>..] = [];
    sha256_hex("", h1);
    check_eq_str(h1[..], "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "sha256 empty");

    var h2: u8[>..] = [];
    sha256_hex("abc", h2);
    check_eq_str(h2[..], "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", "sha256 abc");

    var h3: u8[>..] = [];
    sha256_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq", h3);
    check_eq_str(h3[..], "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1", "sha256 2-block");

    // HMAC-SHA256 RFC 4231 test case 2 ("Jefe" / "what do ya want for nothing?")
    var mac_raw: u8[>..] = [];
    hmac_sha256("Jefe", "what do ya want for nothing?", mac_raw);
    var mac_hex: u8[>..] = [];
    hex_encode(mac_raw[..], mac_hex);
    check_eq_str(mac_hex[..], "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843", "hmac-sha256 rfc4231");

    // SHA-1 + WebSocket accept key RFC 6455 section 1.3 vector
    var ws_accept: u8[>..] = [];
    websocket_accept_key("dGhlIHNhbXBsZSBub25jZQ==", ws_accept);
    check_eq_str(ws_accept[..], "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", "rfc6455 websocket accept key");

    // Constant-time compare
    check(constant_time_eq("secret-token", "secret-token"), "ct_eq match");
    check(!constant_time_eq("secret-token", "secret-tokeN"), "ct_eq diff");
    check(!constant_time_eq("short", "longer"), "ct_eq len diff");

    // Deterministic 32-shard routing
    let s1 = state_shard_index("worker-a", "KV", "key-1");
    let s2 = state_shard_index("worker-a", "KV", "key-1");
    check(s1 >= 0 && s1 < 32, "shard range");
    check_eq_i64(s1, s2, "shard deterministic");

    // UUID v4 formatting
    var u: u8[>..] = [];
    uuid_v4(u);
    check_eq_i64(u.len, 36, "uuid len");
    check(u[8] == '-' && u[13] == '-' && u[14] == '4' && u[18] == '-' && u[23] == '-', "uuid v4 format");

    // Base64url token
    var tok: u8[>..] = [];
    random_token_b64url(tok);
    check(tok.len >= 32, "token non-empty");
    check(find_byte(tok[..], '=', 0) < 0, "token unpadded");
}

fn test_common() {
    // Worker name validation (DNS subdomain label: [a-z0-9-])
    var norm: u8[>..] = [];
    check(validate_worker_name("Hello-World-1", norm), "valid worker name");
    check_eq_str(norm[..], "hello-world-1", "normalized worker name");

    norm.clear();
    check(!validate_worker_name("bad_underscore", norm), "underscore worker name rejected");
    norm.clear();
    check(!validate_worker_name("", norm), "empty worker name rejected");
    norm.clear();
    check(!validate_worker_name("-bad", norm), "leading dash rejected");
    norm.clear();
    check(!validate_worker_name("bad/slash", norm), "slash rejected");

    // Module path normalization & resolution
    var mp: u8[>..] = [];
    check(normalize_module_path("./sub/../a/b.js", mp), "normalize relative");
    check_eq_str(mp[..], "a/b.js", "normalized path");

    mp.clear();
    check(!normalize_module_path("../../escape.js", mp), "escape rejected");

    mp.clear();
    check(resolve_module_path("src/routes/index.js", "../shared/util.js", mp), "resolve parent");
    check_eq_str(mp[..], "src/shared/util.js", "resolved path");

    // MIME types
    check_eq_str(guess_content_type("index.html"), "text/html; charset=utf-8", "mime html");
    check_eq_str(guess_content_type("app.mjs"), "text/javascript; charset=utf-8", "mime mjs");
    check_eq_str(guess_content_type("style.css"), "text/css; charset=utf-8", "mime css");
    check_eq_str(guess_content_type("mod.wasm"), "application/wasm", "mime wasm");

    // DeployConfig validation (valid)
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let good_json = "{\"public\":true,\"bindings\":[{\"type\":\"kv\",\"binding\":\"KV\"},{\"type\":\"memory\",\"binding\":\"MEM\"},{\"type\":\"service\",\"binding\":\"API\",\"service\":\"backend\"}],\"cache\":{\"enabled\":true},\"egress_allow_hosts\":[\"api.example.com\"]}";
    let root, perr = json::parse(good_json, doc, dec);
    check(perr.len == 0, "valid deploy config parse");
    var verr: u8[>..] = [];
    check(validate_deploy_config_json(root, verr), "valid deploy config accepted");

    // DeployConfig validation (duplicate binding rejected)
    var doc2: json::Node[>..] = [];
    var dec2: u8[>..] = [];
    let dup_json = "{\"bindings\":[{\"type\":\"kv\",\"binding\":\"DUP\"},{\"type\":\"memory\",\"binding\":\"DUP\"}]}";
    let root2, perr2 = json::parse(dup_json, doc2, dec2);
    check(perr2.len == 0, "dup deploy config parse");
    var verr2: u8[>..] = [];
    check(!validate_deploy_config_json(root2, verr2), "duplicate binding rejected");

    // DeployConfig validation (unknown field rejected)
    var doc3: json::Node[>..] = [];
    var dec3: u8[>..] = [];
    let bad_json = "{\"unknown_field\":123}";
    let root3, perr3 = json::parse(bad_json, doc3, dec3);
    check(perr3.len == 0, "bad deploy config parse");
    var verr3: u8[>..] = [];
    check(!validate_deploy_config_json(root3, verr3), "unknown field rejected");

    // _headers glob matcher
    check(match_glob_path("/assets/*", "/assets/app.js"), "glob prefix star");
    check(!match_glob_path("/assets/*", "/other/app.js"), "glob mismatch");
    check(match_glob_path("/*", "/anything/here"), "glob catchall");

    var hdrs_json: u8[>..] = [];
    apply_asset_headers("/assets/*\n  Cache-Control: public, max-age=31536000\n  X-Test: yes\n", "/assets/logo.png", hdrs_json);
    check(find_sub(hdrs_json[..], "Cache-Control", 0) >= 0, "asset headers matched");
    check(find_sub(hdrs_json[..], "X-Test", 0) >= 0, "asset headers second rule");
}

fn test_http() {
    // Parse GET with query and headers
    var req = HttpRequest {};
    let raw_get = "GET /items/42?a=1&b=hello%20world HTTP/1.1\r\nHost: demo.example.com\r\nX-Custom: val\r\n\r\n";
    var chunks = HttpChunks {};
    let st1 = http_parse_request(raw_get, 1048576, req, chunks);
    check_eq_i64(st1, 1, "http get status ok");
    check_eq_i64(req.consumed, raw_get.len, "http get consumed");
    check_eq_str(req.method[..], "GET", "http method");
    check_eq_str(req.path[..], "/items/42", "http path");
    check_eq_str(req.query[..], "a=1&b=hello%20world", "http query");

    var host_v: u8[>..] = [];
    check(http_req_header(req, "host", host_v), "http header case-insensitive");
    check_eq_str(host_v[..], "demo.example.com", "http host value");

    var qb: u8[>..] = [];
    check(http_query_param(req.query[..], "b", qb), "http query param b");
    check_eq_str(qb[..], "hello world", "http query percent-decoded");

    // Parse chunked POST
    var req2 = HttpRequest {};
    let raw_chunked = "POST /upload HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
    let st2 = http_parse_request(raw_chunked, 1048576, req2, chunks);
    check_eq_i64(st2, 1, "chunked status ok");
    check_eq_i64(req2.consumed, raw_chunked.len, "chunked consumed");
    check_eq_str(req2.body[..], "hello world", "chunked body decoded");

    // Serialize response
    var resp_wire: u8[>..] = [];
    http_write_response(201, "text/plain", "X-One: 1\n", "created", false, true, resp_wire);
    check(ascii_starts_with(resp_wire[..], "HTTP/1.1 201 Created\r\n"), "resp status line");
    check(find_sub(resp_wire[..], "content-length: 7\r\n", 0) >= 0, "resp content-length");
    check(ascii_ends_with(resp_wire[..], "\r\n\r\ncreated"), "resp body");

    // WebSocket masked client frame decode + server frame encode
    var masked: u8[>..] = [];
    masked.push(0x81); // FIN + text
    masked.push(0x85); // MASK + len 5
    masked.push(0x37); masked.push(0xfa); masked.push(0x21); masked.push(0x3d); // mask key
    // "Hello" XOR [0x37, 0xfa, 0x21, 0x3d]
    masked.push('H' ^ 0x37);
    masked.push('e' ^ 0xfa);
    masked.push('l' ^ 0x21);
    masked.push('l' ^ 0x3d);
    masked.push('o' ^ 0x37);

    var wf = WsFrame {};
    let wn = ws_decode_frame(masked[..], 65536, wf);
    check_eq_i64(wn, 1, "ws decode status ok");
    check_eq_i64(wf.consumed, masked.len, "ws decode len");
    check_eq_i64(wf.opcode, 1, "ws opcode text");
    check_eq_str(wf.payload[..], "Hello", "ws unmasked payload");

    var ws_out: u8[>..] = [];
    ws_encode_frame(1, "World", ws_out);
    check_eq_i64(ws_out.len, 7, "ws encode len");
    check(ws_out[0] == 0x81 && ws_out[1] == 5, "ws encode header");
    check_eq_str(ws_out[2..7], "World", "ws encode payload");
}

fn test_chunked_upload() {
    let upload = "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;foo=1\r\nabc\r\n2\r\nde\r\n0\r\nX-End: yes\r\n\r\n";
    let second = "POST /two HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n";
    let next = "GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n";
    var req = HttpRequest {};
    var chunks = HttpChunks {};
    var other = HttpChunks {};

    // Every prefix is incomplete, including splits inside CRLF and trailers.
    // The first read may copy a prefix. Later reads must not rebuild it.
    var copied: i64 = 0;
    var pending = true;
    for end in upload.len {
        let rc = http_parse_request(upload[..end], 5, req, chunks);
        if rc != 0 || req.consumed != 0 { pending = false; }
        copied += req.body.len;
    }
    check(pending && copied <= 5, "partial uploads avoid repeated body copies");
    check_eq_i64(http_parse_request(second[..second.len - 2], 1, req, other), 0, "other upload pending");
    var wire: u8[>..] = [];
    wire.append(upload);
    wire.append(next);
    check_eq_i64(http_parse_request(wire[..], 5, req, chunks), 1, "resume upload at exact limit");
    check_eq_str(req.body[..], "abcde", "resumed chunk data");
    check_eq_i64(req.consumed, upload.len, "trailers leave pipeline intact");
    check_eq_i64(http_parse_request(wire[req.consumed..], 5, req, chunks), 1, "next request");
    check_eq_str(req.path[..], "/next", "next path");
    check_eq_i64(http_parse_request(second, 1, req, other), 1, "other upload resumes");
    check_eq_str(req.body[..], "x", "independent upload data");

    let split = find_sub(upload, "2\r\nde", 0);
    check_eq_i64(http_parse_request(upload[..split], 4, req, chunks), 0, "first chunk fits");
    check_eq_i64(http_parse_request(upload, 4, req, chunks), -1, "cumulative body limit");

    // Duplex development uploads can make progress before the trailing CRLF.
    let chunk = "3;foo=1\r\nabc";
    var used: i64 = 0;
    check_eq_i64(http_decode_chunk_step(chunk, req.body, used), 1, "duplex first pull");
    check_eq_str(req.body[..], "abc", "duplex chunk data");
    check_eq_i64(used, chunk.len, "duplex leaves delimiter");
    let tail = "0\r\nX-End: yes\r\n\r\n";
    check_eq_i64(http_decode_chunk_step(tail[..tail.len - 1], req.body, used), 0, "duplex partial trailer");
    check_eq_i64(http_decode_chunk_step(tail, req.body, used), 2, "duplex trailers complete");
    check_eq_i64(used, tail.len, "duplex trailers consumed");
}

fn test_socket_scope() {
    let buf = "chatROOMblueid";
    var sessions: WsSessionRec[>..] = [WsSessionRec {
        open: true, id_off: 12, id_len: 2, worker_off: 0, worker_len: 4, binding_off: 4, binding_len: 4,
        entity_off: 8, entity_len: 4, ..
    }];
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "blue", "id"), 0, "socket owner");
    check_eq_i64(ws_target(sessions[..], buf, "other", "ROOM", "blue", "id"), -1, "socket worker isolation");
    check_eq_i64(ws_target(sessions[..], buf, "chat", "TEAM", "blue", "id"), -1, "socket binding isolation");
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "red", "id"), -1, "socket entity isolation");
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "blue", "other"), -1, "unknown socket");
    sessions[0].open = false;
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "blue", "id"), -1, "closed socket");
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "blue", "id", 0), 0, "pending socket owner");
    check_eq_i64(ws_target(sessions[..], buf, "chat", "ROOM", "red", "id", 0), -1, "pending socket entity isolation");
}

fn main() {
    test_socket_scope();
    test_crypto();
    test_common();
    test_http();
    test_chunked_upload();

    var summary: u8[>..] = [];
    summary.append("dd_test: ");
    format_int(summary, g_passed);
    summary.append(" passed, ");
    format_int(summary, g_failed);
    summary.append(" failed");
    print(summary[..]);

    if g_failed > 0 {
        exit(1);
    }
}
