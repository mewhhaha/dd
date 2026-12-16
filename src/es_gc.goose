// The event driver calls this collector only between top-level commands.
// A native function can hold unregistered object and property indices until
// it returns. Never collect inside a call, a dialog or a microtask checkpoint.
import es_vm;
import os;
import es_lib3;
import es_lib;

fn gc_slots(es: const Es&) -> i64 {
    return es.objs.len + es.props.len + es.els.len + es.env_vals.len + es.mapents.len + es.maptabs.len;
}
fn gc_budget(es: Es&) {
    es.gc_retired = 0;
    let used = gc_slots(es);
    es.gc_next = used + max(16384, used / 4);
    es.gc_node_next = es.nodes.len + 4096;
    es.gc_script_next = es.scripts.len + 2048;
    es.gc_pixel_next = es.ipix.len + max(2097152, es.ipix.len / 4);
    es.gc_byte_next = es.bytes.len + max(2097152, es.bytes.len / 4);
}
fn gc_init(es: Es&, roots: i64) {
    es.scripts.clear();
    es.gc_floor = roots;
    es.gc_candidates.clear();
    es.gc_text_size = 0;
    // The page installs its API with ordinary JavaScript. Keep the native
    // roots, then trace from the window and its hooks before forking. The
    // descriptor objects and scopes used during installation can go away.
    if roots < es.objs.len && gc_reclaim(es) {
        gc_drop_tail(es);
        gc_scratch(es);
    }
    gc_budget(es);
}
fn gc_mark(es: Es&, id: i64) {
    if id >= 0 && id < es.objs.len && !es.gc_live[id] && es.objs[id].cls >= 0 {
        es.gc_live[id] = true;
        es.gc_work.push(id);
    }
}
// Substrings share units. Mark only units belonging to dead managed
// results, then subtract every surviving range, including partial words.
fn gc_low_bits(n: i64) -> u64 {
    if n == 64 { return ~(0 as u64); }
    return ((1 as u64) << (n as u64)) - 1;
}
fn gc_range(es: Es&, start: i64, end: i64, discard: bool) {
    for b in (start / 64)..((end + 63) / 64) {
        let mask = gc_low_bits(min(64, end - b * 64)) & ~gc_low_bits(max(0, start - b * 64));
        if discard { es.gc_drop[b] = es.gc_drop[b] | mask; }
        else { es.gc_drop[b] = es.gc_drop[b] & ~mask; }
    }
}
fn gc_keep_text(es: Es&, id: i64) {
    if id >= 0 && id < es.gc_strings.len { es.gc_strings[id] = false; }
}
// A long value often sits inside a declaration, a URL and its serialized
// attribute. Index the last few possible endpoints of the longer text.
// The signature is only a hint. Require an exact match of the entire range.
fn gc_share_ranges(es: Es&, reverse: bool) {
    es.gc_index.clear();
    es.gc_index.resize(8192, -1);
    for j in es.strs.len {
        let id = if reverse { es.strs.len - 1 - j } else { j };
        let s = es.strs[id];
        if s.len < 512 || s.start + s.len <= es.gc_units_at { continue; }
        let end = s.start + s.len;
        let slot = (str_hash_units(es.units[end-24..end-16]) & 8191) as! i64;
        let prev = es.gc_index[slot];
        if prev >= 0 {
            let other = es.strs[prev >> 4];
            let tail = other.start + other.len - (prev & 15);
            let at = tail - s.len;
            if at == s.start { continue; }
            if at >= other.start && es.units[at..tail] == es.units[s.start..end] {
                gc_range(es, s.start, end, true);
                es.strs[id].start = at;
                es.strs[id].room = -1;
                continue;
            }
        }
        for k in 16 {
            let tail = end - 15 + k;
            let key = (str_hash_units(es.units[tail-24..tail-16]) & 8191) as! i64;
            es.gc_index[key] = (id << 4) | (15 - k);
        }
    }
}
// Unlink before the slot or its text range can be reused. Other names
// with this hash may remain live, including an earlier colliding name.
fn gc_unlink_atom(es: Es&, id: i64) {
    let h = es.strs[id].hash;
    let next = es.strs[id].chain;
    let head = es.atoms.get(h);
    if head {
        var cur: i64 = head;
        if cur == id {
            if next < 0 { es.atoms.remove(h); }
            else { es.atoms.update(h, next) { it = next; }; }
        } else {
            while cur >= 0 {
                if es.strs[cur].chain == id { es.strs[cur].chain = next; break; }
                cur = es.strs[cur].chain;
            }
        }
    }
}
fn gc_text(es: Es&) {
    let share = !es.gc_host && es.units.len >= es.gc_units_at + 1048576;
    if es.gc_candidates.len == 0 && !share { return; }
    for i in es.syms.len { gc_keep_text(es, es.syms[i].desc); }
    for i in es.sources.len { gc_keep_text(es, es.sources[i].name); }
    for i in es.srcs.len { gc_keep_text(es, es.srcs[i].url); }
    for id in es.script_literals { gc_keep_text(es, id); }
    for id in es.sel_names { gc_keep_text(es, id); }
    for file in es.file_faces { gc_keep_text(es, file.name); }
    for i in es.nodes.len {
        let node = es.nodes[i];
        let animated = es.css_over.get(i);
        if animated { gc_keep_text(es, animated); }
        if node.creation_trace >= 0 { gc_keep_text(es, node.creation_trace as i64); }
        gc_keep_text(es, node.data); gc_keep_text(es, node.value); gc_keep_text(es, node.csrc);
        // Old spans remain in the class pool until it is cleared. Only a
        // node with a cached class attribute can still read its own span.
        if node.csrc >= 0 {
            for k in node.cn { gc_keep_text(es, es.cls_pool[node.c0 + k]); }
        }
    }
    for a in es.attrs { gc_keep_text(es, a.val); gc_keep_text(es, a.resolved); }
    if !es.gc_host && es.gc_candidates.len > 0 {
        // CSS values can survive an attribute write in the declaration
        // cache, another document, pseudo styles or an animation snapshot.
        // Layout can still hold the previous text after a DOM edit.
        for i in es.boxes.len { gc_keep_text(es, es.boxes[i].txt); }
        for c in es.cssi { gc_keep_text(es, c.url); }
        for d in es.decls { gc_keep_text(es, d.v.s); }
        for v in es.cvals { gc_keep_text(es, v.s); }
        for v in es.css_base { gc_keep_text(es, v.s); }
        for v in es.css_base_was { gc_keep_text(es, v.s); }
        for v in es.anim_base { gc_keep_text(es, v.s); }
        for v in es.css_prev { gc_keep_text(es, v.s); }
        for m in es.css_moves { gc_keep_text(es, m.was); gc_keep_text(es, m.now); }
        // This memo uses string IDs. Rebuild it on demand after recycling.
        es.css_img_seen.clear();
    }
    // The protocol string cache is weak. Drop entries before the
    // associated IDs can be reassigned to another value.
    for i in es.wire_ids.len {
        let v = es.wire_ids[i];
        if v >= 0 && v < es.gc_strings.len && es.gc_strings[v] { es.wire_ids[i] = -1; }
    }
    es.gc_drop.clear();
    es.gc_drop.resize((es.units.len + 63) / 64, 0);
    for id in es.gc_candidates {
        if es.gc_strings[id] {
            let s = es.strs[id];
            if es.inline_by_str.contains(id) || es.sheet_by_str.contains(id) { continue; }
            if s.len <= 128 && es.recent_text.len > 0 {
                let at = (s.hash & 8191) as! i64;
                if es.recent_text[at] == id { es.recent_text[at] = -1; }
            }
            if s.atom == id { gc_unlink_atom(es, id); }
            gc_range(es, s.start, s.start + s.len, true);
            es.strs[id] = Str { start: 0, len: 0 };
            es.gc_text_free.push(id);
        }
    }
    // URLs, CSS values and decoded response bodies can have the same
    // immutable contents under different string IDs. Share storage only
    // after comparing the entire range. Never merge IDs or atom chains.
    if share {
        gc_share_ranges(es, true);
        gc_share_ranges(es, false);
        es.gc_index.clear();
        es.gc_index.resize(8192, -1);
        for id in es.strs.len {
            let s = es.strs[id];
            if s.len < 512 { continue; }
            let slot = (str_hash(es, id) & 8191) as! i64;
            let prev = es.gc_index[slot];
            if prev >= 0 {
                let t = es.strs[prev];
                if t.start == s.start && t.len == s.len { continue; }
                if t.len == s.len && es.units[t.start..t.start+t.len] == es.units[s.start..s.start+s.len] {
                    gc_range(es, s.start, s.start + s.len, true);
                    es.strs[id].start = t.start;
                    es.strs[id].room = -1;
                    continue;
                }
            }
            es.gc_index[slot] = id;
        }
    }
    // Compaction closes all growable strings, even without a sharing
    // pass. Release unused ends while their room records still exist.
    // The following live-range pass protects overlapping slices.
    for r in es.rooms {
        gc_range(es, r.lo0, r.lo, true);
        gc_range(es, r.hi, r.hi0, true);
    }
    for id in es.strs.len {
        let s = es.strs[id];
        if s.len > 0 { gc_range(es, s.start, s.start + s.len, false); }
    }
    var n: i64 = 0;
    es.gc_index.resize(es.gc_drop.len, 0);
    for b in es.gc_drop.len {
        let mask = es.gc_drop[b];
        es.gc_index[b] = n;
        let start = b * 64;
        let len = min(64, es.units.len - start);
        if mask == 0 && n == start { n += len; continue; }
        if mask == ~(0 as u64) { continue; }
        for i in len {
            if (mask & ((1 as u64) << (i as u64))) != 0 { continue; }
            es.units[n] = es.units[start + i];
            n += 1;
        }
    }
    if n < es.units.len {
        for id in es.strs.len {
            let s = es.strs[id];
            var start: i64 = 0;
            if s.len > 0 {
                let b = s.start / 64;
                let before = s.start % 64;
                let gone = popcount(es.gc_drop[b] & gc_low_bits(before));
                start = es.gc_index[b] + before - (gone as! i64);
            }
            if start != s.start { es.strs[id].start = start; }
            if s.room >= 0 { es.strs[id].room = -1; }
        }
        es.rooms.resize(0);
        es.units.resize(n);
    }
    if share { es.gc_units_at = es.units.len; }
    // Revisit JS results after the last descriptor or JS owner dies.
    var keep: i64 = 0;
    for i in es.gc_candidates.len {
        let id = es.gc_candidates[i];
        let s = es.strs[id];
        if s.managed {
            es.gc_candidates[keep] = id;
            keep += 1;
        }
    }
    es.gc_candidates.resize(keep);
    es.gc_text_size = 0;
}
fn gc_val(es: Es&, v: Val) {
    if v.k == VK_OBJ { gc_mark(es, v.r); }
    if v.k == VK_STR { gc_keep_text(es, v.r); }
}
// Environments and closures form a graph. Visiting every lexical value as
// a root would pin the entire graph even after the last closure dies.
fn gc_scope(es: Es&, env: i64) {
    var id = env;
    while id >= 0 && es.gc_env[id] < 0 {
        es.gc_env[id] = 0;
        let e = es.envs[id];
        if e.global_key >= 0 { gc_keep_text(es, e.global_key & 0xFFFFFFFFFF); }
        for i in e.len { gc_val(es, es.env_vals[e.start + i]); }
        id = e.parent;
    }
}
fn gc_realm(es: Es&, r: Realm) {
    gc_mark(es, r.global); gc_mark(es, r.alone); gc_mark(es, r.hooks);
    gc_node(es, r.doc); gc_node(es, r.focus); gc_node(es, r.hover);
    gc_mark(es, es.realms[r.parent].global);
}
// A global lexical binding or cached CDP function is reachable through
// its realm. It cannot by itself keep a detached frame alive.
fn gc_realm_roots(es: Es&) {
    for i in es.envs.len {
        let key = es.envs[i].global_key;
        if key >= 0 && es.realms[key >> 40].marked { gc_scope(es, i); }
    }
    // An image can keep a decoded buffer or a parsed SVG alive, but
    // CSS resources of an unreachable document are not roots.
    for c in es.cssi {
        if c.doc < 0 { continue; }
        let r = es.doc_realm.get(c.doc);
        if r { if !es.realms[r].marked { continue; } }
        if c.img >= 0 { gc_mark(es, es.imgs[c.img].owner); }
        gc_node(es, c.node);
    }
    for pin in es.gc_owned { if es.realms[pin.realm].marked { gc_mark(es, pin.obj); } }
}
// A suspended frame is owned by a generator, a pending promise reaction
// or a queued job. Its ID is an index in susp, never a JS object number.
fn gc_suspended(es: Es&, id: i64) {
    if es.gc_susp[id] >= 0 { return; }
    es.gc_susp[id] = 0;
    let s = es.susp[id];
    gc_mark(es, s.promise); gc_mark(es, s.queue_first);
    if s.state == GEN_DONE { return; }
    gc_mark(es, s.frame.fobj);
    gc_scope(es, s.frame.env); gc_scope(es, s.frame.entry_env);
    for j in s.h_len { gc_scope(es, es.saved_handlers[s.h_start + j].env); }
    for j in s.stack_len { gc_val(es, es.saved_stack[s.stack_start + j]); }
    gc_val(es, s.frame.thisv); gc_val(es, s.frame.newtarget); gc_val(es, s.ret);
}
fn gc_reply(o: const Obj&) -> bool {
    return o.cls == OC_NATIVE && (o.a == 1497 || o.a == 1498);
}
// These callbacks are ordinary JS references. The only possible
// owners are a reaction, a queued job or a value still reachable from JS.
fn gc_callback(o: const Obj&) -> bool {
    if o.cls != OC_NATIVE { return false; }
    match o.a {
        NATIVE_RESOLVE_FN, NATIVE_REJECT_FN => { return true; },
        922, 923, 924 => { return true; }, // finally
        926, 927, 928, 929 => { return true; }, // all, allSettled, any
        1152 => { return true; }, // Proxy.revocable
        1499 => { return true; }, // CDP binding owned by its execution context
        _ => { return false; },
    }
}
fn gc_roots(es: Es&) {
    // Conservatively retain the builtins, native wrappers and specialized
    // records. Side tables can own these independently of JS reachability.
    // Built-in iterators have no external owner. Trace their targets only
    // while the iterator itself is reachable (including suspended frames).
    for i in es.objs.len {
        let cls = es.objs[i].cls;
        // Proxies and bound calls hold ordinary references in a/b and
        // elements. A permanent root here would retain each frame's globals.
        // The resolver and its promise form an ordinary reachable graph.
        // Regexp programs cache the interned pattern, not the wrapper.
        // Exceptions (including DOMException), dates and boxed primitives
        // live through ordinary references. Their prototypes and custom
        // properties can otherwise keep every removed document alive.
        if i >= es.gc_floor && (cls == OC_ERROR || cls == OC_DATE || cls == OC_STRING ||
            cls == OC_BOOLEAN || cls == OC_NUMBER || cls == OC_SYMBOL) { continue; }
        if i >= es.gc_floor && (cls == OC_PROXY || cls == OC_BOUND || cls == OC_GENERATOR ||
            cls == OC_NODE || cls == OC_BUFFER || cls == OC_HOST || cls == OC_PROMISE || cls == OC_REGEXP ||
            gc_reply(es.objs[i]) || gc_callback(es.objs[i]) || (cls == OC_NATIVE && es.objs[i].a == 718)) { continue; }
        if i < es.gc_floor || (cls != OC_PLAIN && cls != OC_ARRAY && cls != OC_FUNC && cls != OC_ARGUMENTS && cls != OC_ITER && !gc_is_collection(cls)) { gc_mark(es, i); }
    }
    for id in es.seed_pins { gc_mark(es, id); }
    for site in es.gc_templates { gc_mark(es, site.obj); }
    // Wasm tables, globals and stack slots use indices into the host
    // value pool. Keep the pool and wrappers stable for the page lifetime
    // while allowing unrelated JavaScript garbage to be collected.
    for v in es.w_hosts { gc_val(es, v); }
    for v in es.w_hooks { gc_val(es, v); }
    for i in es.w_fns.len {
        let f = es.w_fns[i];
        if f.escaped || (f.inst >= 0 && es.w_insts[f.inst].owner < 0) {
            gc_val(es, f.host);
            gc_mark(es, f.js);
        }
    }
    for i in es.w_mems.len {
        let m = es.w_mems[i];
        if (m.owner < 0 && m.instance < 0) || m.pinned { gc_mark(es, m.owner); gc_mark(es, m.buf); }
    }
    for i in es.w_objs.len { gc_mark(es, es.w_objs[i].js); }
    for i in es.w_exns.len {
        if es.w_exns[i].has { gc_val(es, es.w_exns[i].js); }
    }
    for i in es.realms.len {
        let r = es.realms[i];
        es.realms[i].marked = !r.retired || es.shown == i;
        if es.realms[i].marked { gc_realm(es, r); }
    }
    gc_realm_roots(es);
    gc_mark(es, es.global); gc_mark(es, es.basics);
    gc_val(es, es.exc);
    for i in es.consts.len { gc_val(es, es.consts[i]); }
    for i in es.handles.len {
        gc_val(es, es.handles[i]);
        if i < es.handle_worlds.len && es.handle_group[i] != -2 {
            gc_mark(es, es.realms[es.handle_worlds[i] >> 1].global);
        }
    }
    for i in es.vtmp.len { gc_val(es, es.vtmp[i]); }
    gc_mark(es, es.async_context);
    for i in es.timers.len {
        let t = es.timers[i];
        if !t.live { continue; }
        gc_mark(es, t.async_context);
        gc_val(es, t.fn_v);
        gc_mark(es, t.args);
    }
    for p in es.rejects { gc_mark(es, p); }
    for i in es.jobs.len {
        let j = es.jobs[i];
        gc_mark(es, j.async_context);
        gc_val(es, j.a); gc_val(es, j.b); gc_val(es, j.c);
        if j.kind == JOB_AWAIT { gc_suspended(es, j.d); }
    }
}
// Collection iterators can outlive the wrapper, so trace each table once
// from either owner. Weak entries only keep values alive for reachable keys.
fn gc_collection(es: Es&, tab: i64, weak: bool) {
    if tab < 0 || es.gc_tables[tab] >= 0 { return; }
    es.gc_tables[tab] = 0;
    var e = es.maptabs[tab].first;
    while e >= 0 {
        let item = es.mapents[e];
        if item.live {
            if weak && item.key.k == VK_OBJ && !es.gc_live[item.key.r] {
                // Defer this entry until its key is traced. Reuse hash links
                // until gc_compact_maps rebuilds the index and drops dead entries.
                if es.gc_index.len == 0 { es.gc_index.resize(es.objs.len, -1); }
                es.mapents[e].live = false;
                es.mapents[e].chain = es.gc_index[item.key.r];
                es.gc_index[item.key.r] = e;
            } else {
                gc_val(es, item.key);
                gc_val(es, item.v);
            }
        }
        e = item.next;
    }
}
fn gc_is_collection(cls: i64) -> bool {
    return cls == OC_MAP || cls == OC_SET || cls == OC_WEAKMAP || cls == OC_WEAKSET;
}
fn gc_collection_iterator(o: Obj) -> bool {
    return o.cls == OC_ITER && o.a >= ITK_MAP_ENTRIES && o.a <= ITK_SET_ENTRIES;
}
// Preserve insertion order while rebuilding the hash index. A cursor on
// a deleted entry resumes after its closest surviving predecessor, or at
// the beginning (-2) if every earlier entry in this table was deleted.
fn gc_compact_maps(es: Es&) {
    var count: i64 = 0;
    for i in es.gc_tables.len {
        if es.gc_tables[i] < 0 { continue; }
        es.gc_tables[i] = count;
        es.maptabs[count] = MapTab {};
        count += 1;
    }
    es.maptabs.resize(count);
    es.gc_index.clear();
    es.gc_index.resize(es.mapents.len, -2);
    es.mapidx.clear();
    var n: i64 = 0;
    for i in es.mapents.len {
        let item = es.mapents[i];
        let tab = es.gc_tables[item.tab];
        if tab < 0 { continue; }
        let last = es.maptabs[tab].last;
        if !item.live {
            if last >= 0 { es.gc_index[i] = last; }
            continue;
        }
        let slot = map_slot(tab, map_key_hash(es, item.key));
        var chain: i64 = -1;
        let head = es.mapidx.get(slot);
        if head { chain = head; es.mapidx.update(slot, n) { it = n; }; } else { es.mapidx.insert(slot, n); }
        es.gc_index[i] = n;
        es.mapents[n] = MapEnt { key: item.key, v: item.v, tab: tab, prev: last, chain: chain };
        if last >= 0 { es.mapents[last].next = n; } else { es.maptabs[tab].first = n; }
        es.maptabs[tab].last = n;
        es.maptabs[tab].size += 1;
        n += 1;
    }
    es.mapents.resize(n);
    for i in es.objs.len {
        if !es.gc_live[i] { continue; }
        let o = es.objs[i];
        if gc_is_collection(o.cls) && o.a >= 0 { es.objs[i].a = es.gc_tables[o.a]; }
        if gc_collection_iterator(o) {
            es.objs[i].b = es.gc_tables[o.b];
            if o.c >= 0 { es.objs[i].c = es.gc_index[o.c]; }
        }
    }
}
fn gc_trace(es: Es&) {
    es.gc_index.clear();
    es.gc_susp.clear();
    es.gc_susp.resize(es.susp.len, -1);
    es.gc_await.clear();
    es.gc_await.resize(es.awaits.len, -1);
    es.gc_tables.clear();
    es.gc_tables.resize(es.maptabs.len, -1);
    es.gc_live.resize(0);
    es.gc_live.resize(es.objs.len, false);
    es.gc_env.resize(0);
    es.gc_env.resize(es.envs.len, -1);
    es.gc_strings.resize(0);
    if es.gc_candidates.len > 0 {
        es.gc_strings.resize(es.strs.len, false);
        for id in es.gc_candidates {
            let s = es.strs[id];
            es.gc_strings[id] = s.managed;
        }
    }
    es.gc_nodes.clear();
    es.gc_nodes.resize(es.nodes.len, false);
    // gc_realm traces each live browsing context's document. Other
    // documents, including parser results and replaced initial trees,
    // live as long as a wrapper, descendant or client handle reaches them.
    for i in es.nodes.len { if es.nodes[i].exposed { gc_node(es, i); } }
    if es.nodes.len > 0 { gc_node(es, es.doc); }
    gc_node(es, es.focus); gc_node(es, es.hover);
    for n in es.tops { gc_node(es, n); }
    gc_roots(es);
    gc_drain(es);
    // A window, DOM tree, callback or remote handle can keep a removed
    // frame live. Retain all its globals and prototypes together. Following
    // these edges can in turn discover another removed frame.
    // Standalone WebAssembly.Memory and its current buffer are aliases.
    // Either may be kept by script. A property on one may keep another pair.
    var changed = true;
    while changed {
        changed = false;
        for i in es.realms.len {
            let r = es.realms[i];
            if r.marked || r.global < 0 { continue; }
            if es.gc_live[r.global] || (r.doc >= 0 && es.gc_nodes[r.doc]) ||
               (r.alone >= 0 && es.gc_live[r.alone]) || (r.hooks >= 0 && es.gc_live[r.hooks]) {
                es.realms[i].marked = true;
                gc_realm(es, r);
                changed = true;
            }
        }
        if changed { gc_realm_roots(es); }
        for i in es.w_mems.len {
            let m = es.w_mems[i];
            if m.owner < 0 || m.buf < 0 || es.gc_live[m.owner] == es.gc_live[m.buf] { continue; }
            gc_mark(es, m.owner); gc_mark(es, m.buf);
            changed = true;
        }
        if changed { gc_drain(es); }
    }
    var at: i64 = 0;
    for i in es.gc_owned.len {
        let pin = es.gc_owned[i];
        if es.realms[pin.realm].marked { es.gc_owned[at] = pin; at += 1; }
        else if pin.cdp { es.fn_cache.remove(pin.key); }
        else { es.protos.remove(pin.key); }
    }
    es.gc_owned.resize(at);
    for i in es.cssi.len {
        let doc = es.cssi[i].doc;
        if doc < 0 { continue; }
        let owner = es.doc_realm.get(doc);
        if owner { if !es.realms[owner].marked { css_release_image(es, i); } }
    }
    for i in es.web_fonts.len {
        if !es.realms[es.web_fonts[i].realm].marked { es.web_fonts[i].live = false; }
    }
    for i in 1..es.realms.len {
        let r = es.realms[i];
        if r.marked || r.global < 0 { continue; }
        if slot_realm(es, r.slot) == i { es.place_realm.remove(r.slot); }
        es.targets.remove(i);
        if r.doc >= 0 {
            es.css_img_seen.clear();
            es.css_decode_bytes.remove(r.doc);
            es.doc_realm.remove(r.doc);
        }
        es.realms[i] = Realm { retired: true, slot: -1, gone: true };
        es.free_realms.push(i);
    }
    // Preserve creation order for the per-document settlement hooks.
    var alive: i64 = 0;
    for i in es.slots.len {
        let slot = es.slots[i];
        if slot_realm(es, slot) >= 0 { es.slots[alive] = slot; alive += 1; }
    }
    es.slots.resize(alive);
}
// Retain the entire tree for any reachable wrapper, including a detached
// child whose parent or siblings carry listeners. Backend IDs stay stable.
fn gc_node(es: Es&, n: i64) {
    if n < 0 || es.gc_nodes[n] { return; }
    es.gc_nodes[n] = true;
    es.gc_tree.push(n);
}
fn gc_drain(es: Es&) {
    while es.gc_work.len > 0 || es.gc_tree.len > 0 {
        if es.gc_tree.len > 0 {
            let node = es.gc_tree[es.gc_tree.len - 1];
            let d = es.nodes[node];
            es.gc_tree.pop();
            // Keep the displayed frame alive during a replacement load.
            let img = es.node_img.get(node);
            if img { gc_mark(es, es.imgs[img].owner); }
            let svg = es.node_svg.get(node);
            if svg { gc_node(es, svg); }
            gc_mark(es, d.wrap);
            gc_node(es, d.parent); gc_node(es, d.first); gc_node(es, d.next);
            gc_node(es, d.content); gc_node(es, d.shadow); gc_node(es, d.host);
            continue;
        }
        let id = es.gc_work[es.gc_work.len - 1];
        es.gc_work.pop();
        if es.gc_index.len > 0 {
            var entry = es.gc_index[id];
            while entry >= 0 {
                es.mapents[entry].live = true;
                gc_val(es, es.mapents[entry].v);
                entry = es.mapents[entry].chain;
            }
        }
        let o = es.objs[id];
        if o.cls == OC_FUNC {
            if es.w_fns.len > 0 {
                let fnid = es.w_fn_of.get(id);
                if fnid {
                    let inst = es.w_fns[fnid].inst;
                    if inst >= 0 { gc_mark(es, es.w_insts[inst].owner); }
                    else { gc_val(es, es.w_fns[fnid].host); }
                }
            }
            gc_scope(es, o.b);
            if o.pv.n != 0.0 {
                let key = o.pv.n as! i64;
                gc_keep_text(es, if key < 0 { -key - 1 } else { key - 1 });
            }
            if o.pv.r > 0 { gc_mark(es, es.realms[o.pv.r >> 1].global); }
        }
        // Only these untagged fields hold string IDs. Other classes
        // use the same words for unrelated object or template indices.
        if o.cls == OC_REGEXP { gc_keep_text(es, o.a); }
        if o.cls == OC_ITER && o.a == ITK_STRING { gc_keep_text(es, o.b); }
        if o.cls == OC_ITER && o.a == ITK_REGEXP { gc_keep_text(es, o.c); }
        gc_mark(es, o.proto); gc_val(es, o.pv);
        // Native records also store untagged object references, including
        // home objects, promise capabilities and proxy targets.
        if o.cls == OC_PROMISE {
            let promise = es.promises[o.a];
            gc_val(es, promise.value);
            var r = promise.first;
            while r >= 0 {
                let item = es.reactions[r];
                if item.kind == RK_AWAIT { gc_suspended(es, item.cap); }
                else { gc_mark(es, item.cap); }
                gc_mark(es, item.async_context);
                gc_val(es, item.handler);
                r = item.next;
            }
        }
        else if o.cls == OC_GENERATOR { gc_suspended(es, o.a); }
        else if gc_reply(o) {
            es.gc_await[o.b] = 0;
            gc_mark(es, es.realms[es.awaits[o.b].world >> 1].global);
        }
        else if gc_callback(o) {
            // pv above contains the value/thrower or the paired callback.
            // Element indexes and already-called flags are not object IDs.
            match o.a {
                NATIVE_RESOLVE_FN, NATIVE_REJECT_FN => { gc_mark(es, o.b); gc_mark(es, o.d); },
                922, 924, 1152 => { gc_mark(es, o.b); },
                926, 927, 928, 929 => { gc_mark(es, o.c); },
                1499 => {}, // name atom and context ID, neither is an object
                _ => {},
            }
        }
        else if o.cls == OC_NATIVE && o.a == 718 {
            if o.pv.r > 0 { gc_mark(es, es.realms[o.pv.r >> 1].global); }
        }
        else if o.cls == OC_NODE { gc_node(es, o.a); }
        else if o.cls == OC_HOST { gc_mark(es, o.b); }
        else if o.cls == OC_BUFFER || o.cls == OC_REGEXP { } // offsets, flags and program indices
        else if gc_is_collection(o.cls) { gc_collection(es, o.a, o.cls == OC_WEAKMAP || o.cls == OC_WEAKSET); }
        else if gc_collection_iterator(o) { gc_collection(es, o.b, false); }
        else {
            // Native dispatch IDs can coincide with otherwise dead weak keys.
            if o.cls != OC_FUNC && o.cls != OC_NATIVE { gc_mark(es, o.a); }
            if o.cls != OC_FUNC { gc_mark(es, o.b); }
            gc_mark(es, o.c); gc_mark(es, o.d);
        }
        for i in min(o.el_len, o.el_cap) { gc_val(es, es.els[o.el_start + i]); }
        var p = o.first;
        while p >= 0 {
            let item = es.props[p];
            gc_val(es, item.v); gc_keep_text(es, item.key);
            if item.access > 0 {
                let pair = es.accessors[item.access];
                gc_mark(es, pair.getter); gc_mark(es, pair.setter);
            }
            p = item.next;
        }
    }
}
// Parents precede children, so each parent already has a new index when
// its child moves. Only live closures and suspended frames need rewriting.
fn gc_scopes(es: Es&) {
    var n: i64 = 0;
    var at: i64 = 0;
    for i in es.envs.len {
        if es.gc_env[i] < 0 {
            if es.envs[i].global_key >= 0 { es.global_lex.remove(es.envs[i].global_key); }
            continue;
        }
        let old = es.envs[i];
        var e = old;
        es.gc_env[i] = n;
        if e.parent >= 0 { e.parent = es.gc_env[e.parent]; }
        if e.start != at {
            for j in e.len { es.env_vals[at+j] = es.env_vals[e.start+j]; }
            if e.global_key >= 0 { es.global_lex.update(e.global_key, at) { it = at; }; }
            e.start = at;
        }
        if n != i || old.start != e.start || old.parent != e.parent { es.envs[n] = e; }
        at += e.len;
        n += 1;
    }
    es.envs.resize(n);
    es.env_vals.resize(at);
    for i in es.objs.len {
        let o = es.objs[i];
        if es.gc_live[i] && o.cls == OC_FUNC && o.b >= 0 && es.gc_env[o.b] != o.b {
            es.objs[i].b = es.gc_env[o.b];
        }
    }
    for i in es.susp.len {
        let s = es.susp[i];
        if s.state == GEN_DONE { continue; }
        if s.frame.env >= 0 { es.susp[i].frame.env = es.gc_env[s.frame.env]; }
        if s.frame.entry_env >= 0 { es.susp[i].frame.entry_env = es.gc_env[s.frame.entry_env]; }
        for j in s.h_len {
            let at_h = s.h_start + j;
            let env = es.saved_handlers[at_h].env;
            if env >= 0 { es.saved_handlers[at_h].env = es.gc_env[env]; }
        }
    }
}
// A frame can be suspended more than once, with other suspensions in
// between. Visit the surviving stacks in storage order so each copy moves
// down, never across an unvisited range. Handlers were saved in that order too.
fn gc_suspensions(es: Es&) {
    if es.susp.len > 0 {
        es.gc_index.clear();
        es.gc_index.resize(es.saved_stack.len, -1);
        var kept: i64 = 0;
        for i in es.susp.len {
            if es.gc_susp[i] < 0 { continue; }
            es.gc_susp[i] = kept;
            es.susp[kept] = es.susp[i];
            let s = es.susp[kept];
            if s.state != GEN_DONE {
                es.susp[kept].frame.gen = kept;
                es.gc_index[s.stack_start] = kept;
            }
            kept += 1;
        }
        es.susp.resize(kept);
        var sp: i64 = 0;
        var hp: i64 = 0;
        for i in es.gc_index {
            if i < 0 { continue; }
            let s = es.susp[i];
            for j in s.stack_len { es.saved_stack[sp+j] = es.saved_stack[s.stack_start+j]; }
            for j in s.h_len { es.saved_handlers[hp+j] = es.saved_handlers[s.h_start+j]; }
            es.susp[i].stack_start = sp;
            es.susp[i].h_start = hp;
            sp += s.stack_len;
            hp += s.h_len;
        }
        es.saved_stack.resize(sp);
        es.saved_handlers.resize(hp);
        for i in es.reactions.len {
            if es.reactions[i].kind == RK_AWAIT { es.reactions[i].cap = es.gc_susp[es.reactions[i].cap]; }
        }
        for i in es.jobs.len {
            if es.jobs[i].kind == JOB_AWAIT { es.jobs[i].d = es.gc_susp[es.jobs[i].d]; }
        }
    }
    // Fulfillment and rejection callbacks share one CDP request.
    var n: i64 = 0;
    for i in es.awaits.len {
        if es.gc_await[i] < 0 { continue; }
        es.gc_await[i] = n;
        es.awaits[n] = es.awaits[i];
        n += 1;
    }
    es.awaits.resize(n);
}
// Keep object identities stable. Compact property slots in allocation order
// so cached_field's contiguous-range invariant still holds after collection.
fn gc_sweep(es: Es&) {
    es.gc_index.resize(0);
    es.gc_index.resize(es.props.len, -1);
    es.gc_free = -1;
    for i in es.objs.len {
        if !es.gc_live[i] {
            if es.objs[i].cls == OC_NODE { es.nodes[es.objs[i].a].wrap = -1; }
            if es.objs[i].cls == OC_PROMISE {
                let rec = es.objs[i].a;
                release_reactions(es, rec);
                es.promises[rec] = PromiseRec { first: es.free_promise };
                es.free_promise = rec;
            }
            if es.objs[i].indexed {
                var p = es.objs[i].first;
                while p >= 0 {
                    es.pmap.remove(pkey(i, es.props[p].key));
                    p = es.props[p].next;
                }
            }
            if es.objs[i].cls != -1 || es.objs[i].a != es.gc_free {
                es.objs[i] = Obj { cls: -1, a: es.gc_free };
            }
            es.gc_free = i;
            continue;
        }
        if es.objs[i].cls == OC_GENERATOR { es.objs[i].a = es.gc_susp[es.objs[i].a]; }
        if gc_reply(es.objs[i]) { es.objs[i].b = es.gc_await[es.objs[i].b]; }
        var p = es.objs[i].first;
        while p >= 0 { es.gc_index[p] = 0; p = es.props[p].next; }
    }
    var n: i64 = 0;
    for i in es.props.len {
        if es.gc_index[i] < 0 { continue; }
        es.gc_index[i] = n;
        if i != n { es.props[n] = es.props[i]; }
        n += 1;
    }
    es.props.resize(n);
    // Keep shared pages read-only while their slots stay put. Dead
    // objects have already lost their index entries above. Only moved
    // properties need a new index value, even on a partially moved list.
    es.field_ic.resize(0);
    es.field_ic.resize(FIELD_SITES, FieldCache {});
    for i in es.objs.len {
        let o = es.objs[i];
        if o.first < 0 { continue; }
        let last = es.gc_index[o.last];
        // Properties append monotonically. If the last slot stayed put,
        // none of this object's links moved.
        if o.last == last { continue; }
        es.objs[i].first = es.gc_index[o.first] as i32;
        es.objs[i].last = last as i32;
        var old = o.first;
        while old >= 0 {
            let p = es.gc_index[old];
            let item = es.props[p];
            if item.prev >= 0 && es.gc_index[item.prev] != item.prev { es.props[p].prev = es.gc_index[item.prev] as i32; }
            if item.next >= 0 && es.gc_index[item.next] != item.next { es.props[p].next = es.gc_index[item.next] as i32; }
            if o.indexed && p != old { es.pmap.update(pkey(i, item.key), p) { it = p; }; }
            old = item.next;
        }
    }
    // Remap live accessor pairs before the next collection reuses
    // getter and setter object slots. Index zero denotes a data property.
    if es.accessors.len > 1 {
        es.gc_index.clear();
        es.gc_index.resize(es.accessors.len, -1);
        for p in es.props { if p.access > 0 { es.gc_index[p.access] = 0; } }
        var keep: i64 = 1;
        for i in 1..es.accessors.len {
            if es.gc_index[i] < 0 { continue; }
            es.gc_index[i] = keep;
            if keep != i { es.accessors[keep] = es.accessors[i]; }
            keep += 1;
        }
        es.accessors.resize(keep);
        for i in es.props.len {
            let a = es.props[i].access;
            if a > 0 && es.gc_index[a] != a { es.props[i].access = es.gc_index[a] as i32; }
        }
    }
    // Array storage can include abandoned blocks after growth. Copy only
    // occupied ranges in ascending order, always toward lower addresses.
    es.gc_index.resize(0);
    es.gc_index.resize(es.els.len, -1);
    for i in es.objs.len {
        let o = es.objs[i];
        if o.el_cap > 0 { es.gc_index[o.el_start] = i; }
    }
    n = 0;
    for start in es.els.len {
        let id = es.gc_index[start];
        if id < 0 { continue; }
        let len = min(es.objs[id].el_len, es.objs[id].el_cap);
        if n != start {
            es.objs[id].el_start = n as i32;
            for i in len { es.els[n + i] = es.els[start + i]; }
        }
        if es.objs[id].el_cap != len { es.objs[id].el_cap = len; }
        n += len;
    }
    es.els.resize(n);
}
// Buffers and Wasm memories share a byte arena. At an idle point there are
// no borrowed addresses on either VM stack. Compact in 256-byte blocks so
// overlapping views only need one move and metadata costs 1/32 of the arena.
fn gc_byte_range(es: Es&, start: i64, size: i64) {
    if size <= 0 { return; }
    for i in (start / 256)..((start + size + 255) / 256) { es.gc_index[i] = 1; }
}
fn gc_buffer_size(o: Obj) -> i64 {
    // A resizable JS buffer reserves its limit up front. Wasm buffers only
    // expose current storage, and the memory owns its reserved capacity.
    if o.d >= 0 && (o.d & 1) != 0 { return 0; }
    if o.d >= 0 && (o.d & 4) != 0 { return o.b; }
    return max(o.b, o.c);
}
fn gc_bytes(es: Es&) {
    // Remove reverse entries before the collector reuses wrapper IDs.
    for i in es.w_fns.len {
        let f = es.w_fns[i];
        if f.host.k == VK_OBJ && !es.gc_live[f.host.r] { es.w_fns[i].host = v_undef(); }
        if f.js >= 0 && !es.gc_live[f.js] {
            es.w_fn_of.remove(f.js);
            es.w_fns[i].js = -1;
        }
    }
    for i in es.w_insts.len {
        let owner = es.w_insts[i].owner;
        if owner >= 0 && !es.gc_live[owner] { es.w_insts[i].owner = -1; }
    }
    var views: i64 = 0;
    for i in es.w_shared_views.len {
        let v = es.w_shared_views[i];
        if es.gc_live[v.buffer] {
            es.w_shared_views[views] = v;
            views += 1;
        }
    }
    es.w_shared_views.resize(views);
    if es.bytes.len == 0 && es.w_mems.len == 0 { return; }
    es.gc_index.clear();
    es.gc_index.resize((es.bytes.len + 255) / 256, 0);
    for i in es.w_mems.len {
        let m = es.w_mems[i];
        // An exported memory is reachable via the instance's exports,
        // or independently via a retained Memory or its current buffer.
        let owner = if m.owner >= 0 { m.owner } else { m.instance };
        if owner >= 0 && !es.gc_live[owner] && !m.pinned {
            es.w_mems[i] = WMem {};
        } else { gc_byte_range(es, m.start, m.cap); }
    }
    for i in es.objs.len {
        if es.gc_live[i] && es.objs[i].cls == OC_BUFFER {
            let o = es.objs[i];
            gc_byte_range(es, o.a, gc_buffer_size(o));
        }
    }
    var n: i64 = 0;
    for i in es.gc_index.len {
        if es.gc_index[i] == 0 { continue; }
        let start = i * 256;
        let size = min(256, es.bytes.len - start);
        es.gc_index[i] = n;
        if n != start { for j in size { es.bytes[n + j] = es.bytes[start + j]; } }
        n += size;
    }
    if n == es.bytes.len { return; }
    for i in es.w_mems.len {
        let m = es.w_mems[i];
        es.w_mems[i].start = if m.cap > 0 { es.gc_index[m.start / 256] + m.start % 256 } else { n };
    }
    for i in es.objs.len {
        if es.gc_live[i] && es.objs[i].cls == OC_BUFFER {
            let o = es.objs[i];
            es.objs[i].a = if gc_buffer_size(o) > 0 { es.gc_index[o.a / 256] + o.a % 256 } else { n };
        }
    }
    es.bytes.resize(n);
}

// Canvas snapshots can outlive their source. A JS owner follows the pixels
// through transfers. Decoded images use their JS descriptor as the owner.
fn gc_images(es: Es&) {
    var n: i64 = 0;
    // Visit allocations in increasing pixel offset. Recycled descriptor
    // IDs may point past older still-live images, so ID order is unsafe.
    var live: i64 = 0;
    for j in es.img_order.len {
        let i = es.img_order[j];
        let m = es.imgs[i];
        if m.owner >= 0 && !es.gc_live[m.owner] {
            es.imgs[i] = Img { w: 0, h: 0, at: 0, room: 0 };
            es.img_free.push(i);
            continue;
        }
        es.img_order[live] = i;
        live += 1;
        if n != m.at {
            es.ipix[n..n+m.room].copy_from(es.ipix[m.at..m.at+m.room]);
            es.imgs[i].at = n;
        }
        n += m.room;
    }
    es.img_order.resize(live);
    es.ipix.resize(n);
}
// Only trim a suffix of complete compilation units. A surviving parent can
// instantiate any nested function later. Never move a live PC, template,
// source position or branch target, even in a suspended call.
fn gc_scripts(es: Es&) {
    if es.scripts.len == 0 { return; }
    var limit = es.quiet_tmpls;
    for i in es.objs.len {
        if es.gc_live[i] && es.objs[i].cls == OC_FUNC { limit = max(limit, es.objs[i].a + 1); }
    }
    for i in es.susp.len {
        if es.susp[i].state != GEN_DONE { limit = max(limit, es.susp[i].frame.tmpl + 1); }
    }
    var n = es.scripts.len;
    while n > 0 && es.scripts[n - 1].tmpl >= limit { n -= 1; }
    if n == es.scripts.len { return; }
    let cut = es.scripts[n];
    // A later script may occupy the same program counters. Its tagged
    // literals must get new arrays, even if a previous array survives.
    var keep: i64 = 0;
    for i in es.gc_templates.len {
        let site = es.gc_templates[i];
        if site.pc >= cut.code { es.host_obj_cache.remove(site.pc + 7000000000000); }
        else { es.gc_templates[keep] = site; keep += 1; }
    }
    es.gc_templates.resize(keep);
    es.scripts.resize(n);
    es.script_literals.resize(cut.literals);
    es.tmpls.resize(cut.tmpl);
    es.code.resize(cut.code);
    es.wide_code.resize(cut.wide);
    es.wide_base.resize((cut.code + 255) / 256);
    es.consts.resize(cut.constants);
    es.reductions.resize(cut.reductions);
    es.mark_pc.resize(cut.marks);
    es.mark_pos.resize(cut.marks);
    es.src.resize(cut.src);
    es.srcs.resize(cut.files);
}
// Do not recycle IDs referenced by the previous layout or animation state.
// Free slots have kind zero and use next as a free list link.
fn gc_dom(es: Es&) {
    // Class spans are a lookup cache. The attribute holds the source.
    let classes = es.cls_pool.len > max(2048, es.nodes.len * 4);
    if classes { es.cls_pool.clear(); }
    for i in es.nodes.len {
        if classes { es.nodes[i].csrc = -1; }
        if es.gc_nodes[i] { continue; }
        let d = es.nodes[i];
        if d.kind != NK_ELEMENT && d.kind != NK_TEXT && d.kind != NK_DOCUMENT && d.kind != NK_DOCTYPE { continue; }
        if d.style >= 0 || d.box >= 0 || d.shadow >= 0 || d.content >= 0 ||
            es.css_slot.contains(i) || es.anim_slot.contains(i) || es.css_over.contains(i) { continue; }
        var a = d.attr;
        while a >= 0 {
            let next = es.attrs[a].next;
            es.attrs[a] = DAttr { name: -1, val: -1, next: es.free_attr };
            es.free_attr = a;
            a = next;
        }
        es.node_img.remove(i); es.node_svg.remove(i);
        es.img_size.remove(i); es.img_shape.remove(i); es.tops_shown.remove(i);
        es.nodes[i] = DNode { kind: 0, next: es.free_node };
        es.free_node = i;
        if d.sdirty != 0 { es.sd_full = true; }
    }
}
// Inline declarations and permanent stylesheet rules share the same
// arena. Trace ranges from rules and current attributes, including those
// on detached nodes. Computed styles own copies, never arena offsets.
fn gc_declarations(es: Es&) {
    if es.inline_count < es.inline_next && es.inline_units < 65536 { return; }
    es.inline_units = 0;
    es.gc_index.clear();
    es.gc_index.resize(es.decls.len + 1, -1);
    for r in es.rules {
        for j in r.dn { es.gc_index[r.d0 + j] = 0; }
    }
    var live: i64[>..] = [];
    for a in es.attrs {
        let text = if a.resolved >= 0 { a.resolved } else { a.val };
        let hit = es.inline_by_str.get(text);
        if hit {
            live.push(text); live.push(hit);
            for j in (hit & 65535) { es.gc_index[(hit >> 16) + j] = 0; }
            // get borrows the dictionary slot until the last use of hit.
            es.inline_by_str.remove(text);
        }
    }
    var n: i64 = 0;
    for i in es.decls.len {
        let keep = es.gc_index[i] == 0;
        es.gc_index[i] = n;
        if keep {
            if n != i { es.decls[n] = es.decls[i]; }
            n += 1;
        }
    }
    es.gc_index[es.decls.len] = n;
    es.decls.resize(n);
    for i in es.rules.len { es.rules[i].d0 = es.gc_index[es.rules[i].d0]; }
    es.inline_by_str.clear();
    es.inline_count = live.len / 2;
    for i in es.inline_count {
        let span = live[2*i+1];
        es.inline_by_str.insert(live[2*i], (es.gc_index[span >> 16] << 16) | (span & 65535));
    }
    es.inline_next = es.inline_count + max(256, es.inline_count / 2);
}
// Revisit a group of departed frames once the last one has left.
// With another frame still on screen, bound the accumulated allowance.
fn gc_frames_due(es: const Es&) -> bool {
    if es.gc_retired < 65536 { return false; }
    if es.gc_retired >= 524288 { return true; }
    for i in 1..es.realms.len {
        if es.realms[i].embedded && !es.realms[i].gone { return false; }
    }
    return true;
}
fn gc_idle(es: Es&) {
    let used = gc_slots(es);
    let within = es.inline_next > 0 && !gc_frames_due(es) && es.gc_text_size < 1048576 && (es.gc_host || es.units.len < es.gc_units_at + 1048576) &&
        es.bytes.len < es.gc_byte_next &&
        es.ipix.len < es.gc_pixel_next && es.scripts.len < es.gc_script_next && es.nodes.len < es.gc_node_next;
    if used < es.gc_next && within { return; }
    // The initial DOM is usually live. Allow one further burst before
    // compacting it, regardless of how far the first load overshot the
    // budget. The long-lived host and large text bursts collect promptly.
    if !es.gc_started && !es.gc_host && within {
        es.gc_started = true;
        es.gc_next = used + 8192;
        return;
    }
    let _collected = gc_collect(es);
}
// Free IDs are linked in reverse order by the last sweep. No live
// object is renumbered when the free range at the very end is dropped.
fn gc_drop_tail(es: Es&) {
    var end = es.objs.len;
    while end > es.gc_floor && es.gc_free == end - 1 {
        end -= 1;
        es.gc_free = es.objs[end].a;
    }
    es.objs.resize(end);
}
fn gc_scratch(es: Es&) {
    es.gc_index.clear(); es.gc_live.clear(); es.gc_env.clear(); es.gc_tables.clear();
    es.gc_strings.clear(); es.gc_susp.clear(); es.gc_await.clear(); es.gc_drop.clear();
    es.gc_nodes.clear();
}
fn gc_weight(es: const Es&) -> i64 {
    return es.objs.len * 96 + es.props.len * 40 + es.els.len * 16 + es.env_vals.len * 16 +
        es.envs.len * 32 + es.units.len * 2 + es.bytes.len + es.ipix.len;
}
fn gc_collect(es: Es&) -> bool {
    let before = gc_weight(es);
    if !gc_reclaim(es) { return false; }
    gc_drop_tail(es);
    // Keep scratch resident for small allocations. Give whole pages back
    // after a large document, script or group of frames has gone away.
    if before - gc_weight(es) > 33554432 {
        gc_scratch(es);
        let _trimmed = trim_memory();
    }
    es.gc_started = true;
    gc_budget(es);
    es.collections += 1;
    return true;
}
fn gc_reclaim(es: Es&) -> bool {
    if es.fp != 0 || es.depth != 0 || es.sp != 0 || es.in_jobs || es.w_fp != 0 || es.w_sp != 0 { return false; }
    // At a command boundary there is no unwinding call. Caught values
    // are already in their actual owners (bindings, promises, handles).
    es.exc = v_undef();
    gc_trace(es);
    gc_suspensions(es);
    gc_scripts(es);
    gc_compact_maps(es);
    gc_declarations(es);
    gc_text(es);
    gc_bytes(es);
    gc_images(es);
    gc_scopes(es);
    gc_sweep(es);
    gc_dom(es);
    return true;
}
