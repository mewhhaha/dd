// ECMAScript runtime core: values, UTF-16 strings, atoms, objects and
// properties. Everything lives in flat arenas inside one `Es` root struct
// and is addressed by integer IDs.
import std;
import os;
import dictionary;
import binary;
import math;
import es_math;

// Value kinds.
const VK_UNDEF: i32 = 0;
const VK_NULL: i32 = 1;
const VK_BOOL: i32 = 2;
const VK_NUM: i32 = 3;
const VK_STR: i32 = 4;
const VK_SYM: i32 = 5;
const VK_OBJ: i32 = 6;
const VK_HOLE: i32 = 7;   // array hole / missing
const VK_RETSIG: i32 = 50;  // generator return() completion unwinding as es.exc
const VK_TDZ: i32 = 8;    // uninitialized lexical binding

// A 16-byte value holds a tag, a checked arena index and a full JS Number.
// The VM keeps logical lengths and arithmetic on offsets in i64.
struct Val { k: i32 = 0, r: i32 = 0, n: f64 = 0.0 }

fn v_undef() -> Val { return Val { k: VK_UNDEF, r: 0, n: 0.0 }; }
fn v_null() -> Val { return Val { k: VK_NULL, r: 0, n: 0.0 }; }
fn v_bool(b: bool) -> Val { if b { return Val { k: VK_BOOL, r: 1, n: 0.0 }; } return Val { k: VK_BOOL, r: 0, n: 0.0 }; }
fn v_num(n: f64) -> Val { return Val { k: VK_NUM, r: 0, n: n }; }
fn v_int(n: i64) -> Val { return Val { k: VK_NUM, r: 0, n: n as f64 }; }
fn v_str(id: i64) -> Val { return Val { k: VK_STR, r: id as i32, n: 0.0 }; }
fn v_sym(id: i64) -> Val { return Val { k: VK_SYM, r: id as i32, n: 0.0 }; }
fn v_obj(id: i64) -> Val { return Val { k: VK_OBJ, r: id as i32, n: 0.0 }; }
fn v_hole() -> Val { return Val { k: VK_HOLE, r: 0, n: 0.0 }; }
fn v_tdz() -> Val { return Val { k: VK_TDZ, r: 0, n: 0.0 }; }
fn is_obj(v: Val) -> bool { return v.k == VK_OBJ; }
fn is_nullish(v: Val) -> bool { return v.k == VK_UNDEF || v.k == VK_NULL; }

// Object classes.
const OC_PLAIN: i64 = 0;
const OC_ARRAY: i64 = 1;
const OC_FUNC: i64 = 2;      // a = template, b = env, c = home object, d = fields/class info
const OC_NATIVE: i64 = 3;    // a = native id, b/c/d = data
const OC_BOUND: i64 = 4;     // a = target, elements = [this, ...args]
const OC_ERROR: i64 = 5;
const OC_BOOLEAN: i64 = 6;   // prim in pv
const OC_NUMBER: i64 = 7;
const OC_STRING: i64 = 8;
const OC_SYMBOL: i64 = 9;
const OC_MAP: i64 = 10;      // a = map table id
const OC_SET: i64 = 11;
const OC_REGEXP: i64 = 12;   // a = source str, b = flags bits, c = compiled program id
const OC_DATE: i64 = 13;     // pv number
const OC_PROMISE: i64 = 14;  // a = promise record
const OC_ARGUMENTS: i64 = 15;
const OC_GENERATOR: i64 = 16; // a = suspended frame record
const OC_ITER: i64 = 17;     // built-in iterator: a = kind, b = target, c = index
const OC_HOST: i64 = 18;     // a typed array, see es_typed
const OC_WEAKMAP: i64 = 19;
const OC_WEAKSET: i64 = 20;
const OC_PROXY: i64 = 21;
const OC_BUFFER: i64 = 22;   // a = start in es.bytes, b = length

struct Obj {
    proto: i32 = -1,
    cls: i32 = 0,
    extensible: bool = true,
    callable: bool = false,
    ctor: bool = false,
    indexed: bool = false, // named properties have entries in pmap
    first: i32 = -1,
    last: i32 = -1,
    count: i32 = 0,
    el_start: i32 = 0,
    shape: i32 = -1, // shared index of a contiguous set of built-in properties
    el_len: i64 = 0,
    el_cap: i64 = 0,
    a: i64 = -1,
    b: i64 = -1,
    c: i64 = -1,
    d: i64 = -1,
    pv: Val = Val {},
}

// A bytecode site can see the same object or many consecutive records.
// An offset is only a hint. The live property key and flags decide each hit.
struct FieldCache { object: i64 = -1, prop: i64 = -1, offset: i64 = -1 }
const FIELD_SITES: i64 = 1024;

// Property flags.
const PF_ENUM: i64 = 1;
const PF_WRITE: i64 = 2;
const PF_CONF: i64 = 4;
const PF_ACCESSOR: i64 = 8;
const PF_DELETED: i64 = 16;
const PF_DEFAULT: i64 = 7;
const PF_HIDDEN: i64 = 6; // writable + configurable, not enumerable

// Keep the common data-property record to 40 bytes. Only accessors
// need a getter/setter pair, owned by a single property and reused on
// redefinition. Slot zero is the empty pair.
struct Accessor { getter: i32 = -1, setter: i32 = -1 }
struct Prop {
    key: i64,
    v: Val,
    access: i32 = 0,
    flags: i32 = 7,
    next: i32 = -1,
    prev: i32 = -1,
}

struct Str {
    start: i64,
    len: i64,
    hash: u64 = 0,
    hashed: bool = false,
    managed: bool = false, // can be collected, including traced atoms
    atom: i32 = -1,     // interned twin, -1 unknown
    index: i64 = -2,    // array index value, -1 none, -2 unknown
    chain: i32 = -1,    // next atom with the same hash bucket
    room: i32 = -1,     // where it can grow, -1 nowhere
}
// Units from lo0 to hi0 that a string being added to grows into; lo..hi are taken.
struct Room { lo0: i64, lo: i64, hi: i64, hi0: i64 }

struct Sym { desc: i64 = -1, registered: bool = false }

struct Env { parent: i64, start: i64, len: i64, global_key: i64 = -1 }

// Bytecode offsets relative to the function, never pointers into an arena.
struct Reduction {
    top: i64, limit: i64, acc: i64, left: i64, right: i64, exit: i64,
    term_op: i64, acc_op: i64, warmup: i64 = 8,
}

struct Operand { arg: i64 = -1, constant: i64 = -1, key: i64 = -1, site: i64 = 0 }
struct Leaf {
    a: Operand = Operand {}, b: Operand = Operand {}, c: Operand = Operand {}, d: Operand = Operand {},
    first: i64 = 0, second: i64 = 0, combine: i64 = 0, store: bool = false, choose: bool = false,
}
const HOT_CALLS: i64 = 16;

// Function templates: compiled code for one function.
struct Tmpl {
    code_start: i64 = 0,
    code_len: i64 = 0,
    nparams: i32 = 0,     // declared length
    param_start: i32 = -1, // consecutive argument slots bound at frame entry
    nslots: i32 = 0,      // env size
    flags: i32 = 0,
    name: i32 = -1,       // atom
    src_start: i64 = 0,
    src_end: i64 = 0,
    this_slot: i32 = -1,
    args_slot: i32 = -1,
    newtarget_slot: i32 = -1,
    func_slot: i32 = -1,
    self_slot: i32 = -1,   // self binding for named function expressions
    home_slot: i32 = -1,
    tier: i64 = 0, // calls until hot, then HOT_CALLS + plan index, -1 for generic, below -1 for host specializations
    world: i64 = 0,       // whose globals it sees, see Es.realms
}
const TF_ARROW: i64 = 1;
const TF_ASYNC: i64 = 2;
const TF_GEN: i64 = 4;
const TF_STRICT: i64 = 8;
const TF_CTOR: i64 = 16;      // class constructor
const TF_DERIVED: i64 = 32;   // derived class constructor
const TF_METHOD: i64 = 64;    // method (not constructible)
const TF_SIMPLE_PARAMS: i64 = 128;
const TF_HAS_FIELDS: i64 = 256;
const TF_CLOSED: i64 = 512;   // makes no closures: nothing outlives its environments

struct Source { start: i64, len: i64, name: i64 }

// Map/Set storage.
struct MapEnt { key: Val, v: Val, tab: i64 = -1, next: i64 = -1, prev: i64 = -1, chain: i64 = -1, live: bool = true }
struct MapTab { first: i64 = -1, last: i64 = -1, size: i64 = 0 }

// Promise records.
struct PromiseRec { state: i64 = 0, value: Val = Val {}, first: i64 = -1, last: i64 = -1, handled: bool = false }
struct Reaction { async_context: i64 = -1, kind: i64, cap: i64, handler: Val, next: i64 = -1 }
// Microtasks / jobs.
struct Job { async_context: i64 = -1, kind: i64, a: Val, b: Val, c: Val, d: i64 = 0 }

// Call frames.
// A script's text, from start to end in Es.src. Its first line is `line` of the
// URL's text; l0 and ln: its lines' ends in Es.src_nl, once counted.
// A script and its nested functions form one unit. Instructions and constants
// can refer to each other within the unit by absolute indices.
struct ScriptMark { literals: i64, tmpl: i64, code: i64, wide: i64, constants: i64, reductions: i64, marks: i64, src: i64, files: i64, entry: i64 = -1 }
struct TemplateSite { pc: i64, obj: i64 }
struct Src { start: i64, end: i64, url: i64 = -1, line: i64 = 1, l0: i64 = -1, ln: i64 = 0 }
struct Frame {
    world: i64 = 0,   // inherited from the executing closure
    fobj: i64,
    tmpl: i64,
    pc: i64,
    base: i64,        // stack index of first operand slot
    env: i64,
    entry_env: i64 = -1,  // environment at entry; `env` tracks the current block
    argc: i64,
    args: i64,        // stack index of first argument
    hbase: i64,       // handler stack height at entry
    construct: bool = false,
    newtarget: Val = Val {},
    thisv: Val = Val {},
    stop: bool = false,  // return to native caller when this frame returns
    gen: i64 = -1,       // generator/async object id driving this frame
    callsite: i64 = -1,
}

// A catch handler ignores a generator return() completion; finally does not.
struct Handler { frame: i64, pc: i64, sp: i64, env: i64, is_catch: bool = false }

// Suspended generator/async frame.
struct Suspended {
    frame: Frame,
    stack_start: i64,
    stack_len: i64,
    h_start: i64,
    h_len: i64,
    state: i64 = 0,  // 0 suspended-start, 1 suspended-yield, 2 executing, 3 done
    promise: i64 = -1,
    async_gen: bool = false,
    ret: Val = Val {},  // value carried by a pending return() completion
    queue_first: i64 = -1,
}

// DOM nodes. `wrap` is the JS object for the node, created on demand.
const NK_ELEMENT: i64 = 1;
const NK_TEXT: i64 = 3;
const NK_COMMENT: i64 = 8;
const NK_DOCUMENT: i64 = 9;
const NK_DOCTYPE: i64 = 10;
const NK_FRAGMENT: i64 = 11;
const OC_NODE: i64 = 40;     // a = DOM node id
struct CssMove { node: i64, prop: i64, was: i64, now: i64 }
struct DNode {
    creation_trace: i32 = -1,
    exposed: bool = false, // CDP clients can retain numeric IDs without a JS handle
    kind: i64,
    name: i64 = -1,      // atom: local name
    ns: i64 = 0,         // 0 HTML, 1 SVG, 2 MathML, 3 none
    parent: i64 = -1,
    first: i64 = -1,
    last: i64 = -1,
    next: i64 = -1,
    prev: i64 = -1,
    attr: i64 = -1,      // first attribute
    data: i64 = -1,      // string id of text/comment data
    wrap: i64 = -1,
    content: i64 = -1,   // template content fragment
    shadow: i64 = -1,    // attached shadow root fragment
    host: i64 = -1,      // for a shadow root fragment: its host element
    value: i64 = -1,     // live control value (string id), -1 when pristine
    state: i64 = 0,      // NS_* bits
    sx: f64 = 0.0,       // scroll offsets
    sy: f64 = 0.0,
    values_prev: i64 = -1, // offset of the previous computed values
    style_told: i64 = -1, // and when the page was last told what moves
    style: i64 = -1,     // computed style and principal box in the current pass
    box: i64 = -1,
    csrc: i64 = -1,      // the class attribute its class atoms are of
    c0: i64 = 0,         // and where they are in es.cls_pool
    cn: i64 = 0,
    trace_epoch: i32 = 0,
    sdirty: i32 = 0,     // 1: it and what's under it need styles again; 2: and have them
}
const NS_CHECKED: i64 = 1;
const NS_CHECK_DIRTY: i64 = 2;
const NS_SELECTED: i64 = 4;
const NS_SEL_DIRTY: i64 = 8;
const NS_SCRIPT_DONE: i64 = 16;
const NS_INDETERMINATE: i64 = 32;
// ns: 0 none, else as a node's. local: the name without its prefix, -1 the same.
struct DAttr { name: i64, val: i64, resolved: i64 = -1, next: i64 = -1, ns: i64 = 0, local: i64 = -1 }
struct ParseChange { parent: i64, node: i64, prev: i64, next: i64, added: bool }
// An HTML parse under way (ks_html).
struct Hs {
    base: i64 = 0, fbase: i64 = 0, tbase: i64 = 0, // its parts of hp_stack, hp_fmt and hp_tmodes
    root: i64 = -1,
    pos: i64 = 0, end: i64 = 0,   // the source left, in es.units
    final: bool = false,          // no more source follows
    frag: bool = false,
    ctx: i64 = -1, ctx_ns: i64 = 0, ctx_point: bool = false, ctx_math: bool = false, // a fragment's context element
    mode: i64 = 0, omode: i64 = 0,
    head: i64 = -1, form: i64 = -1,
    frameset_ok: bool = true, foster: bool = false,
    selfclose: bool = false, skip_nl: bool = false,
    raw: i64 = 0, raw_name: i64 = -1,
    quirks: bool = false, scripting: bool = true,
    script: i64 = -1,             // a script ended: it runs before the rest
}

struct RealmRoot { realm: i64, key: i64, obj: i64, cdp: bool = false }

struct PngBand { at: i64, end: i64, sum: i64 }
struct InkRect { x: i64 = 0, y: i64 = 0, end: i64 = 0, bottom: i64 = 0 }
struct PaintSpan { ink: InkRect, color: i64 = 0, mask: i64 = -1, step: i64 = 0, image: i64 = -1 }
struct SpanImage { src: i64, serial: i64, x: f64, y: f64, kx: f64, ky: f64 }
struct FrameLayer {
    revision: i64 = 0,
    node: i64 = -1, key: f64[15] = [0.0;15],
    ink: InkRect = InkRect {}, item: i64 = -1,
}
struct PaintSample { mark: i64 = 0, signature: u64 = 0, changed: bool = false }
// One document of a process, with its own global object.
struct SeedProp { key: i64, v: Val, flags: i32, getter: i32, setter: i32 }
struct SeedEntry { key: Val, v: Val }
struct Realm {
    embedded: bool = false,
    trace_nodes: i32 = 0,
    damage_mark: i64 = 0,
    layout_off: bool = false,
    retired: bool = false, // frame removed, slot cannot navigate again
    marked: bool = false,  // reachable in this collection
    global: i64 = -1,
    alone: i64 = -1,       // globals of the isolated world, in front of the page's own
    hooks: i64 = -1,       // prelude hook object
    ctx: i64 = 1,          // id of its execution context
    slot: i64 = 0,
    parent: i64 = 0,       // the realm of the frame's element
    gone: bool = false,    // another document took its place
    render_ver: i64 = 0,   // last change to this document's connected tree
    // the state of the document while another is shown
    doc: i64 = -1,
    focus: i64 = -1, hover: i64 = -1, adopted: i64 = -1,
    quirks: bool = true, limited: bool = false,
    vw: f64 = 1280.0, vh: f64 = 720.0, dpr: f64 = 1.0,
    mobile: bool = false, print: bool = false, dark: bool = false, reduced: bool = false,
    sx: f64 = 0.0, sy: f64 = 0.0,
    h: Hs = Hs {},
    h_at: i64 = 0, h_stack: i64 = 0, h_fmt: i64 = 0, h_tmodes: i64 = 0, // its parts of Es.parsers
}

// CSS values, declarations, rules and computed styles (ks_css).
struct AxisStyles { at: i64, mode: CVal }
struct CVal { k: i64 = 0, a: f64 = 0.0, b: f64 = 0.0, s: i64 = -1 }
struct VTok { t: i64, a: f64 = 0.0, s: i64 = -1, lo: i64 = 0, hi: i64 = 0, part: i64 = -1 }
// flow: it names a side by the direction text flows in.
struct CssDecl { prop: i64, name: i64, v: CVal, imp: bool, flow: bool = false }
struct CssRule { sel: i64, spec: i64, pe: i64, d0: i64, dn: i64, media: i64, layer: i64, cont: i64 = -1 }
// The condition of an @container rule, and the one it is in.
struct CssCont { text: i64, up: i64 }
// A custom property registered by @property or by script (syntax and initial
// value are strings; -1 for none), and where in es.cvars its initial value is.
struct CssReg { name: i64, syntax: i64, inherits: bool, initial: i64, media: i64 = -1, layer: i64 = -1, slot: i64 = -1 }
struct CssFontRule { offset: i64, layer: i64, media: i64 }
struct CssSheet { fonts: i64 = 0, nfonts: i64 = 0, first: i64, n: i64, uses: i64 = 0, nuses: i64 = 0, named: i64 = 0, nnamed: i64 = 0, regs: i64 = 0, nregs: i64 = 0 }
struct ActRule { rule: i64, origin: i64, root: i64 }
// A custom property (or one only script asks for) of a style, linked to those
// before it and the inherited ones. how: 0 as written, 1 being worked out, 2 in
// a cycle, 3 known (val is -1 when there is none).
struct CssVar { name: i64, val: i64, next: i64, how: i64 = 0, lev: i64 = 0, taint: bool = false }
// A cascade layer inside another (or -1), where it is named, and its place in
// the order once sheets are collected.
struct CssLayer { up: i64, name: i64, seq: i64 = -1, at: i64 = 0 }
// A mention of a layer, under a media condition.
struct CssLayerUse { layer: i64, media: i64 }
struct CssNamedRule { name: i64, body: i64, media: i64, layer: i64, counter: bool = false }
// A counter: its name and value, whether it counts down.
struct Counter { name: i64, n: i64, rev: bool }
struct CssHint { prop: i64, v: CVal, name: i64 = -1 }
// fabs: its font size came from a length, not from a keyword
// Values are immutable once shared. Each node still owns its Style and pseudos.
struct SharedStyle { tag: i64, inherited: i64, start: i64, count: i64, template: Style }
struct Style { node: i64, parent: i64, values: i64 = -1, full: i64 = -1, zoom: f64 = 1.0, parts: bool = false, cols: bool = false, broken: bool = false, deep: bool = false, fabs: bool = false, was_inline: bool = false, vars: i64 = -1, plain_vars: i64 = -2, before: i64 = -1, after: i64 = -1, marker: i64 = -1, bare_before: i64 = -1, bare_after: i64 = -1 }

// Fonts and layout (ks_font, ks_layout).
struct Face {
    names: i64 = 0, names_len: i64 = 0,  // OpenType name table, including collection faces
    em: f64 = 0.0,                    // how much of an em is above the baseline
    ok: bool = false, at: i64 = 0, upem: f64 = 2048.0, asc: f64 = 0.0, desc: f64 = 0.0, gap: f64 = 0.0,
    cmap: i64 = -1, loca: i64 = 0, glyf: i64 = 0, hmtx: i64 = 0, nhm: i64 = 0, nglyphs: i64 = 0, long_loca: bool = false, xh: f64 = 0.0, cap: f64 = 0.0,
    avg: f64 = 0.0, span: f64 = 0.0, // in ems, the width of a character on average and of the box they all fit in
    cff: i64 = 0, cff_chars: i64 = 0, cff_global: i64 = 0, cff_own: i64 = -1, cff_fds: i64 = 0, cff_pick: i64 = 0,
    chain: i64 = -1, chain_n: i64 = 0,      // a list of faces: es.links from here
    ligs_at: i64 = 0, ligs_n: i64 = 0, kerns_at: i64 = 0, kerns_n: i64 = 0, // lookups on es.looks
    fvar: i64 = 0, avar: i64 = 0, gvar: i64 = 0, hvar: i64 = 0, gpos: i64 = 0, gsub: i64 = 0,
    wght: f64 = 0.0, axis: i64 = 0, base: i64 = -1, bold: bool = false, slant: bool = false, // a font's other weights
    cblc: i64 = 0, cbdt: i64 = 0,     // pictures
    whole: bool = false,              // takes the text on by whole pixels
    nokern: bool = false, varied: bool = false, subs_at: i64 = 0, subs_n: i64 = 0, // as the features a style asks for have it
    cmap12: i64 = -1, back: i64 = -1, // back: the face for characters this one lacks (web fonts)
}
// A font of a page: what @font-face rules and FontFace objects declare.
struct WebFont { family: i64, lo: f64, hi: f64, italic: bool, face: i64, realm: i64, live: bool = true, ranges_at: i64 = 0, ranges_n: i64 = 0, wanted: bool = false, owner: i64 = -1, offset: i64 = -1, layer: i64 = -1, priority: i64 = 4000 }
// A font file of the system's, and a picture that stands for a character.
struct FileFace { name: i64, index: i64, face: i64 }
struct Emoji { img: i64 = -1, left: f64 = 0.0, top: f64 = 0.0, ppem: f64 = 1.0 }
// One of a list of faces, and the characters it's for: pairs on es.font_ranges.
struct FaceLink { face: i64, at: i64, n: i64, priority: i64 = 4000 }
// A letter of a drawing's text.
struct SChar {
    u: i64 = 0, node: i64 = -1, off: i64 = 0, units: i64 = 1, el: i64 = -1, st: i64 = -1, path: i64 = -1, keep: bool = false, nth: i64 = 0,
    x: f64 = 1.0e300, y: f64 = 1.0e300, dx: f64 = 1.0e300, dy: f64 = 1.0e300, turn: f64 = 1.0e300, // as its elements say, or UNSET
    face: i64 = 0, g: i64 = 0, adv: f64 = 0.0, gap: f64 = 0.0, wide: f64 = 1.0, px: f64 = 0.0, py: f64 = 0.0, down: f64 = 0.0, held: f64 = 0.0, hid: bool = false,
}
// One box of the layout tree. x/y are relative to the parent box's border box
// (inline-level boxes: to the block container of their lines).
struct LBox {
    node: i64 = -1, st: i64 = -1, kind: i64 = 0,
    top: i64 = 0,             // its place in the top layer, from 1
    parent: i64 = -1, first: i64 = -1, last: i64 = -1, next: i64 = -1,
    t0: i64 = 0, t1: i64 = -1, part: i64 = -1, // the part of its text a box has, and the box of the next part
    lettered: bool = false,   // has a ::first-letter
    anon: bool = false,       // no style of its own; st supplies inherited values
    inl: bool = false,        // inline-level
    ifc: bool = false,        // children are lines of inline content
    out: i64 = 0,             // 0 in flow, 1 float left, 2 float right, 3 absolute, 4 fixed
    x: f64 = 0.0, y: f64 = 0.0, w: f64 = 0.0, h: f64 = 0.0,
    mt: f64 = 0.0, mr: f64 = 0.0, mb: f64 = 0.0, ml: f64 = 0.0,
    pt: f64 = 0.0, pr: f64 = 0.0, pb: f64 = 0.0, pl: f64 = 0.0,
    bt: f64 = 0.0, br: f64 = 0.0, bb: f64 = 0.0, bl: f64 = 0.0,
    mbo: f64 = 0.0,           // bottom margin after collapsing through children
    ax: f64 = 0.0, ay: f64 = 0.0,
    imin: f64 = -1.0, imax: f64 = -1.0, imh: f64 = -1.0,
    b0: f64 = -1.0, b1: f64 = -1.0,   // first and last baseline from the border top
    f0: i64 = 0, fn_: i64 = 0,
    sw: f64 = 0.0, sh: f64 = 0.0,     // scrollable overflow size
    back: i64 = 0,                    // what it scrolls to is before its start: 1 to the left, 2 above
    sux: f64 = 0.0, suy: f64 = 0.0,   // static position of an out-of-flow box
    cdy: f64 = 0.0,           // vertical shift of the content
    txt: i64 = -1,            // text of a text box
    ctl: i64 = 0,             // form control or replaced element kind
    clip: i64 = -1, iclip: i64 = -1, alpha: f64 = 1.0,
    line_fit: f64 = -1.0, // min border width for a single fixed run
    flow_cw: f64 = -1.0, // content width last used for block children
    lw: f64 = -1.0, lh: f64 = -2.0, lc: f64 = -2.0,  // arguments of the last layout
    cspan: i64 = 1, rspan: i64 = 1,
    quirk_h: bool = false, // its height for percentages is of something further out
    marker: i64 = -1, mkind: i64 = 0, mst: i64 = -1, // the mark of a list item, and its style
    grid: i64 = -1,           // of es.ginfo, for a grid
    vertical_stack: bool = false,
    garea: i64 = -1,          // of es.gabs, placement data for an out-of-flow box
    tf: i64 = -1,             // the innermost transform it sits in
    known: i64 = 0,           // 1 a height known before its contents, 2 not
    pct: bool = false,        // has percentages of a height that is not known
    ln: i64 = 0, ln_n: i64 = 0,       // its lines on es.col_lines, in columns
    sl: i64 = 0, sl_n: i64 = 0,       // what it's cut into, on es.slices
    cr: i64 = 0, cr_n: i64 = 0,       // its columns, on es.col_runs
    tbl: i64 = -1, cap_t: f64 = 0.0, cap_b: f64 = 0.0, // of a table: its es.tinfo, and how tall its captions are
    m3: i64 = -1,                     // its transform, in es.form3
    sub: i64 = -1,                    // of a grid whose tracks are those of the one it's in: es.subs
    leg: f64 = 0.0, leg_off: f64 = 0.0, // how much thicker a legend makes the top border, and how far down it puts it
    ruby: i64 = 0,                    // 1 a base and what's written above it, 2 the base, 3 that text
    cut: bool = false, bare: bool = false, hid: bool = false, cont: f64 = 0.0, // without borders of its own; with no background either; how tall what is in it is
    sdx: f64 = 0.0, sdy: f64 = 0.0,   // how far a sticky box has moved
    ostx: i64 = -1, osty: i64 = -1,   // what scrolls it along each axis
    stx: i64 = -1, sty: i64 = -1,     // what scrolls its contents along each axis
}
// k: 1 text, 2 inline box. s/n is a range of es.ltext; d0/dn of the DOM text.
struct Frag { k: i64, box: i64, x: f64, y: f64, w: f64, h: f64, base: f64 = 0.0, s: i64 = 0, n: i64 = 0, d0: i64 = 0, dn: i64 = 0, rev: bool = false, lo: bool = false, ro: bool = false }
// A line of a box in columns: es.frags from f0 to f1 and, of es.col_atoms, a0 to a1.
struct ColLine { y0: f64, y1: f64, f0: i64, f1: i64, a0: i64, a1: i64 }
struct TInfo { cells: i64 = 0, cells_n: i64 = 0, rows: i64 = 0, nr: i64 = 0, cols: i64 = 0, nc: i64 = 0, ev: i64 = 0, eh: i64 = 0, lines: i64 = -1, bt: f64 = 0.0, br: f64 = 0.0, bb: f64 = 0.0, bl: f64 = 0.0, endless: bool = false }
// A border between cells; shut: it is inside of one.
struct TEdge { w: f64 = 0.0, kind: i64 = -1, color: i64 = 0, rank: i64 = 0, shut: bool = false }
// A column: the least and the most it may be, its part of the whole and whether it's of a given width.
struct TCol { lo: f64 = 0.0, hi: f64 = 0.0, pct: f64 = 0.0, fixed: bool = false, w: f64 = 0.0, pos: f64 = 0.0, over: f64 = 0.0 }
// The part of a picture that tiles are of.
struct Cut { on: bool = false, x: f64 = 0.0, y: f64 = 0.0, w: f64 = 0.0, h: f64 = 0.0, iw: f64 = 0.0, ih: f64 = 0.0 }
// What a filter's of: an element (or -1), from its units to the layer's pixels, its box and the view it's in.
struct Flt { n: i64 = -1, kx: f64 = 1.0, ky: f64 = 1.0, tx: f64 = 0.0, ty: f64 = 0.0, bx: f64 = 0.0, by: f64 = 0.0, bw: f64 = 0.0, bh: f64 = 0.0, vw: f64 = 0.0, vh: f64 = 0.0, hot: bool = false }
// A picture in a filter: in es.fx from at, in linear colours or not, and where it shows.
struct FxR { name: i64, at: i64, lin: bool, hot: bool = false, x0: i64, y0: i64, x1: i64, y1: i64 }
struct ColUnit { y0: f64, y1: f64, forced: bool, soft: bool }
struct ColRun { x: f64, y: f64, w: f64, pitch: f64, n: i64, h: f64 }
// A piece of a box, from its corner: what is `off` down of the `all` there is.
struct Slice { x: f64, y: f64, w: f64, h: f64, off: f64, all: f64 }
struct LItem { k: i64, box: i64, tab: f64 = 0.0, s: i64 = 0, n: i64 = 0, d0: i64 = 0, dn: i64 = 0, w: f64 = 0.0, m: f64 = 0.0, brk: bool = false, wrap: bool = true, stuck: i64 = 0, lv: i64 = 0, pl: i64 = 0, rev: bool = false }
struct FloatB { left: bool, x0: f64, x1: f64, y0: f64, y1: f64 }
struct FlexI { box: i64, base: f64, main: f64, cross: f64, lo: f64, hi: f64, grow: f64, shrink: f64, frozen: bool, mm: f64, line: i64, order: f64 }
// A grid track: its sizing functions, size and place. fit: the argument of
// fit-content(), or -1; gb: the gap before it; afit, gone: from an auto-fit
// repetition, and collapsed. The rest is for sizing.
struct GTrack {
    mink: i64, minv: f64, maxk: i64, maxv: f64, base: f64 = 0.0, limit: f64 = 0.0, pos: f64 = 0.0,
    fit: f64 = -1.0, gb: f64 = 0.0, afit: bool = false, gone: bool = false, grow: bool = false, on: bool = false, plan: f64 = 0.0, inc: f64 = 0.0,
}
struct GItem { box: i64, c: i64, r: i64, cs: i64, rs: i64, locked: bool = false, lo: f64 = 0.0, hi: f64 = 0.0, mn: f64 = 0.0, cap: f64 = 0.0, shim: f64 = 0.0, ghost: i64 = 0, hull: i64 = 0, xl: f64 = 0.0, xr: f64 = 0.0, yt: f64 = 0.0, yb: f64 = 0.0 }
// A grid with its parent's tracks: how many columns and rows of it (0: its own), where they
// start, the parent's names of them (es.gn from n0 up to n1), and the sizes, in es.sub_at, or -1.
struct SubGrid { cs: i64 = 0, rs: i64 = 0, c: i64 = 0, r: i64 = 0, n0: i64 = 0, n1: i64 = 0, ct: i64 = -1, rt: i64 = -1 }
struct GName { col: bool, line: i64, name: i64, area: bool = false }
struct GArea { name: i64, c0: i64, c1: i64, r0: i64, r1: i64 }
// A laid out grid's tracks: their sizes in es.gsz from `at` (rows from `rat`).
struct GInfo { at: i64, rat: i64, nc: i64, nr: i64, oc: i64, orw: i64, ac: i64, ar: i64 }
// The area of an absolutely positioned child: how far in from the padding
// edges; d is its bottom counted from the top, or -1e9.
struct GAbs {
    // Grid area offsets, if the containing block is a grid.
    l: f64 = 0.0, r: f64 = 0.0, t: f64 = 0.0, d: f64 = 0.0,
    col: bool = false, row: bool = false, box: i64 = -1,
    // Insets before transforms, resolved against the actual containing block.
    left: f64 = 0.0, right: f64 = 0.0, top: f64 = 0.0, bottom: f64 = 0.0
}
// A transformed box: its matrix (page coordinates to its parent's), the clip
// it is seen through, and the transformed box around it.
struct TForm { parent: i64, clip: i64, a: f64 = 1.0, b: f64 = 0.0, c: f64 = 0.0, d: f64 = 1.0, e: f64 = 0.0, f: f64 = 0.0, g: f64 = 0.0, h: f64 = 0.0, w: f64 = 1.0 }
// A box's whole transform in three dimensions (by columns), from the outermost
// box that it's in one space with (up: its parent's, or -1). That is in what's
// seen through transform base and clip.
struct Form3 { up: i64, base: i64, clip: i64, box: i64, tf: i64 = -1, m: f64[16] = [0.0; 16] }
// r: the innermost rounded clip around here; box and up are a rounded one's
// box and the rounded one around it.
struct Rect { x: f64, y: f64, w: f64, h: f64 }
struct Clip { x0: f64, y0: f64, x1: f64, y1: f64, r: i64 = -1, box: i64 = -1, up: i64 = -1, in_: i64 = -1, own: Rect = Rect { x: -1.0e9, y: -1.0e9, w: 2.0e9, h: 2.0e9 } }
// A colour in its space. `none` has a bit for each component given as that,
// 8 for the alpha.
struct Col { ok: bool, sp: i64 = 0, a: f64 = 0.0, b: f64 = 0.0, c: f64 = 0.0, al: f64 = 1.0, none: i64 = 0 }
// The components of the colour another is made from.
struct Chan { on: bool, k: i64, a: f64, b: f64, c: f64, al: f64 }
// A colour of a mix, and its share.
struct ColShare { c: Col, w: f64 }
// An image a style mentions: how 0 not asked for, 1 asked for, 2 here, 3 broken, 4 free;
// either pixels or the root of an SVG.
struct RasterLayer {
    revision: i64 = 0,
    node: i64, x: f64, y: f64, scale: f64, w: i64, h: i64, at: i64,
    ink: i64[4] = [0; 4], field: i64[4] = [0; 4],
    projection: f64[14] = [0.0; 14], patch: i64 = -1, capacity: i64 = 0, ready: bool = false,
}
struct FillMask { key: f64[31], at: i64, inner: i64[4] }
struct CssImg { used: bool = true, next: i64 = -1, url: i64, doc: i64, how: i64 = 0, img: i64 = -1, node: i64 = -1, w: f64 = 0.0, h: f64 = 0.0 }
struct DItem { k: i64, box: i64, f: i64 = -1 }
struct ZEnt { z: f64, box: i64, sc: bool }
struct Img {
    w: i64, h: i64, at: i64, room: i64, owner: i64 = -1,
    serial: i64 = 0, written: i64 = 0, dirty_start: i64 = 0, dirty_end: i64 = 0,
}
struct GImg { at: i64, w: i64, h: i64, left: i64, top: i64 }
struct GStop { p: f64, c: i64 }
struct OpenI { box: i64, x: f64, shift: f64, cont: bool = false }
// Where a line is: its box's content edges, its baseline and extent.
struct LineAt { x0: f64, y0: f64, y: f64, base: f64, a: f64, d: f64, xh: f64, asc: f64, desc: f64 }

struct HostTimer { async_context: i64 = -1, id: i64, due: i64, fn_v: Val, interval: i64, realm: i64 = 0, args: i64 = -1 }

root struct Es {
    fuel: i64 = -1,
    heap_limit: i64 = 0,
    heap_exceeded: bool = false,
    units: u16[>..] = [],
    recent_text: i64[>..] = [],
    strs: Str[>..] = [], rooms: Room[>..] = [],
    atoms: dictionary<u64, i64> = dictionary<u64, i64> {},
    syms: Sym[>..] = [],
    objs: Obj[>..] = [],
    gc_nodes: bool[>..] = [], gc_tree: i64[>..] = [], gc_pixel_next: i64 = 0,
    collections: i64 = 0, heap_peak: i64 = 0, heap_initial: i64 = 0,
    gc_retired: i64 = 0,
    gc_byte_next: i64 = 0, gc_floor: i64 = 0, gc_free: i64 = -1, gc_next: i64 = 0, gc_started: bool = false,
    gc_strings: bool[>..] = [], gc_text_size: i64 = 0,
    gc_units_at: i64 = 0,
    gc_candidates: i64[>..] = [], gc_text_free: i64[>..] = [], gc_drop: u64[>..] = [],
    gc_host: bool = false,
    gc_susp: i64[>..] = [], gc_await: i64[>..] = [],
    gc_env: i64[>..] = [], gc_tables: i64[>..] = [],
    gc_owned: RealmRoot[>..] = [],
    // The first same-origin frame can supply an immutable image of the
    // browser's built-in JS. Empty in workers and pages without frames.
    seed_custom: bool = false,
    seed_tried: bool = false, seed_valid: bool = false, seed_hooks: i64 = -1,
    seed_index: dictionary<u64, i32> = dictionary<u64, i32> {},
    seed_objs: Obj[>..] = [], seed_props: SeedProp[>..] = [],
    seed_vals: Val[>..] = [], seed_envs: Env[>..] = [],
    seed_entries: SeedEntry[>..] = [], seed_protos: RealmRoot[>..] = [],
    seed_refs: i64[>..] = [], seed_pins: i64[>..] = [],
    gc_templates: TemplateSite[>..] = [], gc_work: i64[>..] = [],
    gc_live: bool[>..] = [], gc_index: i64[>..] = [],
    props: Prop[>..] = [],
    accessors: Accessor[>..] = [],
    field_ic: FieldCache[>..] = [],
    pmap: dictionary<u64, i64> = dictionary<u64, i64> {},
    els: Val[>..] = [],
    envs: Env[>..] = [],
    env_vals: Val[>..] = [],
    tmpls: Tmpl[>..] = [],
    script_literals: i64[>..] = [], // managed name and value operands of scripts
    scripts: ScriptMark[>..] = [], gc_script_next: i64 = 0,
    // Stable word offsets let the interpreter jump without decoding a stream.
    code: u16[>..] = [],
    wide_base: i32[>..] = [],
    wide_code: i32[>..] = [],
    reductions: Reduction[>..] = [],
    leaves: Leaf[>..] = [],
    consts: Val[>..] = [],
    sources: Source[>..] = [],
    src: u8[>..] = [],
    // Where code comes from: the scripts, in order, and the places in src of
    // some of their code, in order.
    srcs: Src[>..] = [],
    src_nl: i64[>..] = [],    // where lines end, of the scripts that has been asked for
    mark_pc: i64[>..] = [],
    mark_pos: i64[>..] = [],
    src_url: i64 = -1,        // of the script to be compiled next
    src_line: i64 = 1,
    syntax_error: i64 = -1,   // what was thrown over the last script that didn't parse
    thrown_pos: i64 = -1,     // of what was thrown last

    // Map/Set
    maptabs: MapTab[>..] = [],
    mapents: MapEnt[>..] = [],
    mapidx: dictionary<u64, i64> = dictionary<u64, i64> {},
    // Each pending callback captures the context map at registration time.
    async_context: i64 = -1,
    // Promises & jobs
    promises: PromiseRec[>..] = [],
    free_promise: i64 = -1, free_reaction: i64 = -1,
    reactions: Reaction[>..] = [],
    jobs: Job[>..] = [],
    bytes: u8[>..] = [],      // contents of all array buffers
    loading_prelude: bool = false,
    quiet_tmpls: i64 = 0,     // functions below this are left out of stack traces
    // The documents of one process. Code belongs to world 2r, the page's own,
    // or 2r+1, the isolated world, of realm r.
    realms: Realm[>..] = [],
    realm: i64 = 0,           // the realm that the host is dealing with
    shown: i64 = 0,           // the realm whose document's state is in `doc`, `vw` and so on
    // Place numbers cross the host boundary. Never recycle them, even
    // when an unreachable document releases its internal realm index.
    next_place: i64 = 1, slots: i64[>..] = [],
    place_realm: dictionary<i64, i64> = dictionary<i64, i64> {},
    free_realms: i64[>..] = [],
    out_slot: i64 = 0,        // the place that the last line of output was about
    doc_realm: dictionary<i64, i64> = dictionary<i64, i64> {}, // document node -> its realm
    hidden_syms: dictionary<i64, i64> = dictionary<i64, i64> {}, // symbols of the prelude
    web_methods: i64 = -1,    // private stateless bindings shared by all page realms
    basics: i64 = -1,         // the globals of the language, as they were at first
    // Bound once by the trusted prelude before the first page command.
    dom_watch: i64 = -1, dom_document: i64 = -1,
    prelude: i64 = -1,        // template of the prelude
    parsers: i64[>..] = [],   // stacks of the parsers of documents not shown
    compile_world: i64 = 0,
    world: i64 = 0,           // world of the CDP call under way
    handle_worlds: i64[>..] = [],
    mod_out: i64[>..] = [],   // see compile_module_source
    rejects: i64[>..] = [],   // promises rejected with nothing handling them yet
    job_head: i64 = 0,
    // VM
    stack: Val[>..] = [],
    sp: i64 = 0,
    frames: Frame[>..] = [],
    fp: i64 = 0,
    max_call_stack_depth: i64 = 2000,
    handlers: Handler[>..] = [],
    hp: i64 = 0,
    susp: Suspended[>..] = [],
    saved_stack: Val[>..] = [],
    saved_handlers: Handler[>..] = [],
    exc: Val = Val {},
    // scratch
    tmp: i64[>..] = [],
    buf: u8[>..] = [],
    ubuf: u16[>..] = [],
    vtmp: Val[>..] = [],
    // well-known objects
    global: i64 = -1,
    global_lex: dictionary<i64, i64> = dictionary<i64, i64> {},
    global_lex_env: i64 = -1,
    timers: HostTimer[>..] = [],
    timer_positions: dictionary<i64, i64> = dictionary<i64, i64> {},
    timer_seq: i64 = 0,
    no_timers: bool = false,
    now_ms: i64 = 0,
    steps: i64 = 0,
    step_limit: i64 = 0,
    console: u8[>..] = [],
    depth: i64 = 0,
    // regex
    re_code: i64[>..] = [],
    re_progs: i64[>..] = [],
    re_caps: i64[>..] = [],
    re_stack: i64[>..] = [],
    re_s_start: i64 = 0,
    re_s_len: i64 = 0,
    re_end: i64 = -1,
    re_flags: i64 = 0,
    re_mods: i64 = 0,    // the flags in force where a pattern is being read
    re_steps: i64 = 0,
    re_depth: i64 = 0,
    re_ncap: i64 = 0,
    re_prog_cache: dictionary<u64, i64> = dictionary<u64, i64> {},
    re_ends: i64[>..] = [],
    re_saved: i64[>..] = [],
    // scratch stacks used with marks across re-entrant calls
    ktmp: i64[>..] = [],
    set_failed: bool = false,
    in_jobs: bool = false,  // a microtask checkpoint is under way
    ba: i64[>..] = [],        // BigInt limbs, see es_bigint
    bb: i64[>..] = [],
    bc: i64[>..] = [],
    bd: i64[>..] = [],
    ibuf: u8[>..] = [],
    jout: u16[>..] = [],
    jind: u16[>..] = [],
    jstk: i64[>..] = [],
    seen: dictionary<i64, i64> = dictionary<i64, i64> {},
    seen_gen: i64 = 0,
    // host hooks
    host_obj_cache: dictionary<i64, i64> = dictionary<i64, i64> {},
    random_state: u64 = 88172645463325252,
    // DOM
    nodes: DNode[>..] = [],
    free_node: i64 = -1, free_attr: i64 = -1, gc_node_next: i64 = 0,
    attrs: DAttr[>..] = [],
    doc: i64 = -1,
    dom_ver: i64 = 0,
    render_all: i64 = 0,   // last change that may affect any document
    render_tree: i64 = 0,  // last mutation in any connected document
    cls_pool: i64[>..] = [],       // elements' class names as atoms
    bl_nodes: i64[>..] = [],       // the elements above the one being styled, from the top
    bl_bits: i64[>..] = [],        // and per one, a filter of the names of it and those above
    bl_tmp: i64[>..] = [],
    bl_ver: i64 = -1,
    sd_full: bool = true,          // must every style be worked out again?
    sd_nodes: i64[>..] = [],       // if not, the elements whose subtrees must
    sd_inc: bool = false,
    sd_styles: i64 = 0,            // how many styles the last whole pass made          // a pass of only those is under way
    sx_struct: i64 = 0,            // what selectors so far look at: where elements are among their siblings
    sx_reverse: bool = false,      // :last-child and other indices counted from the end
    sx_empty: bool = false,        // a text edit can affect :empty
    sx_auto_dir: bool = false,     // a descendant can set an ancestor's direction
    sx_struct_up: bool = false,    // and that above the one they're of
    sx_sib: bool = false,          // siblings before
    sx_has: i64 = 0,               // what is under (:has()), and in what is said of it
    sx_in_has: i64 = 0,
    sx_feats: i64 = 0,
    sx_key: i64 = -1,              // the compound's name, class or id (or attribute) that says most
    sx_key_rank: i64 = 0,
    has_feat: dictionary<i64, bool> = dictionary<i64, bool> {},   // the names, classes and ids
    has_attr: dictionary<i64, bool> = dictionary<i64, bool> {},   // the attributes
    has_any: bool = false,         // anything, as far as can be told
    has_struct: bool = false,      // where elements are among their siblings
    sx_style_attr: bool = false,   // the style attribute
    sx_nth_of: bool = false,       // siblings' other traits
    sel_req: dictionary<i64, i64> = dictionary<i64, i64> {},  // names a selector needs above its subject
    focus: i64 = -1,
    focus_seen: bool = false, // is it :focus-visible?
    hover: i64 = -1,
    protos: dictionary<i64, i64> = dictionary<i64, i64> {},
    sel: i64[>..] = [],
    sel_cache: dictionary<i64, i64> = dictionary<i64, i64> {},
    sel_names: i64[>..] = [], // source and class tokens held by compiled selectors
    sel_out: i64[>..] = [],
    h: Hs = Hs {},
    hp_stack: i64[>..] = [],
    hp_fmt: i64[>..] = [],
    hp_tmodes: i64[>..] = [],
    hp_seen: i64[>..] = [],
    hp_observe: bool = false,
    hp_slots: bool = false,
    hp_custom: bool = false, // registered elements may run constructors during this feed
    hp_tag: i64 = -1,
    hp_prebuilt: i64 = -1,
    hp_changes: ParseChange[>..] = [],
    hp_lines: i64 = 0,
    hp_nb: u16[>..] = [],
    hp_vb: u16[>..] = [],
    hp_an: i64[>..] = [],
    hp_av: i64[>..] = [],
    hp_scripting: bool = true,
    hp_annotation: i64 = -1, hp_encoding: i64 = -1, hp_color: i64 = -1, hp_face: i64 = -1, hp_is: i64 = -1,
    doc_quirks: bool = true,
    doc_limited: bool = false, // the document's doctype is nearly one for quirks mode
    tag_codes: dictionary<i64, i64> = dictionary<i64, i64> {},
    svg_tags: dictionary<i64, i64> = dictionary<i64, i64> {},
    svg_attrs: dictionary<i64, i64> = dictionary<i64, i64> {},
    ents: dictionary<i64, i64> = dictionary<i64, i64> {},
    ents_ready: bool = false,
    wall_ms: f64 = 1767225600000.0,
    // page
    out: u8[>..] = [],          // pending output lines
    wire_ids: i64[>..] = [], // recent long command strings
    wire_text: u16[>..] = [], // transient input for the command parser
    inq: u8[>..] = [],          // input lines that arrived during a dialog
    handles: Val[>..] = [],     // remote objects
    handle_group: i64[>..] = [],
    awaits: Await[>..] = [],
    cdp_scripts: dictionary<i64, i64> = dictionary<i64, i64> {}, // pending template -> execution context and world parity
    fn_cache: dictionary<i64, i64> = dictionary<i64, i64> {},
    exc_seq: i64 = 0,
    dialog_text: i64 = -1,
    shadow_sheets: dictionary<i64, i64> = dictionary<i64, i64> {}, // the same, by shadow root
    css_flow: bool = false,
    hbuf: u16[>..] = [], hint_tags: dictionary<i64, i64> = dictionary<i64, i64> {}, hint_known: dictionary<i64, i64> = dictionary<i64, i64> {}, hint_pool: CssHint[>..] = [],   // see ks_hints
    sub_node: i64 = -1, sub_taint: bool = false, sub_deep: i64 = 0,   // for attr()
    names_used: dictionary<i64, bool> = dictionary<i64, bool> {},   // every id and name an element has had
    keyframes: dictionary<i64, i64> = dictionary<i64, i64> {},   // @keyframes bodies by name
    css_motion: bool = false,  // some style animates or transitions
    css_over: dictionary<i64, i64> = dictionary<i64, i64> {},    // node -> declarations of its running animations
    css_moving: i64[>..] = [],              // elements with an animation-name
    css_slot: dictionary<i64, i64> = dictionary<i64, i64> {},    // node -> its place in css_base
    anim_slot: dictionary<i64, i64> = dictionary<i64, i64> {}, anim_base: CVal[>..] = [], anim_new: i64[>..] = [],   // what elements' animations were, and whose are not
    css_base: CVal[>..] = [],               // styles before animations, to see transitions by
    css_prev: CVal[>..] = [],               // every style of the last pass
    css_held: bool[>..] = [],               // whether a place holds a style
    css_moves: CssMove[>..] = [],           // values that changed under a transition
    quirk_top: bool = false,  // inside quirks mode's body top margin
    quirks: bool = false,     // the document has no doctype
    adopted: i64 = -1,          // text of the adopted style sheets
    img_size: dictionary<i64, i64> = dictionary<i64, i64> {},
    img_shape: dictionary<i64, i64> = dictionary<i64, i64> {},   // a drawing's ratio, in millionths, times 4; plus 1 and 2 for a width and height of its own
    targets: dictionary<i64, i64> = dictionary<i64, i64> {}, // each realm's :target, by id
    ns_uris: i64[>..] = [], // namespaces from the seventh on, as atoms
    vw: f64 = 1280.0,
    vh: f64 = 720.0,
    dpr: f64 = 1.0,
    mobile: bool = false,
    print: bool = false,
    dark: bool = false,
    reduced: bool = false,
    doc_sx: f64 = 0.0,
    // placing boxes: the scrollers along each axis, and sticky positioning
    stx: i64 = -1,
    sty: i64 = -1,
    unstuck: i64 = 0,
    pct_miss: i64 = 0,        // how many such percentages were met
    // what holds fixed boxes, if not the viewport, and its clip
    fcb: i64 = -1,
    fclip: i64 = 0,
    saw_sticky: bool = false,
    doc_sy: f64 = 0.0,
    doc_w: f64 = 0.0, doc_back: bool = false,
    ext_l: f64 = 0.0, ext_t: f64 = 0.0, ext_tf: i64 = -1,   // how far left and up what is being placed reaches, in that transform
    doc_h: f64 = 0.0,
    rect_flat: bool = false, // rectangles come as they are before transforms
    rect_out: f64[>..] = [],
    tforms: TForm[>..] = [],
    cur_tf: i64 = -1,
    form3: Form3[>..] = [], tm3: f64[16] = [0.0; 16], org_z: f64 = 0.0,
    scene: i64 = -1, scene_now: i64 = -1, planes: i64[>..] = [], plane_z: f64[>..] = [], plane_at: i64[>..] = [], dl2: DItem[>..] = [],
    tm: f64[6] = [1.0, 0.0, 0.0, 1.0, 0.0, 0.0],   // the matrix last worked out
    // style
    css_ids: dictionary<i64, i64> = dictionary<i64, i64> {},     // property atom -> id
    css_short: dictionary<i64, i64> = dictionary<i64, i64> {},   // shorthand atom -> code
    css_colors: dictionary<i64, i64> = dictionary<i64, i64> {},
    css_names: i64[>..] = [],
    css_types: u8[>..] = [],
    css_worded: bool[>..] = [],       // properties whose keywords are in css_words
    css_words: dictionary<i64, i64> = dictionary<i64, i64> {},   // property << 32 | word
    css_inh: bool[>..] = [],
    css_init: CVal[>..] = [],
    vt: VTok[>..] = [],
    decls: CssDecl[>..] = [],
    rules: CssRule[>..] = [],
    sheets: CssSheet[>..] = [],
    sheet_by_str: dictionary<i64, i64> = dictionary<i64, i64> {},
    inline_count: i64 = 0, inline_next: i64 = 256, inline_units: i64 = 0,
    inline_by_str: dictionary<i64, i64> = dictionary<i64, i64> {},
    layers: CssLayer[>..] = [],
    css_fonts: CssFontRule[>..] = [],
    layer_uses: CssLayerUse[>..] = [],
    named_rules: CssNamedRule[>..] = [],
    // the rules in es.act by what they ask of an element: the first with a
    // key, and for each rule the next
    rule_first: dictionary<i64, i64> = dictionary<i64, i64> {}, rule_next: i64[>..] = [], rule_pes: dictionary<i64, i64> = dictionary<i64, i64> {},
    rule_stale: bool = true,
    // container queries: the one being read, the sizes of containers (node,
    // width, height) at the last layout, and the one being asked
    conts: CssCont[>..] = [], css_cont: i64 = -1, cq_used: bool = false, cq_again: bool = false, cq_list: f64[>..] = [], cq_at: dictionary<i64, i64> = dictionary<i64, i64> {},
    over_d0: i64 = 0, over_dn: i64 = 0, mq_node: i64 = -1, css_moves_at: i64 = 0, mq_style: bool = false, css_base_was: CVal[>..] = [], css_held_was: bool[>..] = [],
    css_known: dictionary<i64, i64> = dictionary<i64, i64> {},    // properties only the prelude knows
    rule_cand: i64[>..] = [],
    named_use: i64[>..] = [],      // active keyframes and counter styles
    css_seq: i64 = 0,
    named_at: dictionary<i64, i64> = dictionary<i64, i64> {},    // strength of each active named rule
    hints: CssHint[>..] = [],      // presentational hints of the element being styled
    sel_ns: i64[>..] = [],      // the prefixes declared in the sheet being read, and their namespaces
    sel_anchor: i64 = -1, sel_ns_any: i64 = -1, sel_ns_open: bool = false,
    imp_props: i64[>..] = [],      // properties an !important declaration sets on it
    cur_imp: bool = false,
    cur_at: i64 = 0, cur_key: i64 = 0,   // the place in mlist of the rule being applied, and its key
    ilist: i64[>..] = [], ikeys: i64[>..] = [],     // places in mlist, in order for !important
    ua_sheet: i64 = -1,
    ua_selectors: i64 = 0, ua_layers: i64 = 0, ua_conts: i64 = 0,
    sheet_limit: i64 = 256, selector_limit: i64 = 65536,
    sheet_units: i64 = 0, sheet_unit_limit: i64 = 524288,
    act: ActRule[>..] = [],
    mlist: i64[>..] = [],       // matched rules of the element being styled
    mkeys: i64[>..] = [],
    styles: Style[>..] = [],
    cvals: CVal[>..] = [],
    axis_styles: AxisStyles[>..] = [], axis_box: i64 = -1, axis_lr: bool = false,
    shared_at: dictionary<i64, i64> = dictionary<i64, i64> {},
    shared_styles: SharedStyle[>..] = [],
    shared_rules: i64[>..] = [],
    node_dependent: bool = false,
    cvars: CssVar[>..] = [],
    root_vars: i64 = -1,
    root_var_at: dictionary<i64, i64> = dictionary<i64, i64> {},
    told_vars: CssVar[>..] = [], told_styles: Style[>..] = [], css_told: bool = true, kept_seen: i64[>..] = [], css_easing: i64[>..] = [],  // the styles when motion() was last asked; elements with transitions
    // styles of pseudo-elements only script asks for, by 65536 * style + name
    style_pes: dictionary<i64, i64> = dictionary<i64, i64> {},
    // registered custom properties: those read, the places of those in effect,
    // those script registers, and what counts
    css_regs: CssReg[>..] = [], reg_use: i64[>..] = [], reg_js: CssReg[>..] = [], regs: CssReg[>..] = [], reg_at: dictionary<i64, i64> = dictionary<i64, i64> {}, reg_st: i64 = -1,
    cvstack: i64[>..] = [],
    cvup: i64 = -1,
    style_ver: i64 = -1,
    root_fs: f64 = 16.0, root_st: i64 = -1,
    // whose fonts, line height and siblings units and functions speak of
    cx_st: i64 = -1, cx_lh: i64 = -1, cx_node: i64 = -1,
    fs_base: f64 = 16.0, cx_zoom: f64 = 1.0, // cx_zoom: how much bigger than they say lengths are to be
    // fonts
    faces: Face[>..] = [],
    fdata: u8[>..] = [],
    gids: dictionary<i64, i64> = dictionary<i64, i64> {},
    advs: dictionary<i64, f64> = dictionary<i64, f64> {},
    kerns: dictionary<i64, i64> = dictionary<i64, i64> {},   // face, left, right glyph -> font units
    face_of: dictionary<i64, i64> = dictionary<i64, i64> {}, // of a font-family list, weight and style
    web_fonts: WebFont[>..] = [],
    links: FaceLink[>..] = [],
    font_ranges: i64[>..] = [],
    shown_by: dictionary<i64, i64> = dictionary<i64, i64> {},
    insts: dictionary<i64, i64> = dictionary<i64, i64> {},
    looks: i64[>..] = [],
    wpix: i64[>..] = [], whuf: i64[>..] = [], wtab: i64[>..] = [], wcache: i64[>..] = [], ypix: u8[>..] = [], vpc: i64[>..] = [], vpp: i64[>..] = [], // reading WebP images
    gv_x: f64[>..] = [], gv_y: f64[>..] = [], gv_t: f64[>..] = [],
    // layout
    layout_ver: i64 = -1,
    flow_inline: bool = false,
    box_inherited: bool = false,
    flow_ver: i64 = -1, flow_node: i64 = -1, // candidate for retaining the box tree
    flow_base: i64 = -1, // layout version before the edit
    flow_edit: i64 = 0, // -1 after a removal, 1 for a text edit or replacement
    flow_reuse: bool = false, flow_checked: bool = false,
    placement_pending: bool = false,
    flow_frags: i64 = 0, flow_text: i64 = 0,
    layout_seq: i64 = 0,        // counts layouts
    dl_ver: i64 = -1,
    // What's selected, to be painted as that: which of a text's or a text
    // control's units, by node.
    // what is in the top layer, the lowest first; those of it that would show
    tops: i64[>..] = [], tops_shown: dictionary<i64, i64> = dictionary<i64, i64> {},
    inner_sel: bool = false,
    // the lines left before a box is cut short, and the last of those
    clamp: i64 = -1, clamp_box: i64 = -1, clamp_over: bool = false, clamp_f0: i64 = 0, clamp_f1: i64 = 0, clamp_x: f64 = 0.0, clamp_y: f64 = 0.0,
    sel_at: dictionary<i64, i64> = dictionary<i64, i64> {}, sel_lo: i64[>..] = [], sel_hi: i64[>..] = [],
    damage_clock: i64 = 0, damage_samples: PaintSample[>..] = [],
    rough_rects: Rect[>..] = [], rough_order: i64[>..] = [],
    boxes: LBox[>..] = [],
    frags: Frag[>..] = [],
    flt: Flt = Flt {}, fpx: f32[>..] = [], fx_hot: bool = false, fxr: FxR[>..] = [], fxn: f64[>..] = [], fx_lin: f64[>..] = [], fx_gam: f64[>..] = [], fx_perm: i64[>..] = [], fx_grid: f64[>..] = [],
    tile_cut: Cut = Cut {},
    subs: SubGrid[>..] = [], sub_at: f64[>..] = [], gn_sub: i64 = -1,
    tinfo: TInfo[>..] = [], tcells: GItem[>..] = [], trows: i64[>..] = [], tcols: i64[>..] = [], tedge: TEdge[>..] = [], tlines: f64[>..] = [], tc: TCol[>..] = [],
    col_deep: i64 = 0, col_lines: ColLine[>..] = [], col_atoms: i64[>..] = [], col_runs: ColRun[>..] = [], slices: Slice[>..] = [],
    cut_units: ColUnit[>..] = [], cut_next: bool = false, cuts: f64[>..] = [], cut_m: i64 = 0, cut_n: i64 = 0, cut_pitch: f64 = 0.0, cut_top: f64 = 0.0, cut_h: f64 = 0.0,
    keep_bits: dictionary<i64, i64> = dictionary<i64, i64> {},
    ltext: u16[>..] = [],
    items: LItem[>..] = [],
    // see ks_bidi
    bd_c: i64[>..] = [], bd_t: i64[>..] = [], bd_w: i64[>..] = [], bd_l: i64[>..] = [], bd_m: i64[>..] = [], bd_i: i64[>..] = [],
    bd_s: i64[>..] = [], bd_k: i64[>..] = [], bd_p: i64[>..] = [], bd_x: i64[>..] = [], bd_v: i64[>..] = [], bd_open: i64[>..] = [], bd_out: LItem[>..] = [],
    floats: FloatB[>..] = [],
    fl_mark: i64 = 0,
    bfc_x: f64 = 0.0,
    bfc_y: f64 = 0.0,
    fx: FlexI[>..] = [],
    gt: GTrack[>..] = [],
    gi: GItem[>..] = [],
    gn: GName[>..] = [], gn_at: i64 = -1, gn_col: bool = false,
    gar: GArea[>..] = [],
    gstack: i64[>..] = [], ih: f64 = -1.0, gap_px: u8[>..] = [], free_box: i64 = -1, grid_of: i64 = -1, grid_in: f64 = -1.0, stretch_box: i64 = -1, stretch_h: f64 = 0.0, ginfo: GInfo[>..] = [], gsz: f64[>..] = [], gabs: GAbs[>..] = [], gt_total: f64 = 0.0,
    gocc: i64[>..] = [],
    clips: Clip[>..] = [],
    dl: DItem[>..] = [],
    zl: ZEnt[>..] = [],
    opens: OpenI[>..] = [],
    il_ws: bool = true,
    // painting
    segs: f64[>..] = [],
    gl_flag: i64[>..] = [],
    gl_x: f64[>..] = [],
    gl_y: f64[>..] = [],
    acc: f64[>..] = [],
    cv_num: f64[>..] = [], cv_cov: f64[>..] = [], cv_run: f64[>..] = [], cv_pts: f64[>..] = [], // canvas
    gcache: dictionary<i64, i64> = dictionary<i64, i64> {},
    gimgs: GImg[>..] = [],
    gcov: u8[>..] = [],
    sh_on: bool = false,   // glyphs go to sh_buf, for a shadow
    sh_x: i64 = 0, sh_y: i64 = 0, sh_w: i64 = 0, sh_h: i64 = 0,
    sh_buf: f64[>..] = [],
    sh_tmp: f64[>..] = [],
    gaps: f64[>..] = [],   // where an underline makes room for letters, in pairs
    gstops: GStop[>..] = [],
    capture_peak: i64 = 0, // RGB bytes since the last screenshot trim
    fb: u8[>..] = [],
    fb_at: i64 = 0,    // start of the active layer in the RGB stack
    la: u8[>..] = [],         // alpha of the layer; the framebuffer itself is opaque
    la_at: i64 = 0,    // start of the active layer in the alpha stack
    scan_row: u8[>..] = [],
    fill_ink: i64[4] = [0; 4],
    fill_inner: i64[4] = [0; 4],
    frame_ready: bool = false, frame_allow: bool = false, frame_partial: bool = false,
    frame_key: f64[6] = [0.0;6], frame_layers: FrameLayer[>..] = [],
    frame_clip: InkRect = InkRect {}, frame_damage: InkRect[>..] = [],
    record_spans: bool = false, span_failed: bool = false, span_ready: bool = false,
    span_count: i64 = 0, span_change: i64 = -1, spans: PaintSpan[>..] = [],
    span_image_count: i64 = 0, span_images: SpanImage[>..] = [],
    span_bg: i64 = 0, span_width: i64 = 0, span_height: i64 = 0,
    scene_capture: i64 = -1, // which capture owns the saved PNG bands
    png_bands: PngBand[>..] = [], png_saved: u8[>..] = [],
    raster_ver: i64 = -1, raster_motion: dictionary<i64, i64> = dictionary<i64, i64> {},
    raster_layers: RasterLayer[>..] = [], raster_rgba: u8[>..] = [], raster_patches: u8[>..] = [],
    fill_mask: u8[>..] = [], fill_cache: FillMask[>..] = [], fill_at: i64 = 0,
    lay: u8[>..] = [],        // a finished layer, 4 bytes a pixel
    in_layer: bool = false,
    pw: i64 = 0, ph: i64 = 0,
    p_x: f64 = 0.0, p_y: f64 = 0.0, p_s: f64 = 1.0,
    cx0: i64 = 0, cy0: i64 = 0, cx1: i64 = 0, cy1: i64 = 0,
    canvas_box: i64 = -1,
    cmask: u8[>..] = [],      // what the rounded clips let through
    clip_base: i64 = -1, p_exact: bool = false, cm_on: bool = false, cm_for: i64 = -1, clip_now: i64 = 0,
    any_blend: bool = false,
    css_decode_bytes: dictionary<i64, i64> = dictionary<i64, i64> {},
    css_free: i64[>..] = [],
    cssi: CssImg[>..] = [], css_imgs: dictionary<i64, i64> = dictionary<i64, i64> {}, css_img_seen: dictionary<i64, i64> = dictionary<i64, i64> {},
    // colours: what relative ones' letters are, the current colour, is it dark
    chan: Chan = Chan { on: false, k: 0, a: 0.0, b: 0.0, c: 0.0, al: 0.0 }, col_cur: i64 = 255, col_night: bool = false, col_any: bool = false,
    col_names: i64[>..] = [], col_light: dictionary<i64, i64> = dictionary<i64, i64> {}, col_dark: dictionary<i64, i64> = dictionary<i64, i64> {},
    col_memo: dictionary<i64, i64> = dictionary<i64, i64> {}, col_stack: ColShare[>..] = [], calc_turn: bool = false,
    pmi: f64[6] = [1.0, 0.0, 0.0, 1.0, 0.0, 0.0], cv_out: f64[>..] = [], act_held: ActRule[>..] = [],
    cnt_buf: u16[>..] = [], cnts: Counter[>..] = [], cnt_mark: i64 = 0, cnt_item: i64 = -1, cnt_sum: i64 = 0, cnt_last: i64 = 0, cnt_done: bool = false, mark_kind: i64 = 0, quote_at: i64 = 0,
    cstyles: dictionary<i64, i64> = dictionary<i64, i64> {}, any_marker: bool = false, any_letter: bool = false, hosted: bool = false, fallen: bool = false, emoji_is: i64 = -2,
    falls: dictionary<i64, i64> = dictionary<i64, i64> {}, falls_asked: dictionary<i64, i64> = dictionary<i64, i64> {}, fall_list: FileFace[>..] = [], file_faces: FileFace[>..] = [], emojis: Emoji[>..] = [], emoji_at: dictionary<i64, i64> = dictionary<i64, i64> {}, feats_used: bool = false,
    feat_of: dictionary<i64, i64> = dictionary<i64, i64> {}, feat_faces: dictionary<i64, i64> = dictionary<i64, i64> {}, caps_st: dictionary<i64, i64> = dictionary<i64, i64> {},
    svg_lent: i64[>..] = [], line_blank: bool = false, svg_w: f64 = 0.0, svg_h: f64 = 0.0, schars: SChar[>..] = [], slist: f64[>..] = [], sspans: i64[>..] = [], svg_sp: bool = false, svg_names: i64[>..] = [],
    node_svg: dictionary<i64, i64> = dictionary<i64, i64> {}, // the SVG an <img> shows
    pm: f64[6] = [1.0, 0.0, 0.0, 1.0, 0.0, 0.0], // path points through this
    // images
    imgs: Img[>..] = [], img_serial: i64 = 0,
    // Pixel allocation order is independent of reusable descriptor IDs.
    img_order: i64[>..] = [], img_free: i64[>..] = [],
    ipix: u8[>..] = [],       // RGBA pixels of all of them
    node_img: dictionary<i64, i64> = dictionary<i64, i64> {}, // image shown by an element
    // Legacy text tables are loaded only for pages that request them.
    charset_index: u32[>..] = [], charset_reverse: u16[>..] = [],
    charset_last: i64 = -1,
    isrc: u8[>..] = [], idat: u8[>..] = [], itmp: u8[>..] = [], ipal: i64[>..] = [],
    huf: i64[>..] = [], hlen: i64[>..] = [], hlen2: i64[>..] = [],
    lz_pre: i64[>..] = [], lz_byte: i64[>..] = [], lz_stack: i64[>..] = [],
    jcoef: i32[>..] = [], jcodes: i64[>..] = [], icos: f64[>..] = [],
    vpix: i64[>..] = [], vtok: i64[>..] = [], vcount: i64[>..] = [], vcode: i64[>..] = [], vweight: i64[>..] = [], vparent: i64[>..] = [],
    under: i64 = 255,         // 0 or 255: the grey under a page without a background
    clear_back: bool = false, // screenshots keep the page's transparency
    fa: u8[>..] = [],         // alpha of the framebuffer, when it has any
    zin: u8[>..] = [],
    zout: u8[>..] = [],
    zhash: i64[>..] = [],
    root_box: i64 = -1,
    // WebAssembly: what the modules say
    w_src: u8[>..] = [],
    w_pos: i64 = 0,
    w_end: i64 = 0,
    w_bad: bool = false,
    w_msg: u8[>..] = [],
    w_types: WType[>..] = [],
    w_pool: i64[>..] = [],
    w_groups: dictionary<i64, i64> = dictionary<i64, i64> {},
    w_key: u8[>..] = [],
    w_mods: WMod[>..] = [],
    w_tix: i64[>..] = [],
    w_imps: WName[>..] = [],
    w_exps: WName[>..] = [],
    w_ftypes: i64[>..] = [],
    w_refs: i64[>..] = [],
    w_mtabs: WLim[>..] = [],
    w_mmems: WLim[>..] = [],
    w_mglobs: WGlob[>..] = [],
    w_mtags: i64[>..] = [],
    w_melems: WElem[>..] = [],
    w_inits: i64[>..] = [],
    w_mdatas: WData[>..] = [],
    w_customs: WName[>..] = [],
    w_codes: WCode[>..] = [],
    w_code: i64[>..] = [],
    w_tries: WTry[>..] = [],
    w_cmax: i64 = 64,
    // the function being read
    v_t: i64[>..] = [],
    v_c: WCtl[>..] = [],
    v_l: i64[>..] = [],
    v_ls: i64[>..] = [],
    v_li: i64[>..] = [],
    v_lt: i64[>..] = [],
    v_h: i64 = 0,
    v_max: i64 = 0,
    v_const: bool = false,
    v_eh: i64 = 0, // exception encoding for the module being read
    v_rs: i64 = 0,
    v_rn: i64 = 0,
    // what there is while they run
    w_insts: WInst[>..] = [],
    w_links: i64[>..] = [],
    w_fns: WFn[>..] = [],
    w_fn_of: dictionary<i64, i64> = dictionary<i64, i64> {},
    w_tabs: WTab[>..] = [],
    w_te: u64[>..] = [],
    w_mems: WMem[>..] = [],
    w_shared_views: WSharedView[>..] = [],
    w_globs: WGlo[>..] = [],
    w_tags: i64[>..] = [],
    w_objs: WObj[>..] = [],
    w_od: u64[>..] = [],
    w_obj_of: dictionary<i64, i64> = dictionary<i64, i64> {},
    w_exns: WExn[>..] = [],
    w_exn_of: dictionary<i64, i64> = dictionary<i64, i64> {},
    w_hosts: Val[>..] = [],
    w_host_of: dictionary<u64, i64> = dictionary<u64, i64> {},
    w_st: u64[>..] = [],
    w_sp: i64 = 0,
    w_fr: WFrame[>..] = [],
    w_fp: i64 = 0,
    w_thrown: i64 = -1,
    w_hooks: Val[>..] = [],   // functions of scripts: a trap's error, a function, an exception, a list
}
// WebAssembly, see es_wasm. Types of values are numbers: 1 i32, 2 i64, 3 f32,
// 4 f64, 5 v128, 6 and 7 the packed i8 and i16, and 16 + 2 * heap type + (1
// when null may be one) for references; heap types from 16 on are numbers of
// w_types, plus 16. Types are the same exactly when their numbers are.
struct WType { kind: i64 = 0, fin: bool = true, sup: i64 = -1, start: i64 = 0, np: i64 = 0, nr: i64 = 0 }
struct WLim { t: i64 = 0, lo: u64 = 0, hi: u64 = 0, has: bool = false, big: bool = false, shared: bool = false, init: i64 = -1 }
struct WGlob { t: i64 = 0, mutable: bool = false, init: i64 = -1 }
struct WElem { t: i64 = 0, mode: i64 = 0, tab: i64 = 0, at: i64 = -1, start: i64 = 0, n: i64 = 0 }
struct WData { mode: i64 = 0, mem: i64 = 0, at: i64 = -1, start: i64 = 0, n: i64 = 0 }
struct WName { m: i64 = -1, n: i64 = -1, kind: i64 = 0, idx: i64 = 0 }
struct WCode { pc: i64 = 0, ty: i64 = 0, ps: i64 = 0, rs: i64 = 0, ls: i64 = 0, max: i64 = 0, t0: i64 = 0, t1: i64 = 0 }
struct WTry { from: i64 = 0, to: i64 = 0, at: i64 = 0, n: i64 = 0 }
struct WMod {
    types: i64 = 0, ntypes: i64 = 0, imps: i64 = 0, nimps: i64 = 0, funcs: i64 = 0, nfuncs: i64 = 0, ifuncs: i64 = 0,
    tabs: i64 = 0, ntabs: i64 = 0, itabs: i64 = 0, mems: i64 = 0, nmems: i64 = 0, imems: i64 = 0, globs: i64 = 0, nglobs: i64 = 0, iglobs: i64 = 0,
    tags: i64 = 0, ntags: i64 = 0, itags: i64 = 0, exps: i64 = 0, nexps: i64 = 0, start: i64 = -1, elems: i64 = 0, nelems: i64 = 0,
    datas: i64 = 0, ndatas: i64 = 0, count: i64 = -1, codes: i64 = 0, ncodes: i64 = 0, customs: i64 = 0, ncustoms: i64 = 0, refs: i64 = 0, src: i64 = 0, len: i64 = 0,
}
struct WInst { owner: i64 = -1, mod: i64 = 0, funcs: i64 = 0, tabs: i64 = 0, mems: i64 = 0, globs: i64 = 0, tags: i64 = 0, elems: i64 = 0, datas: i64 = 0 }
struct WFn { escaped: bool = false, ty: i64 = 0, inst: i64 = -1, code: i64 = -1, idx: i64 = 0, ps: i64 = 0, rs: i64 = 0, host: Val = Val {}, js: i64 = -1 }
struct WTab { t: i64 = 0, start: i64 = 0, len: i64 = 0, cap: i64 = 0, hi: u64 = 0, has: bool = false, big: bool = false }
struct WSharedView { memory: i64, buffer: i64 }
struct WMem { instance: i64 = -1, owner: i64 = -1, pinned: bool = false, start: i64 = 0, len: i64 = 0, cap: i64 = 0, hi: u64 = 0, has: bool = false, big: bool = false, shared: bool = false, buf: i64 = -1 }
struct WGlo { t: i64 = 0, mutable: bool = false, lo: u64 = 0, hi: u64 = 0 }
struct WObj { t: i64 = 0, start: i64 = 0, n: i64 = 0, js: i64 = -1 }
struct WExn { tag: i64 = 0, start: i64 = 0, n: i64 = 0, js: Val = Val {}, has: bool = false }
struct WFrame { pc: i64 = 0, base: i64 = 0, inst: i64 = 0, code: i64 = 0 }
struct WCtl { op: i64 = 0, ps: i64 = 0, pn: i64 = 0, rs: i64 = 0, rn: i64 = 0, h: i64 = 0, sh: i64 = 0, dead: bool = false, patch: i64 = -1, alt: i64 = -1, pc: i64 = 0, trail: i64 = 0, clauses: i64 = 0, nclauses: i64 = 0 }

// A CDP call waiting for a promise.
struct Await { id: i64, by_value: bool, group: i64, world: i64 = 0 }

// Well-known atoms and prototypes are registered into this table.
var P_OBJECT: i64 = -1;
var P_FUNCTION: i64 = -1;
var P_ARRAY: i64 = -1;
var P_STRING: i64 = -1;
var P_NUMBER: i64 = -1;
var P_BOOLEAN: i64 = -1;
var P_SYMBOL: i64 = -1;
var P_BIGINT: i64 = -1;
var P_ERROR: i64 = -1;
var P_TYPE_ERROR: i64 = -1;
var P_RANGE_ERROR: i64 = -1;
var P_SYNTAX_ERROR: i64 = -1;
var P_REFERENCE_ERROR: i64 = -1;
var P_EVAL_ERROR: i64 = -1;
var P_URI_ERROR: i64 = -1;
var P_MAP: i64 = -1;
var P_SET: i64 = -1;
var P_WEAKMAP: i64 = -1;
var P_WEAKSET: i64 = -1;
var P_REGEXP: i64 = -1;
var P_DATE: i64 = -1;
var P_PROMISE: i64 = -1;
var P_GENERATOR: i64 = -1;
var P_ASYNC_GENERATOR: i64 = -1;
var P_ARRAY_ITER: i64 = -1;
var P_MAP_ITER: i64 = -1;
var P_SET_ITER: i64 = -1;
var P_STRING_ITER: i64 = -1;
var P_REGEXP_ITER: i64 = -1;
var P_ITERATOR: i64 = -1;
var P_ASYNC_FUNCTION: i64 = -1;
var P_GENERATOR_FUNCTION: i64 = -1;
var C_OBJECT: i64 = -1;
var C_FUNCTION: i64 = -1;
var C_ARRAY: i64 = -1;
var C_PROMISE: i64 = -1;

// Well-known symbols.
var SYM_ITERATOR: i64 = -1;
var SYM_ASYNC_ITERATOR: i64 = -1;
var SYM_HAS_INSTANCE: i64 = -1;
var SYM_TO_PRIMITIVE: i64 = -1;
var SYM_TO_STRING_TAG: i64 = -1;
var SYM_SPECIES: i64 = -1;
var SYM_UNSCOPABLES: i64 = -1;
var SYM_MATCH: i64 = -1;
var SYM_MATCH_ALL: i64 = -1;
var SYM_REPLACE: i64 = -1;
var SYM_SEARCH: i64 = -1;
var SYM_SPLIT: i64 = -1;
var SYM_IS_CONCAT_SPREADABLE: i64 = -1;

// Common atoms.
var A_EMPTY: i64 = -1;
var A_LENGTH: i64 = -1;
var A_PROTOTYPE: i64 = -1;
var A_CONSTRUCTOR: i64 = -1;
var A_NAME: i64 = -1;
var A_MESSAGE: i64 = -1;
var A_STACK: i64 = -1;
var A_CAUSE: i64 = -1;
var A_VALUE: i64 = -1;
var A_DONE: i64 = -1;
var A_NEXT: i64 = -1;
var A_THEN: i64 = -1;
var A_TO_STRING: i64 = -1;
var A_VALUE_OF: i64 = -1;
var A_GET: i64 = -1;
var A_SET: i64 = -1;
var A_WRITABLE: i64 = -1;
var A_ENUMERABLE: i64 = -1;
var A_CONFIGURABLE: i64 = -1;
var A_UNDEFINED: i64 = -1;
var A_NULL: i64 = -1;
var A_TRUE: i64 = -1;
var A_FALSE: i64 = -1;
var A_OBJECT: i64 = -1;
var A_FUNCTION: i64 = -1;
var A_NUMBER: i64 = -1;
var A_STRING: i64 = -1;
var A_BOOLEAN: i64 = -1;
var A_SYMBOL: i64 = -1;
var A_BIGINT: i64 = -1;
var A_ARGUMENTS: i64 = -1;
var A_CALLEE: i64 = -1;
var A_INDEX: i64 = -1;
var A_INPUT: i64 = -1;
var A_GROUPS: i64 = -1;
var A_LAST_INDEX: i64 = -1;
var A_RETURN: i64 = -1;
var A_THROW: i64 = -1;
var A_NAN: i64 = -1;
var A_INFINITY: i64 = -1;
var A_NEG_INFINITY: i64 = -1;
var A_TO_JSON: i64 = -1;
var A_RAW: i64 = -1;
var A_DEFAULT: i64 = -1;
var A_ERRORS: i64 = -1;
var A_STATUS: i64 = -1;
var A_REASON: i64 = -1;
var A_FULFILLED: i64 = -1;
var A_REJECTED: i64 = -1;
var A_FLAGS: i64 = -1;
var A_SOURCE: i64 = -1;
var A_GLOBAL: i64 = -1;
var A_ANONYMOUS: i64 = -1;
var A_DEFAULT_CTOR: i64 = -1;

// ---------------------------------------------------------------------------
// Strings

fn str_units(es: const Es&, id: i64) -> const u16[:] {
    let s = es.strs[id];
    return es.units[s.start..s.start + s.len];
}
fn str_len(es: const Es&, id: i64) -> i64 { return es.strs[id].len; }

fn str_hash_units(u: const u16[:]) -> u64 {
    var h: u64 = 14695981039346656037;
    for c in u {
        h = h ^ (c as u64);
        h = h * 1099511628211;
    }
    return h;
}
fn str_hash(es: Es&, id: i64) -> u64 {
    if es.strs[id].hashed { return es.strs[id].hash; }
    let s = es.strs[id];
    let h = str_hash_units(es.units[s.start..s.start + s.len]);
    es.strs[id].hash = h;
    es.strs[id].hashed = true;
    return h;
}

// Only opt in freshly allocated JS results. Native records can store raw
// string IDs outside the VM graph, so native strings stay unmanaged.
fn js_text(es: Es&, id: i64) -> i64 {
    if es.strs[id].len < (if es.gc_host { 129 } else { 512 }) || es.strs[id].managed { return id; }
    return manage_result(es, id);
}
// A fresh result can move to a free slot before publication. Shared
// inputs returned unchanged must keep their original identity.
fn fresh_text_result(es: Es&, id: i64) -> Val {
    if es.gc_floor > 0 { return v_str(js_text(es, id)); }
    return v_str(id);
}
// Reuse a dead slot before publishing a freshly created JS string.
fn manage_result(es: Es&, id: i64) -> i64 {
    if es.strs[id].atom == id { return id; }
    var slot = id;
    if id == es.strs.len - 1 && es.gc_text_free.len > 0 {
        slot = es.gc_text_free[es.gc_text_free.len - 1];
        es.gc_text_free.pop();
        es.strs[slot] = es.strs[id];
        es.strs.pop();
        if es.strs[slot].len <= 128 && es.recent_text.len > 0 {
            let at = (es.strs[slot].hash & 8191) as! i64;
            if es.recent_text[at] == id { es.recent_text[at] = slot; }
        }
    }
    es.strs[slot].managed = true;
    es.gc_candidates.push(slot);
    es.gc_text_size += es.strs[slot].len + 32;
    return slot;
}
fn text_escape(es: Es&, v: Val) {
    if es.gc_candidates.len == 0 { return; }
    if v.k == VK_STR { es.strs[v.r].managed = false; }
    else if v.k == VK_OBJ {
        // A composite argument can expose any earlier string to the DOM.
        es.gc_candidates.clear();
        es.gc_text_size = 0;
    }
}
// New string from UTF-16 units already appended at es.units[start..].
fn str_from_tail(es: Es&, start: i64) -> i64 {
    return str_appended(es, start, start, false);
}
// A JS result may hit a cached native string. Never take ownership of
// an existing entry, and do not promote a JS-only hit into a native root.
fn js_tail(es: Es&, start: i64) -> i64 {
    let before = es.strs.len;
    let id = str_appended(es, start, start, true);
    if id < before { return id; }
    if es.gc_floor == 0 { return js_text(es, id); }
    return manage_result(es, id);
}
// Short repeated text (property names, CSS units and animation values)
// would otherwise keep another Str and UTF-16 range after every frame.
// Only discard units owned by this append. Concatenation can share a prefix.
fn str_appended(es: Es&, start: i64, discard: i64, js: bool) -> i64 {
    let len = es.units.len - start;
    if len <= 128 && es.gc_floor > 0 {
        let id = es.strs.len;
        let result = short_text(es, start, len, js);
        if result != id { es.units.resize(discard); }
        return result;
    }
    es.strs.push(Str { start: start, len: len });
    return es.strs.len - 1;
}
// String indexing, splitting and regexp captures also produce short
// strings. Reuse their records without copying or discarding source units.
fn short_text(es: Es&, start: i64, len: i64, js: bool) -> i64 {
    if es.recent_text.len == 0 { es.recent_text.resize(8192, -1); }
    let text = es.units[start..start + len];
    let hash = str_hash_units(text);
    let slot = (hash & 8191) as! i64;
    let old = es.recent_text[slot];
    if old >= 0 {
        let t = es.strs[old];
        if t.hash == hash && t.len == len && es.units[t.start..t.start+len] == text {
            // A cache hit can pass a JS result to a native caller.
            if t.managed && !js { es.strs[old].managed = false; }
            return old;
        }
    }
    // The prelude builds identical names for every child document.
    // Use the canonical lookup even when a short-cache entry collided.
    if es.loading_prelude {
        let shared = existing_atom(es, text, hash);
        if shared >= 0 { es.recent_text[slot] = shared; return permanent_atom(es, shared); }
    }
    let id = es.strs.len;
    es.recent_text[slot] = id;
    es.strs.push(Str { start: start, len: len, hash: hash, hashed: true });
    if es.loading_prelude { return intern(es, id); }
    return id;
}
fn str_new_units(es: Es&, u: const u16[:]) -> i64 {
    let start = es.units.len;
    es.units.append(u);
    return str_from_tail(es, start);
}
// Slice of an existing string, sharing units.
fn str_slice(es: Es&, id: i64, lo: i64, hi: i64) -> i64 {
    let s = es.strs[id];
    if lo == 0 && hi == s.len { return id; }
    if hi - lo <= 128 && es.gc_floor > 0 && !es.loading_prelude && !es.gc_host {
        let before = es.strs.len;
        let part = short_text(es, s.start + lo, hi - lo, true);
        if part < before { return part; }
        return manage_result(es, part);
    }
    let nid = es.strs.len;
    es.strs.push(Str { start: s.start + lo, len: hi - lo });
    // Every child realm splits the same built-in CSS and DOM tables.
    // Reuse equal slices of that fixed data without interning page input.
    if es.loading_prelude {
        let shared = intern(es, nid);
        if shared != nid { es.strs.pop(); }
        return shared;
    }
    if es.gc_floor > 0 { return manage_result(es, nid); }
    return nid;
}
fn utf8_to_units(out: u16[>..]&, b: const u8[:]) {
    var i = 0;
    while i < b.len {
        let c: i64 = b[i];
        var cp: i64 = 0xFFFD;
        var n = 1;
        if c < 0x80 { cp = c; }
        else if c >= 0xC2 && c < 0xE0 && i + 1 < b.len && (b[i + 1] & 0xC0) == 0x80 {
            cp = ((c & 0x1F) << 6) | ((b[i + 1] as i64) & 0x3F); n = 2;
        } else if c >= 0xE0 && c < 0xF0 && i + 2 < b.len && (b[i + 1] & 0xC0) == 0x80 && (b[i + 2] & 0xC0) == 0x80 {
            cp = ((c & 0x0F) << 12) | (((b[i + 1] as i64) & 0x3F) << 6) | ((b[i + 2] as i64) & 0x3F); n = 3;
            if cp < 0x800 { cp = 0xFFFD; }
        } else if c >= 0xF0 && c < 0xF5 && i + 3 < b.len && (b[i + 1] & 0xC0) == 0x80 && (b[i + 2] & 0xC0) == 0x80 && (b[i + 3] & 0xC0) == 0x80 {
            cp = ((c & 0x07) << 18) | (((b[i + 1] as i64) & 0x3F) << 12) | (((b[i + 2] as i64) & 0x3F) << 6) | ((b[i + 3] as i64) & 0x3F); n = 4;
            if cp < 0x10000 || cp > 0x10FFFF { cp = 0xFFFD; }
        }
        push_cp(out, cp);
        i += n;
    }
}
fn push_cp(out: u16[>..]&, cp: i64) {
    if cp >= 0x10000 {
        let v = cp - 0x10000;
        out.push((0xD800 + (v >> 10)) as u16);
        out.push((0xDC00 + (v & 0x3FF)) as u16);
    } else {
        out.push(cp as u16);
    }
}
fn str_new(es: Es&, b: const u8[:]) -> i64 {
    let start = es.units.len;
    utf8_to_units(es.units, b);
    return str_from_tail(es, start);
}
// Read one Unicode scalar and report its width in UTF-16 code units.
fn utf16_scalar(u: const u16[:], i: i64) -> i64, i64 {
    let c = u[i] as i64;
    if c < 0xD800 || c >= 0xE000 { return c, 1; }
    if c < 0xDC00 && i + 1 < u.len && u[i + 1] >= 0xDC00 && u[i + 1] < 0xE000 {
        return 0x10000 + ((c - 0xD800) << 10) + (u[i + 1] - 0xDC00), 2;
    }
    return 0xFFFD, 1;
}
fn units_to_utf8(out: u8[>..]&, u: const u16[:]) {
    var i = 0;
    while i < u.len {
        let cp, n = utf16_scalar(u, i);
        push_utf8_cp(out, cp);
        i += n;
    }
}
fn push_utf8_cp(out: u8[>..]&, cp: i64) {
    if cp < 0x80 { out.push(cp as u8); }
    else if cp < 0x800 { out.push((0xC0 | (cp >> 6)) as u8); out.push((0x80 | (cp & 0x3F)) as u8); }
    else if cp < 0x10000 {
        out.push((0xE0 | (cp >> 12)) as u8); out.push((0x80 | ((cp >> 6) & 0x3F)) as u8); out.push((0x80 | (cp & 0x3F)) as u8);
    } else {
        out.push((0xF0 | (cp >> 18)) as u8); out.push((0x80 | ((cp >> 12) & 0x3F)) as u8);
        out.push((0x80 | ((cp >> 6) & 0x3F)) as u8); out.push((0x80 | (cp & 0x3F)) as u8);
    }
}
fn str_utf8(es: const Es&, id: i64, out: u8[>..]&) {
    let s = es.strs[id];
    units_to_utf8(out, es.units[s.start..s.start + s.len]);
}
fn str_eq(es: Es&, a: i64, b: i64) -> bool {
    if a == b { return true; }
    let sa = es.strs[a];
    let sb = es.strs[b];
    if sa.len != sb.len { return false; }
    if sa.atom >= 0 && sa.atom == sb.atom { return true; }
    if sa.atom >= 0 && sb.atom >= 0 && sa.atom != sb.atom { return false; }
    return es.units[sa.start..sa.start + sa.len] == es.units[sb.start..sb.start + sb.len];
}
fn str_eq_ascii(es: const Es&, a: i64, b: const u8[:]) -> bool {
    let s = es.strs[a];
    if s.len != b.len { return false; }
    for i in b.len { if es.units[s.start + i] != (b[i] as u16) { return false; } }
    return true;
}
fn str_cmp(es: const Es&, a: i64, b: i64) -> i64 {
    let sa = es.strs[a];
    let sb = es.strs[b];
    let n = min(sa.len, sb.len);
    for i in n {
        let x = es.units[sa.start + i];
        let y = es.units[sb.start + i];
        if x < y { return -1; }
        if x > y { return 1; }
    }
    if sa.len < sb.len { return -1; }
    if sa.len > sb.len { return 1; }
    return 0;
}
fn str_concat(es: Es&, a: i64, b: i64) -> i64 {
    // concat_units may return either input or a cached short string.
    // Only the newly allocated result belongs to this JS addition.
    let before = es.strs.len;
    let v = concat_units(es, a, b);
    if v >= before && es.gc_floor > 0 { return manage_result(es, v); }
    return v;
}
fn concat_units(es: Es&, a: i64, b: i64) -> i64 {
    if es.strs[a].len == 0 { return b; }
    if es.strs[b].len == 0 { return a; }
    let sa = es.strs[a];
    let sb = es.strs[b];
    // Extend in place when a ends the arena.
    if sa.start + sa.len == es.units.len {
        let start = sa.start;
        for i in sb.len { es.units.push(es.units[sb.start + i]); }
        return str_appended(es, start, start + sa.len, true);
    }
    let n = sa.len + sb.len;
    if n < 64 {
        let start = es.units.len;
        for i in sa.len { es.units.push(es.units[sa.start + i]); }
        for i in sb.len { es.units.push(es.units[sb.start + i]); }
        return str_appended(es, start, start, true);
    }
    // One that keeps being added to has room on that side for as much again,
    // and shares what it has with what it becomes.
    if sa.room >= 0 {
        let r = es.rooms[sa.room];
        if r.hi == sa.start + sa.len && r.hi + sb.len <= r.hi0 {
            for i in sb.len { es.units[r.hi + i] = es.units[sb.start + i]; }
            es.rooms[sa.room].hi = r.hi + sb.len;
            es.strs.push(Str { start: sa.start, len: n, room: sa.room });
            return es.strs.len - 1;
        }
    }
    if sb.room >= 0 {
        let r = es.rooms[sb.room];
        if r.lo == sb.start && r.lo - sa.len >= r.lo0 {
            for i in sa.len { es.units[r.lo - sa.len + i] = es.units[sa.start + i]; }
            es.rooms[sb.room].lo = r.lo - sa.len;
            es.strs.push(Str { start: r.lo - sa.len, len: n, room: sb.room });
            return es.strs.len - 1;
        }
    }
    let lo0 = es.units.len;
    let before = if sb.len > sa.len { n } else { 0 };
    let after = if sb.len > sa.len { 0 } else { n };
    let lo = lo0 + before;
    es.units.resize(lo + n + after, 0);
    for i in sa.len { es.units[lo + i] = es.units[sa.start + i]; }
    for i in sb.len { es.units[lo + sa.len + i] = es.units[sb.start + i]; }
    es.rooms.push(Room { lo0: lo0, lo: lo, hi: lo + n, hi0: lo + n + after });
    es.strs.push(Str { start: lo, len: n, room: (es.rooms.len - 1) as i32 });
    return es.strs.len - 1;
}

// Interning: atoms are canonical string IDs used as property keys.
// Plain native consumers can retain an untraced ID or cache a twin.
// Promote on those paths so no alias ever points to a recycled atom.
fn permanent_atom(es: Es&, id: i64) -> i64 {
    if es.strs[id].managed { es.strs[id].managed = false; }
    return id;
}
fn intern(es: Es&, id: i64) -> i64 {
    let a = es.strs[id].atom;
    if a >= 0 { return permanent_atom(es, a); }
    let h = str_hash(es, id);
    let found = es.atoms.get(h);
    var head: i64 = -1;
    if found { head = found; }
    var cur = head;
    while cur >= 0 {
        if str_eq(es, cur, id) {
            es.strs[id].atom = cur as i32;
            return permanent_atom(es, cur);
        }
        cur = es.strs[cur].chain;
    }
    es.strs[id].managed = false;
    es.strs[id].atom = id as i32;
    es.strs[id].chain = head as i32;
    if head >= 0 { es.atoms.update(h, id) { it = id; }; }
    else { es.atoms.insert(h, id); }
    return id;
}
fn atom(es: Es&, b: const u8[:]) -> i64 {
    // Fast path: look up without allocating when ASCII.
    var h: u64 = 14695981039346656037;
    var ascii = true;
    for c in b {
        if c >= 0x80 { ascii = false; }
        h = h ^ (c as u64);
        h = h * 1099511628211;
    }
    if ascii {
        let found = es.atoms.get(h);
        if found {
            var cur: i64 = found;
            while cur >= 0 {
                if str_eq_ascii(es, cur, b) { return permanent_atom(es, cur); }
                cur = es.strs[cur].chain;
            }
        }
    }
    return intern(es, str_new(es, b));
}
fn existing_atom(es: const Es&, u: const u16[:], h: u64) -> i64 {
    let found = es.atoms.get(h);
    if found {
        var cur: i64 = found;
        while cur >= 0 {
            if es.strs[cur].len == u.len {
                let s = es.strs[cur];
                if es.units[s.start..s.start + s.len] == u { return cur; }
            }
            cur = es.strs[cur].chain;
        }
    }
    return -1;
}
fn atom_units(es: Es&, u: const u16[:]) -> i64 {
    let id = existing_atom(es, u, str_hash_units(u));
    if id >= 0 { return permanent_atom(es, id); }
    return intern(es, str_new_units(es, u));
}

// Only traced owners (bytecode, class attributes, selectors and class
// spans) use this lookup. Never turn a pre-existing native name weak.
fn traced_atom(es: Es&, u: const u16[:]) -> i64 {
    let hash = str_hash_units(u);
    let known = existing_atom(es, u, hash);
    let traced = es.gc_floor > 0 && !es.gc_host && !es.loading_prelude;
    if known >= 0 {
        if traced { return known; }
        return permanent_atom(es, known);
    }
    let at = es.units.len;
    es.units.append(u);
    es.strs.push(Str { start: at, len: u.len, hash: hash, hashed: true });
    if !traced { return intern(es, es.strs.len - 1); }
    let slot = manage_result(es, es.strs.len - 1);
    let id = intern(es, slot);
    es.strs[id].managed = true;
    return id;
}

// Canonical array index of a string, or -1.
fn str_index(es: Es&, id: i64) -> i64 {
    let cached = es.strs[id].index;
    if cached != -2 { return cached; }
    let s = es.strs[id];
    var r: i64 = -1;
    if s.len > 0 && s.len <= 10 {
        var v: i64 = 0;
        var ok = true;
        for i in s.len {
            let c: i64 = es.units[s.start + i];
            if c < 48 || c > 57 { ok = false; break; }
            v = v * 10 + (c - 48);
        }
        if ok && (s.len == 1 || es.units[s.start] != 48) && v < 4294967295 { r = v; }
    }
    es.strs[id].index = r;
    return r;
}

fn sym_new(es: Es&, desc: i64) -> i64 {
    let id = es.syms.len;
    es.syms.push(Sym { desc: desc });
    return id;
}

// Property keys: atom id >= 0, symbol -> -(id + 1).
fn key_sym(sym: i64) -> i64 { return -(sym + 1); }
fn key_is_sym(key: i64) -> bool { return key < 0; }
fn key_sym_id(key: i64) -> i64 { return -key - 1; }

// ---------------------------------------------------------------------------
// Number formatting

fn num_is_nan(n: f64) -> bool { return n != n; }
fn num_is_finite(n: f64) -> bool { return n == n && n - n == 0.0; }

fn num_to_units(out: u16[>..]&, n: f64, scratch: u8[>..]&) {
    if n != n { push_ascii(out, "NaN"); return; }
    if n == 0.0 { out.push('0' as u16); return; }
    if n - n != 0.0 {
        if n < 0.0 { push_ascii(out, "-Infinity"); } else { push_ascii(out, "Infinity"); }
        return;
    }
    var x = n;
    if x < 0.0 { out.push('-' as u16); x = -x; }
    if x < 9007199254740992.0 && x == floor(x) {
        let iv = x as! i64;
        scratch.clear();
        format(scratch, iv);
        for c in scratch { out.push(c as u16); }
        return;
    }
    // Shortest round-trip digits via the runtime formatter, then reshape
    // into ECMAScript Number::toString form.
    scratch.clear();
    format(scratch, x);
    // Extract digits and exponent.
    var digits: u8[..32] = [];
    var exp: i64 = 0;
    var seen_point = false;
    var i = 0;
    var point_pos: i64 = -1;
    var leading = true;
    var lead_zero_after_point: i64 = 0;
    while i < scratch.len {
        let c = scratch[i];
        if c == '.' { seen_point = true; point_pos = digits.len; i += 1; continue; }
        if c == 'e' || c == 'E' {
            i += 1;
            var neg = false;
            if i < scratch.len && (scratch[i] == '-' || scratch[i] == '+') { neg = scratch[i] == '-'; i += 1; }
            var e: i64 = 0;
            while i < scratch.len { e = e * 10 + (scratch[i] - '0'); i += 1; }
            if neg { exp = -e; } else { exp = e; }
            break;
        }
        if c >= '0' && c <= '9' {
            if leading && c == '0' {
                if seen_point { lead_zero_after_point += 1; }
                i += 1; continue;
            }
            leading = false;
            if digits.len < 32 { digits.push(c); }
            if !seen_point { }
        }
        i += 1;
    }
    // Count integer digits before the point (excluding leading zeros).
    var int_digits: i64 = 0;
    {
        var j = 0;
        var lz = true;
        while j < scratch.len && scratch[j] != '.' && scratch[j] != 'e' && scratch[j] != 'E' {
            if !(lz && scratch[j] == '0') { lz = false; int_digits += 1; }
            j += 1;
        }
    }
    // Strip trailing zeros.
    while digits.len > 1 && digits[digits.len - 1] == '0' { digits.pop(); }
    let k = digits.len;
    // decimal point position n: value = 0.d1d2... * 10^npos
    var npos: i64 = 0;
    if int_digits > 0 { npos = int_digits + exp; }
    else { npos = -lead_zero_after_point + exp; }
    if k <= npos && npos <= 21 {
        for d in digits { out.push(d as u16); }
        for z in npos - k { out.push('0' as u16); }
    } else if 0 < npos && npos <= 21 {
        for j in npos { out.push(digits[j] as u16); }
        out.push('.' as u16);
        for j in npos..k { out.push(digits[j] as u16); }
    } else if -6 < npos && npos <= 0 {
        out.push('0' as u16); out.push('.' as u16);
        for z in -npos { out.push('0' as u16); }
        for d in digits { out.push(d as u16); }
    } else {
        out.push(digits[0] as u16);
        if k > 1 {
            out.push('.' as u16);
            for j in 1..k { out.push(digits[j] as u16); }
        }
        out.push('e' as u16);
        let e = npos - 1;
        if e >= 0 { out.push('+' as u16); } else { out.push('-' as u16); }
        scratch.clear();
        format(scratch, abs(e));
        for c in scratch { out.push(c as u16); }
    }
}
fn push_ascii(out: u16[>..]&, s: const u8[:]) { for c in s { out.push(c as u16); } }

fn num_to_str(es: Es&, n: f64) -> i64 { return number_text(es, n, false); }
fn number_text(es: Es&, n: f64, js: bool) -> i64 {
    if n == 0.0 { return atom(es, "0"); }
    if n >= 0.0 && n < 1000.0 && n == floor(n) {
        es.buf.clear();
        format(es.buf, n as! i64);
        return atom(es, es.buf[..]);
    }
    let start = es.units.len;
    var scratch: u8[>..] = [];
    num_to_units(es.units, n, scratch);
    if js { return js_tail(es, start); }
    return str_from_tail(es, start);
}

fn is_ws_unit(c: i64) -> bool {
    return c == 9 || c == 10 || c == 11 || c == 12 || c == 13 || c == 32 || c == 0xA0 || c == 0x1680
        || (c >= 0x2000 && c <= 0x200A) || c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F
        || c == 0x3000 || c == 0xFEFF;
}

// StringToNumber.
fn units_to_num(u: const u16[:]) -> f64 {
    var lo = 0;
    var hi = u.len;
    while lo < hi && is_ws_unit(u[lo]) { lo += 1; }
    while hi > lo && is_ws_unit(u[hi - 1]) { hi -= 1; }
    if lo == hi { return 0.0; }
    var b: u8[>..] = [];
    for i in lo..hi {
        let c = u[i];
        if c > 127 { return 0.0 / 0.0; }
        b.push(c as u8);
    }
    if b.len > 2 && b[0] == '0' && (b[1] == 'x' || b[1] == 'X' || b[1] == 'o' || b[1] == 'O' || b[1] == 'b' || b[1] == 'B') {
        var radix: i64 = 16;
        if b[1] == 'o' || b[1] == 'O' { radix = 8; }
        if b[1] == 'b' || b[1] == 'B' { radix = 2; }
        var v: f64 = 0.0;
        for i in 2..b.len {
            let d = digit_val(b[i]);
            if d < 0 || d >= radix { return 0.0 / 0.0; }
            v = v * (radix as f64) + (d as f64);
        }
        return v;
    }
    var s = 0;
    var neg = false;
    if b[0] == '+' || b[0] == '-' { neg = b[0] == '-'; s = 1; }
    if b[s..] == "Infinity" { if neg { return -1.0 / 0.0; } return 1.0 / 0.0; }
    // validate decimal literal
    var i = s;
    var digits = 0;
    while i < b.len && b[i] >= '0' && b[i] <= '9' { i += 1; digits += 1; }
    if i < b.len && b[i] == '.' { i += 1; while i < b.len && b[i] >= '0' && b[i] <= '9' { i += 1; digits += 1; } }
    if digits == 0 { return 0.0 / 0.0; }
    if i < b.len && (b[i] == 'e' || b[i] == 'E') {
        i += 1;
        if i < b.len && (b[i] == '+' || b[i] == '-') { i += 1; }
        var ed = 0;
        while i < b.len && b[i] >= '0' && b[i] <= '9' { i += 1; ed += 1; }
        if ed == 0 { return 0.0 / 0.0; }
    }
    if i != b.len { return 0.0 / 0.0; }
    return parse_decimal(b[s..], neg);
}
fn parse_decimal(b: const u8[:], neg: bool) -> f64 {
    var t: u8[>..] = [];
    // runtime parser rejects forms like ".5" or "5." ; normalize
    if b.len > 0 && b[0] == '.' { t.push('0'); }
    var i = 0;
    while i < b.len {
        t.push(b[i]);
        if b[i] == '.' && (i + 1 >= b.len || !(b[i + 1] >= '0' && b[i + 1] <= '9')) { t.push('0'); }
        i += 1;
    }
    let v, ok = parse_flt(t[..]);
    if !ok { return 0.0 / 0.0; }
    if neg { return -v; }
    return v;
}
fn digit_val(c: i64) -> i64 {
    if c >= '0' && c <= '9' { return c - '0'; }
    if c >= 'a' && c <= 'z' { return c - 'a' + 10; }
    if c >= 'A' && c <= 'Z' { return c - 'A' + 10; }
    return -1;
}

fn f64_bits(x: f64) -> u64 { return binary::bits_of_f64(x); }
fn f64_from(b: u64) -> f64 { return binary::f64_of_bits(b); }

// ToInt32 / ToUint32
fn to_int32(n: f64) -> i64 {
    if n != n || n - n != 0.0 { return 0; }
    var t = trunc_f(n);
    // modulo 2^32
    let two32 = 4294967296.0;
    var m = t - floor(t / two32) * two32;
    var u = m as! i64;
    if u >= 2147483648 { u -= 4294967296; }
    return u;
}
fn to_uint32(n: f64) -> i64 {
    let v = to_int32(n);
    if v < 0 { return v + 4294967296; }
    return v;
}
fn trunc_f(n: f64) -> f64 { if n < 0.0 { return -floor(-n); } return floor(n); }
fn to_integer_f(n: f64) -> f64 {
    if n != n { return 0.0; }
    if n - n != 0.0 { return n; }
    return trunc_f(n);
}

// ---------------------------------------------------------------------------
// Objects and properties

fn obj_new(es: Es&, proto: i64, cls: i64) -> i64 {
    if es.gc_free >= 0 {
        let id = es.gc_free;
        es.gc_free = es.objs[id].a;
        es.objs[id] = Obj { proto: proto as i32, cls: cls as! i32 };
        return id;
    }
    let id = es.objs.len;
    es.objs.push(Obj { proto: proto as i32, cls: cls as! i32 });
    return id;
}
fn plain_obj(es: Es&) -> i64 { return obj_new(es, P_OBJECT, OC_PLAIN); }

fn pkey(obj: i64, key: i64) -> u64 {
    return ((obj as! u64) << 32) ^ ((key as! u64) & 0xFFFFFFFF);
}
// Keep short names as atoms. Large URLs belong to the image record,
// so eviction can release the text. Negative keys index hash chains.
// Both document and full text must match, even on a hash collision.
fn css_image_key(es: const Es&, doc: i64, id: i64) -> i64 {
    let s = es.strs[id];
    if s.len < 512 { return (doc << 32) | id; }
    return -1 - ((str_hash_units(es.units[s.start..s.start+s.len]) >> 1) as! i64);
}
fn css_release_image(es: Es&, i: i64) {
    let c = es.cssi[i];
    es.cssi[i] = CssImg { url: -1, doc: -1, how: 4 };
    es.css_free.push(i);
    let key = css_image_key(es, c.doc, c.url);
    var at: i64 = -1;
    let head = es.css_imgs.get(key);
    if head { at = head; }
    if at == i {
        es.css_imgs.remove(key);
        if c.next >= 0 { es.css_imgs.insert(key, c.next); }
        return;
    }
    while at >= 0 {
        if es.cssi[at].next == i { es.cssi[at].next = c.next; return; }
        at = es.cssi[at].next;
    }
}
fn slot_realm(es: const Es&, slot: i64) -> i64 {
    if slot == 0 { return 0; }
    let hit = es.place_realm.get(slot);
    if hit { return hit; }
    return -1;
}
// The realm of a node: its document's, or that of who is asking.
fn node_realm(es: const Es&, n: i64) -> i64 {
    if es.realms.len == 1 { return 0; }
    var r = n;
    loop {
        while es.nodes[r].parent >= 0 { r = es.nodes[r].parent; }
        if es.nodes[r].host < 0 { break; }
        r = es.nodes[r].host;
    }
    let hit = es.doc_realm.get(r);
    if hit { return hit; }
    return realm_now(es);
}

// The realm of the code that is running.
fn realm_now(es: const Es&) -> i64 {
    if es.fp > 0 { return es.frames[es.fp - 1].world >> 1; }
    return es.realm;
}
fn realm_this(es: const Es&, world: i64) -> i64 {
    if (world & 1) != 0 { return es.realms[world >> 1].alone; }
    return es.realms[world >> 1].global;
}
fn realm_global(es: const Es&, world: i64) -> i64 { return es.realms[world >> 1].global; }
// Is the function part of the prelude?
fn is_prelude(es: const Es&, t: i64) -> bool { return t < es.quiet_tmpls; }
// Small objects already have an ordered list. Avoid allocating a second
// index for each short-lived descriptor, result or function. Once promoted,
// keep the index even after deletions so repeated edits never rebuild it.
const SMALL_PROPS: i64 = 6;
fn own_prop(es: Es&, obj: i64, key: i64) -> i64 {
    if !es.objs[obj].indexed {
        // Fresh frame prototypes have identical key offsets. The first
        // change to the key set detaches the object from this index.
        if es.objs[obj].shape >= 0 {
            let at = es.seed_index.get(pkey(es.objs[obj].shape, key));
            if at { return es.objs[obj].first + at; }
            return -1;
        }
        var p = es.objs[obj].last;
        while p >= 0 {
            if es.props[p].key == key { return p; }
            p = es.props[p].prev;
        }
        return -1;
    }
    let found = es.pmap.get(pkey(obj, key));
    if found { return found; }
    return -1;
}
// Only for ordinary objects. Props append in order, and removal leaves
// a tombstone. An unbroken range therefore belongs entirely to this object.
inline fn cached_field(es: Es&, site: i64, o: i64, key: i64) -> i64 {
    let at = site & (FIELD_SITES - 1);
    let ic = es.field_ic[at];
    let first = es.objs[o].first;
    let last = es.objs[o].last;
    if first < 0 { return -1; }
    var p = ic.prop;
    if ic.object != o {
        if ic.offset < 0 || last - first + 1 != es.objs[o].count { p = -1; }
        else { p = first + ic.offset; }
    }
    if p >= first && p <= last && es.props[p].key == key && (es.props[p].flags & PF_DELETED) == 0 { return p; }
    p = own_prop(es, o, key);
    if p >= 0 { es.field_ic[at] = FieldCache { object: o, prop: p, offset: p - first }; }
    return p;
}
fn add_prop(es: Es&, obj: i64, key: i64, v: Val, flags: i64) -> i64 {
    let id = es.props.len as i32;
    let last = es.objs[obj].last;
    es.props.push(Prop { key: key, v: v, flags: flags as i32, prev: last });
    if last >= 0 { es.props[last].next = id; } else { es.objs[obj].first = id; }
    es.objs[obj].last = id;
    es.objs[obj].count += 1;
    if es.objs[obj].indexed {
        es.pmap.insert(pkey(obj, key), id);
    } else if es.objs[obj].count > SMALL_PROPS || es.objs[obj].shape >= 0 {
        es.objs[obj].shape = -1;
        es.objs[obj].indexed = true;
        var p = es.objs[obj].first;
        while p >= 0 {
            es.pmap.insert(pkey(obj, es.props[p].key), p);
            p = es.props[p].next;
        }
    }
    return id;
}
fn remove_prop(es: Es&, obj: i64, p: i64) {
    es.objs[obj].shape = -1;
    let pr = es.props[p];
    if pr.prev >= 0 { es.props[pr.prev].next = pr.next; } else { es.objs[obj].first = pr.next; }
    if pr.next >= 0 { es.props[pr.next].prev = pr.prev; } else { es.objs[obj].last = pr.prev; }
    es.props[p].flags = PF_DELETED as i32;
    es.objs[obj].count -= 1;
    if es.objs[obj].indexed { es.pmap.remove(pkey(obj, pr.key)); }
}
// Define or overwrite a data property (no checks).
fn put_prop(es: Es&, obj: i64, key: i64, v: Val, flags: i64) {
    let p = own_prop(es, obj, key);
    if p >= 0 {
        es.props[p].v = v;
        es.props[p].flags = flags as i32;
        clear_access(es, p);
        return;
    }
    add_prop(es, obj, key, v, flags);
}
fn clear_access(es: Es&, p: i64) {
    let a = es.props[p].access;
    if a != 0 { es.accessors[a] = Accessor {}; }
}
fn set_access(es: Es&, p: i64, getter: i64, setter: i64) {
    let a = es.props[p].access;
    let pair = Accessor { getter: getter as i32, setter: setter as i32 };
    if a != 0 { es.accessors[a] = pair; }
    else {
        es.props[p].access = es.accessors.len as i32;
        es.accessors.push(pair);
    }
}
fn put_accessor(es: Es&, obj: i64, key: i64, getter: i64, setter: i64, flags: i64) {
    var p = own_prop(es, obj, key);
    if p < 0 { p = add_prop(es, obj, key, v_undef(), flags | PF_ACCESSOR); }
    let old = es.props[p];
    var g = getter;
    var s = setter;
    if (old.flags & PF_ACCESSOR) != 0 {
        if g < 0 { g = es.accessors[old.access].getter; }
        if s < 0 { s = es.accessors[old.access].setter; }
    }
    es.props[p].v = v_undef();
    es.props[p].flags = ((flags | PF_ACCESSOR) & ~PF_WRITE) as i32;
    set_access(es, p, g, s);
}
fn put_named(es: Es&, obj: i64, name: const u8[:], v: Val) {
    put_prop(es, obj, atom(es, name), v, PF_HIDDEN);
}

// Large arrays of holes or one repeated value store a shared entry.
// When length exceeds capacity the arena holds the default, optionally
// followed by a used count, page directory and changed values. A negative
// offset names a single override, with its index within the page in n.
// A second distinct write to the same page replaces it with a full copy.
// Offsets are relative to el_start so collection can move the whole span.
const EL_PAGE: i64 = 256;
const EL_REPEAT_MIN: i64 = 4096;
fn el_repeat(es: Es&, obj: i64, n: i64, v: Val) {
    if es.objs[obj].el_cap == 0 {
        es.objs[obj].el_start = es.els.len as i32;
        es.els.push(v);
    } else {
        es.els[es.objs[obj].el_start] = v;
    }
    es.objs[obj].el_cap = 1;
    es.objs[obj].el_len = n;
}
fn el_compact(es: const Es&, obj: i64) -> bool {
    return es.objs[obj].el_len > es.objs[obj].el_cap;
}
fn el_uniform(es: const Es&, obj: i64) -> bool {
    return es.objs[obj].el_cap == 1 && es.objs[obj].el_len > 1;
}
fn el_get(es: const Es&, obj: i64, i: i64) -> Val {
    let o = es.objs[obj];
    if i < 0 || i >= o.el_len { return v_hole(); }
    if o.el_len <= o.el_cap { return es.els[o.el_start + i]; }
    if o.el_cap > 1 {
        let page = es.els[o.el_start + 2 + i / EL_PAGE];
        if page.r > 0 { return es.els[o.el_start + page.r + i % EL_PAGE]; }
        if page.r < 0 && page.n == (i % EL_PAGE) as f64 { return es.els[o.el_start - page.r]; }
    }
    return es.els[o.el_start];
}
// A growing run of writes eventually becomes cheaper as a dense array.
// Limit the directory and pages together to an eighth of dense storage.
fn el_patch(es: Es&, obj: i64, i: i64, v: Val) -> bool {
    let o = es.objs[obj];
    var start: i64 = o.el_start;
    let entry = 2 + i / EL_PAGE;
    let page = if o.el_cap > 1 { es.els[start + entry] } else { v_hole() };
    let within = i % EL_PAGE;
    if page.r > 0 {
        es.els[start + page.r + within] = v;
        return true;
    }
    if page.r < 0 && page.n == within as f64 {
        es.els[start - page.r] = v;
        return true;
    }
    let used = if o.el_cap > 1 { es.els[start + 1].r } else { 2 + (o.el_len + EL_PAGE - 1) / EL_PAGE };
    let end = used + (if page.r == 0 { 1 } else { EL_PAGE });
    if end > o.el_len / 8 { return false; }
    let fill = es.els[start];
    if end > o.el_cap {
        var cap = end;
        if start + o.el_cap == es.els.len {
            es.els.resize(start + cap, v_hole());
        } else {
            cap = min(o.el_len / 8, max(cap, o.el_cap * 2));
            start = es.els.len;
            es.els.resize(start + cap, v_hole());
            let count = min(used, o.el_cap);
            es.els[start..start + count].copy_from(es.els[o.el_start..o.el_start + count]);
            es.objs[obj].el_start = start as i32;
        }
        es.objs[obj].el_cap = cap;
    }
    // Directory entries are never JS references. An absent page has r=0.
    es.els[start + 1] = Val { r: end as i32 };
    if page.r == 0 {
        es.els[start + entry] = Val { r: (-used) as i32, n: within as f64 };
        es.els[start + used] = v;
        return true;
    }
    es.els[start + entry] = Val { r: used as i32 };
    for j in used..end { es.els[start + j] = fill; }
    es.els[start + used + (page.n as! i64)] = es.els[start - page.r];
    es.els[start - page.r] = v_hole();
    es.els[start + used + within] = v;
    return true;
}
fn el_expand(es: Es&, obj: i64, n: i64) {
    let o = es.objs[obj];
    let at = es.els.len;
    let fill = es.els[o.el_start];
    es.els.resize(at + n, fill);
    if o.el_cap > 1 {
        let keep = min(o.el_len, n);
        for i in (keep + EL_PAGE - 1) / EL_PAGE {
            let page = es.els[o.el_start + 2 + i];
            if page.r == 0 { continue; }
            let to = at + i * EL_PAGE;
            let len = min(keep - i * EL_PAGE, EL_PAGE);
            if page.r < 0 {
                let index = page.n as! i64;
                if index < len { es.els[to + index] = es.els[o.el_start - page.r]; }
                continue;
            }
            let from = o.el_start + page.r;
            es.els[to..to + len].copy_from(es.els[from..from + len]);
        }
    }
    es.objs[obj].el_start = at as i32;
    es.objs[obj].el_cap = n;
}
fn el_reserve(es: Es&, obj: i64, n: i64) {
    let o = es.objs[obj];
    if o.el_len > o.el_cap {
        el_expand(es, obj, max(o.el_len, n));
        return;
    }
    if n <= o.el_cap { return; }
    var cap = max(o.el_cap * 2, 4);
    while cap < n { cap *= 2; }
    // Extend in place if at the end of the arena.
    if o.el_start + o.el_cap == es.els.len && o.el_cap > 0 {
        for i in cap - o.el_cap { es.els.push(v_hole()); }
        es.objs[obj].el_cap = cap;
        return;
    }
    let start = es.els.len;
    for i in o.el_len { es.els.push(es.els[o.el_start + i]); }
    for i in cap - o.el_len { es.els.push(v_hole()); }
    es.objs[obj].el_start = start as i32;
    es.objs[obj].el_cap = cap;
}
fn el_set(es: Es&, obj: i64, i: i64, v: Val) {
    let o = es.objs[obj];
    if i < o.el_len && o.el_len > o.el_cap {
        if el_patch(es, obj, i, v) { return; }
        el_expand(es, obj, o.el_len);
    }
    if i >= o.el_len {
        el_reserve(es, obj, i + 1);
        let s = es.objs[obj].el_start;
        for j in o.el_len..i { es.els[s + j] = v_hole(); }
        es.objs[obj].el_len = i + 1;
    }
    es.els[es.objs[obj].el_start + i] = v;
}
fn el_push(es: Es&, obj: i64, v: Val) {
    el_set(es, obj, es.objs[obj].el_len, v);
}
fn el_truncate(es: Es&, obj: i64, n: i64) {
    let o = es.objs[obj];
    if n >= o.el_len { return; }
    if o.el_len > o.el_cap && o.el_cap > 1 {
        if n == 0 { es.objs[obj].el_cap = 1; }
        else if n <= o.el_cap { el_expand(es, obj, n); }
        else {
            // Release truncated references even if the remaining array
            // stays compact. Later growth always creates new holes.
            for i in n / EL_PAGE..(o.el_len + EL_PAGE - 1) / EL_PAGE {
                let page = es.els[o.el_start + 2 + i];
                if page.r == 0 { continue; }
                let from = max(0, n - i * EL_PAGE);
                if page.r < 0 {
                    if page.n >= from as f64 { es.els[o.el_start - page.r] = v_hole(); }
                    continue;
                }
                let to = min(EL_PAGE, o.el_len - i * EL_PAGE);
                for j in from..to { es.els[o.el_start + page.r + j] = v_hole(); }
            }
        }
    }
    es.objs[obj].el_len = n;
}
fn array_new(es: Es&) -> i64 { return obj_new(es, P_ARRAY, OC_ARRAY); }
fn array_from_vals(es: Es&, vals: const Val[:]) -> i64 {
    let a = array_new(es);
    el_reserve(es, a, vals.len);
    let s = es.objs[a].el_start;
    for v, i in vals { es.els[s + i] = v; }
    es.objs[a].el_len = vals.len;
    return a;
}

// Environments.
fn env_new(es: Es&, parent: i64, n: i64) -> i64 {
    let id = es.envs.len;
    let start = es.env_vals.len;
    es.env_vals.resize(start + n, v_undef());
    es.envs.push(Env { parent: parent, start: start, len: n });
    return id;
}
fn env_copy(es: Es&, e: i64) -> i64 {
    let src = es.envs[e];
    let id = es.envs.len;
    let start = es.env_vals.len;
    for i in src.len { es.env_vals.push(es.env_vals[src.start + i]); }
    es.envs.push(Env { parent: src.parent, start: start, len: src.len });
    return id;
}

// Logical bytes in the JS heap, independent of the allocator's spare capacity.
fn js_heap_bytes(es: const Es&) -> i64 {
    return es.objs.len * 96 + es.props.len * 40 + es.els.len * 16 + es.env_vals.len * 16 +
        es.envs.len * 32 + es.units.len * 2 + es.bytes.len + es.ipix.len +
        es.src.len + es.code.len + es.consts.len * 16 + es.mapents.len * 48;
}
