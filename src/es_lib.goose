// Built-in objects: setup and the native function dispatcher.
import es_vm;

// Native ids used by the VM directly.
const NATIVE_RESOLVE_FN: i64 = 920;
const NATIVE_REJECT_FN: i64 = 921;

fn a_(es: Es&, s: const u8[:]) -> i64 { return atom(es, s); }

fn def_fn(es: Es&, obj: i64, name: const u8[:], id: i64, len: i64) -> i64 {
    let f = make_native(es, id, name, len);
    put_prop(es, obj, atom(es, name), v_obj(f), PF_HIDDEN);
    return f;
}
fn def_sym_fn(es: Es&, obj: i64, sym: i64, name: const u8[:], id: i64, len: i64) -> i64 {
    let f = make_native(es, id, name, len);
    put_prop(es, obj, key_sym(sym), v_obj(f), PF_HIDDEN);
    return f;
}
fn def_getter(es: Es&, obj: i64, name: const u8[:], id: i64) -> i64 {
    var b: u8[>..] = [];
    b.append("get ");
    b.append(name);
    let f = make_native(es, id, b[..], 0);
    put_accessor(es, obj, atom(es, name), f, -1, PF_CONF);
    return f;
}
fn def_ctor(es: Es&, name: const u8[:], id: i64, len: i64, proto: i64) -> i64 {
    let f = make_native(es, id, name, len);
    es.objs[f].ctor = true;
    if proto >= 0 {
        put_prop(es, f, A_PROTOTYPE, v_obj(proto), 0);
        put_prop(es, proto, A_CONSTRUCTOR, v_obj(f), PF_HIDDEN);
    }
    put_prop(es, es.global, atom(es, name), v_obj(f), PF_HIDDEN);
    return f;
}
fn def_value(es: Es&, obj: i64, name: const u8[:], v: Val) { put_prop(es, obj, atom(es, name), v, 0); }

fn wk_symbol(es: Es&, name: const u8[:]) -> i64 {
    var b: u8[>..] = [];
    b.append("Symbol.");
    b.append(name);
    let s = sym_new(es, atom(es, b[..]));
    return s;
}

fn es_init(es: Es&) {
    es.accessors.push(Accessor {});
    es.field_ic.resize(FIELD_SITES, FieldCache {});
    A_EMPTY = atom(es, "");
    A_LENGTH = atom(es, "length");
    A_PROTOTYPE = atom(es, "prototype");
    A_CONSTRUCTOR = atom(es, "constructor");
    A_NAME = atom(es, "name");
    A_MESSAGE = atom(es, "message");
    A_STACK = atom(es, "stack");
    A_CAUSE = atom(es, "cause");
    A_VALUE = atom(es, "value");
    A_DONE = atom(es, "done");
    A_NEXT = atom(es, "next");
    A_THEN = atom(es, "then");
    A_TO_STRING = atom(es, "toString");
    A_VALUE_OF = atom(es, "valueOf");
    A_GET = atom(es, "get");
    A_SET = atom(es, "set");
    A_WRITABLE = atom(es, "writable");
    A_ENUMERABLE = atom(es, "enumerable");
    A_CONFIGURABLE = atom(es, "configurable");
    A_UNDEFINED = atom(es, "undefined");
    A_NULL = atom(es, "null");
    A_TRUE = atom(es, "true");
    A_FALSE = atom(es, "false");
    A_OBJECT = atom(es, "object");
    A_FUNCTION = atom(es, "function");
    A_NUMBER = atom(es, "number");
    A_STRING = atom(es, "string");
    A_BOOLEAN = atom(es, "boolean");
    A_SYMBOL = atom(es, "symbol");
    A_BIGINT = atom(es, "bigint");
    A_ARGUMENTS = atom(es, "arguments");
    A_CALLEE = atom(es, "callee");
    A_INDEX = atom(es, "index");
    A_INPUT = atom(es, "input");
    A_GROUPS = atom(es, "groups");
    A_LAST_INDEX = atom(es, "lastIndex");
    A_RETURN = atom(es, "return");
    A_THROW = atom(es, "throw");
    A_NAN = atom(es, "NaN");
    A_INFINITY = atom(es, "Infinity");
    A_NEG_INFINITY = atom(es, "-Infinity");
    A_TO_JSON = atom(es, "toJSON");
    A_RAW = atom(es, "raw");
    A_DEFAULT = atom(es, "default");
    A_ERRORS = atom(es, "errors");
    A_STATUS = atom(es, "status");
    A_REASON = atom(es, "reason");
    A_FULFILLED = atom(es, "fulfilled");
    A_REJECTED = atom(es, "rejected");
    A_FLAGS = atom(es, "flags");
    A_SOURCE = atom(es, "source");
    A_GLOBAL = atom(es, "global");
    A_ANONYMOUS = atom(es, "anonymous");
    A_RESOLVE_KEY = atom(es, "resolve");
    A_REJECT_KEY = atom(es, "reject");
    init_compiler_atoms(es);

    SYM_ITERATOR = wk_symbol(es, "iterator");
    SYM_ASYNC_ITERATOR = wk_symbol(es, "asyncIterator");
    SYM_HAS_INSTANCE = wk_symbol(es, "hasInstance");
    SYM_TO_PRIMITIVE = wk_symbol(es, "toPrimitive");
    SYM_TO_STRING_TAG = wk_symbol(es, "toStringTag");
    SYM_SPECIES = wk_symbol(es, "species");
    SYM_UNSCOPABLES = wk_symbol(es, "unscopables");
    SYM_MATCH = wk_symbol(es, "match");
    SYM_MATCH_ALL = wk_symbol(es, "matchAll");
    SYM_REPLACE = wk_symbol(es, "replace");
    SYM_SEARCH = wk_symbol(es, "search");
    SYM_SPLIT = wk_symbol(es, "split");
    SYM_IS_CONCAT_SPREADABLE = wk_symbol(es, "isConcatSpreadable");

    // Core prototypes.
    P_OBJECT = obj_new(es, -1, OC_PLAIN);
    P_FUNCTION = obj_new(es, P_OBJECT, OC_NATIVE);
    es.objs[P_FUNCTION].a = 206;
    es.objs[P_FUNCTION].callable = true;
    es.objs[P_FUNCTION].pv = Val { k: 1, r: 0, n: 0.0 };
    P_ARRAY = obj_new(es, P_OBJECT, OC_ARRAY);
    P_STRING = obj_new(es, P_OBJECT, OC_STRING);
    es.objs[P_STRING].pv = v_str(A_EMPTY);
    P_NUMBER = obj_new(es, P_OBJECT, OC_NUMBER);
    es.objs[P_NUMBER].pv = v_num(0.0);
    P_BOOLEAN = obj_new(es, P_OBJECT, OC_BOOLEAN);
    es.objs[P_BOOLEAN].pv = v_bool(false);
    P_SYMBOL = obj_new(es, P_OBJECT, OC_PLAIN);
    P_ERROR = obj_new(es, P_OBJECT, OC_PLAIN);
    P_ITERATOR = obj_new(es, P_OBJECT, OC_PLAIN);
    P_ARRAY_ITER = obj_new(es, P_ITERATOR, OC_PLAIN);
    P_MAP_ITER = obj_new(es, P_ITERATOR, OC_PLAIN);
    P_SET_ITER = obj_new(es, P_ITERATOR, OC_PLAIN);
    P_STRING_ITER = obj_new(es, P_ITERATOR, OC_PLAIN);
    P_REGEXP_ITER = obj_new(es, P_ITERATOR, OC_PLAIN);
    P_GENERATOR = obj_new(es, P_ITERATOR, OC_PLAIN);
    let async_iter_proto = obj_new(es, P_OBJECT, OC_PLAIN);
    P_ASYNC_GENERATOR = obj_new(es, async_iter_proto, OC_PLAIN);
    P_MAP = obj_new(es, P_OBJECT, OC_PLAIN);
    P_SET = obj_new(es, P_OBJECT, OC_PLAIN);
    P_WEAKMAP = obj_new(es, P_OBJECT, OC_PLAIN);
    P_WEAKSET = obj_new(es, P_OBJECT, OC_PLAIN);
    P_REGEXP = obj_new(es, P_OBJECT, OC_PLAIN);
    P_DATE = obj_new(es, P_OBJECT, OC_PLAIN);
    P_PROMISE = obj_new(es, P_OBJECT, OC_PLAIN);
    P_ASYNC_FUNCTION = obj_new(es, P_FUNCTION, OC_PLAIN);
    P_GENERATOR_FUNCTION = obj_new(es, P_FUNCTION, OC_PLAIN);

    es.global = obj_new(es, P_OBJECT, OC_PLAIN);
    let g = es.global;
    es.realms.push(Realm { global: g });
    es.slots.push(0);
    put_prop(es, g, atom(es, "globalThis"), v_obj(g), PF_HIDDEN);
    def_value(es, g, "undefined", v_undef());
    def_value(es, g, "NaN", v_num(0.0 / 0.0));
    def_value(es, g, "Infinity", v_num(1.0 / 0.0));

    // Object
    let c_object = def_ctor(es, "Object", 100, 1, P_OBJECT);
    C_OBJECT = c_object;
    def_fn(es, c_object, "keys", 101, 1);
    def_fn(es, c_object, "values", 102, 1);
    def_fn(es, c_object, "entries", 103, 1);
    def_fn(es, c_object, "assign", 104, 2);
    def_fn(es, c_object, "create", 105, 2);
    def_fn(es, c_object, "defineProperty", 106, 3);
    def_fn(es, c_object, "defineProperties", 107, 2);
    def_fn(es, c_object, "getOwnPropertyNames", 108, 1);
    def_fn(es, c_object, "getOwnPropertyDescriptor", 109, 2);
    def_fn(es, c_object, "getPrototypeOf", 110, 1);
    def_fn(es, c_object, "setPrototypeOf", 111, 2);
    def_fn(es, c_object, "freeze", 112, 1);
    def_fn(es, c_object, "isFrozen", 113, 1);
    def_fn(es, c_object, "seal", 114, 1);
    def_fn(es, c_object, "isSealed", 115, 1);
    def_fn(es, c_object, "preventExtensions", 116, 1);
    def_fn(es, c_object, "isExtensible", 117, 1);
    def_fn(es, c_object, "fromEntries", 118, 1);
    def_fn(es, c_object, "getOwnPropertySymbols", 119, 1);
    def_fn(es, c_object, "is", 120, 2);
    def_fn(es, c_object, "getOwnPropertyDescriptors", 121, 1);
    def_fn(es, c_object, "groupBy", 122, 2);
    def_fn(es, c_object, "hasOwn", 123, 2);
    def_fn(es, P_OBJECT, "hasOwnProperty", 130, 1);
    def_fn(es, P_OBJECT, "isPrototypeOf", 131, 1);
    def_fn(es, P_OBJECT, "propertyIsEnumerable", 132, 1);
    def_fn(es, P_OBJECT, "toString", 133, 0);
    def_fn(es, P_OBJECT, "toLocaleString", 134, 0);
    def_fn(es, P_OBJECT, "valueOf", 135, 0);
    let pg = make_native(es, 136, "get __proto__", 0);
    let ps = make_native(es, 137, "set __proto__", 1);
    put_accessor(es, P_OBJECT, atom(es, "__proto__"), pg, ps, PF_CONF);
    def_fn(es, P_OBJECT, "__lookupGetter__", 138, 1);
    def_fn(es, P_OBJECT, "__defineGetter__", 139, 2);

    // Function
    let c_function = def_ctor(es, "Function", 200, 1, P_FUNCTION);
    C_FUNCTION = c_function;
    put_prop(es, P_FUNCTION, A_LENGTH, v_int(0), PF_CONF);
    put_prop(es, P_FUNCTION, A_NAME, v_str(A_EMPTY), PF_CONF);
    def_fn(es, P_FUNCTION, "call", 201, 1);
    def_fn(es, P_FUNCTION, "apply", 202, 2);
    def_fn(es, P_FUNCTION, "bind", 203, 1);
    def_fn(es, P_FUNCTION, "toString", 204, 0);
    let hi = make_native(es, 205, "[Symbol.hasInstance]", 1);
    put_prop(es, P_FUNCTION, key_sym(SYM_HAS_INSTANCE), v_obj(hi), 0);
    FN_HAS_INSTANCE_OBJ = hi;

    // Array
    let c_array = def_ctor(es, "Array", 300, 1, P_ARRAY);
    C_ARRAY = c_array;
    def_fn(es, c_array, "isArray", 301, 1);
    def_fn(es, c_array, "from", 302, 1);
    def_fn(es, c_array, "of", 303, 0);
    let species_get = make_native(es, 870, "get [Symbol.species]", 0);
    put_accessor(es, c_array, key_sym(SYM_SPECIES), species_get, -1, PF_CONF);
    def_fn(es, P_ARRAY, "push", 310, 1);
    def_fn(es, P_ARRAY, "pop", 311, 0);
    def_fn(es, P_ARRAY, "shift", 312, 0);
    def_fn(es, P_ARRAY, "unshift", 313, 1);
    def_fn(es, P_ARRAY, "slice", 314, 2);
    def_fn(es, P_ARRAY, "splice", 315, 2);
    def_fn(es, P_ARRAY, "concat", 316, 1);
    def_fn(es, P_ARRAY, "join", 317, 1);
    def_fn(es, P_ARRAY, "reverse", 318, 0);
    def_fn(es, P_ARRAY, "indexOf", 319, 1);
    def_fn(es, P_ARRAY, "lastIndexOf", 320, 1);
    def_fn(es, P_ARRAY, "includes", 321, 1);
    def_fn(es, P_ARRAY, "find", 322, 1);
    def_fn(es, P_ARRAY, "findIndex", 323, 1);
    def_fn(es, P_ARRAY, "findLast", 324, 1);
    def_fn(es, P_ARRAY, "findLastIndex", 325, 1);
    def_fn(es, P_ARRAY, "filter", 326, 1);
    def_fn(es, P_ARRAY, "map", 327, 1);
    def_fn(es, P_ARRAY, "forEach", 328, 1);
    def_fn(es, P_ARRAY, "reduce", 329, 1);
    def_fn(es, P_ARRAY, "reduceRight", 330, 1);
    def_fn(es, P_ARRAY, "some", 331, 1);
    def_fn(es, P_ARRAY, "every", 332, 1);
    def_fn(es, P_ARRAY, "sort", 333, 1);
    def_fn(es, P_ARRAY, "flat", 334, 0);
    def_fn(es, P_ARRAY, "flatMap", 335, 1);
    def_fn(es, P_ARRAY, "fill", 336, 1);
    def_fn(es, P_ARRAY, "keys", 337, 0);
    let values_fn = def_fn(es, P_ARRAY, "values", 338, 0);
    ARRAY_VALUES_FN = values_fn;
    put_prop(es, P_ARRAY, key_sym(SYM_ITERATOR), v_obj(values_fn), PF_HIDDEN);
    def_fn(es, P_ARRAY, "entries", 339, 0);
    def_fn(es, P_ARRAY, "at", 340, 1);
    def_fn(es, P_ARRAY, "toString", 341, 0);
    def_fn(es, P_ARRAY, "copyWithin", 342, 2);
    def_fn(es, P_ARRAY, "toReversed", 343, 0);
    def_fn(es, P_ARRAY, "toSorted", 344, 1);
    def_fn(es, P_ARRAY, "toSpliced", 345, 2);
    def_fn(es, P_ARRAY, "with", 346, 2);
    def_fn(es, P_ARRAY, "toLocaleString", 347, 0);

    // String
    let c_string = def_ctor(es, "String", 400, 1, P_STRING);
    def_fn(es, c_string, "fromCharCode", 401, 1);
    def_fn(es, c_string, "fromCodePoint", 402, 1);
    def_fn(es, c_string, "raw", 403, 1);
    def_fn(es, P_STRING, "charAt", 410, 1);
    def_fn(es, P_STRING, "charCodeAt", 411, 1);
    def_fn(es, P_STRING, "codePointAt", 412, 1);
    def_fn(es, P_STRING, "indexOf", 413, 1);
    def_fn(es, P_STRING, "lastIndexOf", 414, 1);
    def_fn(es, P_STRING, "includes", 415, 1);
    def_fn(es, P_STRING, "startsWith", 416, 1);
    def_fn(es, P_STRING, "endsWith", 417, 1);
    def_fn(es, P_STRING, "slice", 418, 2);
    def_fn(es, P_STRING, "substring", 419, 2);
    def_fn(es, P_STRING, "substr", 420, 2);
    def_fn(es, P_STRING, "toLowerCase", 421, 0);
    def_fn(es, P_STRING, "toUpperCase", 422, 0);
    def_fn(es, P_STRING, "trim", 423, 0);
    def_fn(es, P_STRING, "trimStart", 424, 0);
    def_fn(es, P_STRING, "trimEnd", 425, 0);
    def_fn(es, P_STRING, "split", 426, 2);
    def_fn(es, P_STRING, "replace", 427, 2);
    def_fn(es, P_STRING, "replaceAll", 428, 2);
    def_fn(es, P_STRING, "match", 429, 1);
    def_fn(es, P_STRING, "matchAll", 430, 1);
    def_fn(es, P_STRING, "search", 431, 1);
    def_fn(es, P_STRING, "padStart", 432, 2);
    def_fn(es, P_STRING, "padEnd", 433, 2);
    def_fn(es, P_STRING, "repeat", 434, 1);
    def_fn(es, P_STRING, "concat", 435, 1);
    def_fn(es, P_STRING, "at", 436, 1);
    def_fn(es, P_STRING, "localeCompare", 437, 1);
    def_fn(es, P_STRING, "normalize", 438, 0);
    def_sym_fn(es, P_STRING, SYM_ITERATOR, "[Symbol.iterator]", 439, 0);
    def_fn(es, P_STRING, "toString", 440, 0);
    def_fn(es, P_STRING, "valueOf", 441, 0);
    def_fn(es, P_STRING, "toLocaleLowerCase", 421, 0);
    def_fn(es, P_STRING, "toLocaleUpperCase", 422, 0);
    def_fn(es, P_STRING, "isWellFormed", 444, 0);
    def_fn(es, P_STRING, "toWellFormed", 445, 0);
    put_prop(es, P_STRING, atom(es, "trimLeft"), get_from(es, P_STRING, atom(es, "trimStart"), v_undef()), PF_HIDDEN);
    put_prop(es, P_STRING, atom(es, "trimRight"), get_from(es, P_STRING, atom(es, "trimEnd"), v_undef()), PF_HIDDEN);

    // Number / Boolean / Symbol
    let c_number = def_ctor(es, "Number", 500, 1, P_NUMBER);
    def_fn(es, c_number, "isNaN", 501, 1);
    def_fn(es, c_number, "isFinite", 502, 1);
    def_fn(es, c_number, "isInteger", 503, 1);
    def_fn(es, c_number, "isSafeInteger", 504, 1);
    def_value(es, c_number, "MAX_SAFE_INTEGER", v_num(9007199254740991.0));
    def_value(es, c_number, "MIN_SAFE_INTEGER", v_num(-9007199254740991.0));
    def_value(es, c_number, "MAX_VALUE", v_num(1.7976931348623157e308));
    def_value(es, c_number, "MIN_VALUE", v_num(5e-324));
    def_value(es, c_number, "EPSILON", v_num(2.220446049250313e-16));
    def_value(es, c_number, "POSITIVE_INFINITY", v_num(1.0 / 0.0));
    def_value(es, c_number, "NEGATIVE_INFINITY", v_num(-1.0 / 0.0));
    def_value(es, c_number, "NaN", v_num(0.0 / 0.0));
    def_fn(es, P_NUMBER, "toString", 510, 1);
    def_fn(es, P_NUMBER, "toFixed", 511, 1);
    def_fn(es, P_NUMBER, "valueOf", 512, 0);
    def_fn(es, P_NUMBER, "toPrecision", 513, 1);
    def_fn(es, P_NUMBER, "toLocaleString", 514, 0);
    def_fn(es, P_NUMBER, "toExponential", 515, 1);
    let c_boolean = def_ctor(es, "Boolean", 520, 1, P_BOOLEAN);
    def_fn(es, P_BOOLEAN, "toString", 521, 0);
    def_fn(es, P_BOOLEAN, "valueOf", 522, 0);
    let c_symbol = def_ctor(es, "Symbol", 530, 0, P_SYMBOL);
    es.objs[c_symbol].ctor = false;
    def_fn(es, c_symbol, "for", 531, 1);
    def_fn(es, c_symbol, "keyFor", 532, 1);
    def_fn(es, P_SYMBOL, "toString", 533, 0);
    def_fn(es, P_SYMBOL, "valueOf", 534, 0);
    def_getter(es, P_SYMBOL, "description", 535);
    put_prop(es, P_SYMBOL, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Symbol")), PF_CONF);
    def_sym_fn(es, P_SYMBOL, SYM_TO_PRIMITIVE, "[Symbol.toPrimitive]", 534, 1);
    def_value(es, c_symbol, "iterator", v_sym(SYM_ITERATOR));
    def_value(es, c_symbol, "asyncIterator", v_sym(SYM_ASYNC_ITERATOR));
    def_value(es, c_symbol, "hasInstance", v_sym(SYM_HAS_INSTANCE));
    def_value(es, c_symbol, "toPrimitive", v_sym(SYM_TO_PRIMITIVE));
    def_value(es, c_symbol, "toStringTag", v_sym(SYM_TO_STRING_TAG));
    def_value(es, c_symbol, "species", v_sym(SYM_SPECIES));
    def_value(es, c_symbol, "unscopables", v_sym(SYM_UNSCOPABLES));
    def_value(es, c_symbol, "match", v_sym(SYM_MATCH));
    def_value(es, c_symbol, "matchAll", v_sym(SYM_MATCH_ALL));
    def_value(es, c_symbol, "replace", v_sym(SYM_REPLACE));
    def_value(es, c_symbol, "search", v_sym(SYM_SEARCH));
    def_value(es, c_symbol, "split", v_sym(SYM_SPLIT));
    def_value(es, c_symbol, "isConcatSpreadable", v_sym(SYM_IS_CONCAT_SPREADABLE));

    // Math
    let math = plain_obj(es);
    put_prop(es, g, atom(es, "Math"), v_obj(math), PF_HIDDEN);
    put_prop(es, math, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Math")), PF_CONF);
    def_fn(es, math, "abs", 600, 1);
    def_fn(es, math, "floor", 601, 1);
    def_fn(es, math, "ceil", 602, 1);
    def_fn(es, math, "round", 603, 1);
    def_fn(es, math, "trunc", 604, 1);
    def_fn(es, math, "sign", 605, 1);
    def_fn(es, math, "sqrt", 606, 1);
    def_fn(es, math, "cbrt", 607, 1);
    def_fn(es, math, "pow", 608, 2);
    def_fn(es, math, "exp", 609, 1);
    def_fn(es, math, "expm1", 610, 1);
    def_fn(es, math, "log", 611, 1);
    def_fn(es, math, "log2", 612, 1);
    def_fn(es, math, "log10", 613, 1);
    def_fn(es, math, "log1p", 614, 1);
    def_fn(es, math, "sin", 615, 1);
    def_fn(es, math, "cos", 616, 1);
    def_fn(es, math, "tan", 617, 1);
    def_fn(es, math, "asin", 618, 1);
    def_fn(es, math, "acos", 619, 1);
    def_fn(es, math, "atan", 620, 1);
    def_fn(es, math, "atan2", 621, 2);
    def_fn(es, math, "sinh", 622, 1);
    def_fn(es, math, "cosh", 623, 1);
    def_fn(es, math, "tanh", 624, 1);
    def_fn(es, math, "asinh", 625, 1);
    def_fn(es, math, "acosh", 626, 1);
    def_fn(es, math, "atanh", 627, 1);
    def_fn(es, math, "min", 628, 2);
    def_fn(es, math, "max", 629, 2);
    def_fn(es, math, "random", 630, 0);
    def_fn(es, math, "hypot", 631, 2);
    def_fn(es, math, "fround", 632, 1);
    def_fn(es, math, "imul", 633, 2);
    def_fn(es, math, "clz32", 634, 1);
    def_value(es, math, "PI", v_num(3.141592653589793));
    def_value(es, math, "E", v_num(2.718281828459045));
    def_value(es, math, "LN2", v_num(0.6931471805599453));
    def_value(es, math, "LN10", v_num(2.302585092994046));
    def_value(es, math, "LOG2E", v_num(1.4426950408889634));
    def_value(es, math, "LOG10E", v_num(0.4342944819032518));
    def_value(es, math, "SQRT2", v_num(1.4142135623730951));
    def_value(es, math, "SQRT1_2", v_num(0.7071067811865476));

    // JSON
    let json = plain_obj(es);
    put_prop(es, g, atom(es, "JSON"), v_obj(json), PF_HIDDEN);
    put_prop(es, json, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "JSON")), PF_CONF);
    def_fn(es, json, "parse", 650, 2);
    def_fn(es, json, "stringify", 651, 3);

    // Globals
    let pi = def_fn(es, g, "parseInt", 700, 2);
    let pf = def_fn(es, g, "parseFloat", 701, 1);
    put_prop(es, c_number, atom(es, "parseInt"), v_obj(pi), PF_HIDDEN);
    put_prop(es, c_number, atom(es, "parseFloat"), v_obj(pf), PF_HIDDEN);
    def_fn(es, g, "isNaN", 702, 1);
    def_fn(es, g, "isFinite", 703, 1);
    def_fn(es, g, "encodeURIComponent", 704, 1);
    def_fn(es, g, "decodeURIComponent", 705, 1);
    def_fn(es, g, "encodeURI", 706, 1);
    def_fn(es, g, "decodeURI", 707, 1);
    def_fn(es, g, "escape", 708, 1);
    def_fn(es, g, "unescape", 709, 1);
    def_fn(es, g, "queueMicrotask", 710, 1);
    def_fn(es, g, "setTimeout", 711, 2);
    def_fn(es, g, "clearTimeout", 712, 1);
    def_fn(es, g, "setInterval", 713, 2);
    def_fn(es, g, "clearInterval", 714, 1);
    def_fn(es, g, "atob", 716, 1);
    def_fn(es, g, "btoa", 717, 1);
    def_fn(es, g, "eval", 718, 1);
    def_fn(es, g, "requestAnimationFrame", 719, 1);
    def_fn(es, g, "cancelAnimationFrame", 712, 1);
    def_fn(es, g, "setImmediate", 720, 1);

    // Errors
    let c_error = def_ctor(es, "Error", 750, 1, P_ERROR);
    put_prop(es, P_ERROR, A_NAME, v_str(atom(es, "Error")), PF_HIDDEN);
    put_prop(es, P_ERROR, A_MESSAGE, v_str(A_EMPTY), PF_HIDDEN);
    def_fn(es, P_ERROR, "toString", 760, 0);
    def_fn(es, c_error, "captureStackTrace", 761, 1);
    put_prop(es, c_error, atom(es, "stackTraceLimit"), v_int(10), PF_DEFAULT);
    P_TYPE_ERROR = error_subclass(es, "TypeError", 751, c_error);
    P_RANGE_ERROR = error_subclass(es, "RangeError", 752, c_error);
    P_SYNTAX_ERROR = error_subclass(es, "SyntaxError", 753, c_error);
    P_REFERENCE_ERROR = error_subclass(es, "ReferenceError", 754, c_error);
    P_EVAL_ERROR = error_subclass(es, "EvalError", 755, c_error);
    P_URI_ERROR = error_subclass(es, "URIError", 756, c_error);
    error_subclass(es, "AggregateError", 757, c_error);

    // Iterators
    def_sym_fn(es, P_ITERATOR, SYM_ITERATOR, "[Symbol.iterator]", 871, 0);
    let itnext = make_native(es, 872, "next", 0);
    NATIVE_ITER_NEXT_OBJ = itnext;
    put_prop(es, P_ARRAY_ITER, A_NEXT, v_obj(itnext), PF_HIDDEN);
    put_prop(es, P_MAP_ITER, A_NEXT, v_obj(itnext), PF_HIDDEN);
    put_prop(es, P_SET_ITER, A_NEXT, v_obj(itnext), PF_HIDDEN);
    put_prop(es, P_STRING_ITER, A_NEXT, v_obj(itnext), PF_HIDDEN);
    put_prop(es, P_REGEXP_ITER, A_NEXT, v_obj(itnext), PF_HIDDEN);
    put_prop(es, P_ARRAY_ITER, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Array Iterator")), PF_CONF);
    put_prop(es, P_MAP_ITER, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Map Iterator")), PF_CONF);
    put_prop(es, P_SET_ITER, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Set Iterator")), PF_CONF);
    put_prop(es, P_STRING_ITER, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "String Iterator")), PF_CONF);
    let gnext = def_fn(es, P_GENERATOR, "next", 873, 1);
    NATIVE_GEN_NEXT_OBJ = gnext;
    def_fn(es, P_GENERATOR, "return", 874, 1);
    def_fn(es, P_GENERATOR, "throw", 875, 1);
    put_prop(es, P_GENERATOR, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "Generator")), PF_CONF);
    def_sym_fn(es, async_iter_proto, SYM_ASYNC_ITERATOR, "[Symbol.asyncIterator]", 871, 0);
    def_fn(es, P_ASYNC_GENERATOR, "next", 876, 1);
    def_fn(es, P_ASYNC_GENERATOR, "return", 877, 1);
    def_fn(es, P_ASYNC_GENERATOR, "throw", 878, 1);
    put_prop(es, P_GENERATOR_FUNCTION, A_PROTOTYPE, v_obj(P_GENERATOR), PF_CONF);
    put_prop(es, P_GENERATOR_FUNCTION, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "GeneratorFunction")), PF_CONF);
    put_prop(es, P_ASYNC_FUNCTION, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "AsyncFunction")), PF_CONF);
    let iter_ctor = def_ctor(es, "Iterator", 879, 0, P_ITERATOR);
    let _ic = iter_ctor;

    init_collections(es);
    init_promise(es);
    init_regexp(es);
    init_date(es);
    init_reflect(es);
    init_console(es);
    init_bigint(es);
    host_init(es);
}

fn error_subclass(es: Es&, name: const u8[:], id: i64, parent: i64) -> i64 {
    let proto = obj_new(es, P_ERROR, OC_PLAIN);
    let c = def_ctor(es, name, id, 1, proto);
    es.objs[c].proto = parent as i32;
    put_prop(es, proto, A_NAME, v_str(atom(es, name)), PF_HIDDEN);
    put_prop(es, proto, A_MESSAGE, v_str(A_EMPTY), PF_HIDDEN);
    return proto;
}

// ---------------------------------------------------------------------------
// Helpers for natives

recursive fn len_of(es: Es&, o: Val) -> i64, bool {
    if o.k == VK_OBJ && es.objs[o.r].cls == OC_ARRAY { return es.objs[o.r].el_len, true; }
    if o.k == VK_OBJ && es.objs[o.r].cls == OC_HOST { return typed_len(es, o.r), true; }
    let lv, ok = get(es, o, A_LENGTH);
    if !ok { return 0, false; }
    let n, ok2 = to_number(es, lv);
    if !ok2 { return 0, false; }
    let i = to_integer_f(n);
    if i <= 0.0 { return 0, true; }
    if i > 9007199254740991.0 { return 9007199254740991, true; }
    return i as! i64, true;
}
recursive fn arg_num(es: Es&, ab: i64, argc: i64, i: i64) -> f64, bool {
    return to_number(es, arg(es, ab, argc, i));
}
// Relative index helper: clamp to [0, len].
fn rel_index(n: f64, len: i64) -> i64 {
    let x = to_integer_f(n);
    if x < 0.0 {
        let r = (len as f64) + x;
        if r < 0.0 { return 0; }
        return r as! i64;
    }
    if x > (len as f64) { return len; }
    return x as! i64;
}
recursive fn this_string(es: Es&, this: Val, name: const u8[:]) -> i64, bool {
    if this.k == VK_STR { return this.r, true; }
    if is_nullish(this) {
        var b: u8[>..] = [];
        b.append("String.prototype.");
        b.append(name);
        b.append(" called on null or undefined");
        throw_type(es, b[..]);
        return A_EMPTY, false;
    }
    return to_string(es, this);
}
recursive fn arg_string(es: Es&, ab: i64, argc: i64, i: i64) -> i64, bool {
    return to_string(es, arg(es, ab, argc, i));
}
fn new_str_units(es: Es&, u: const u16[:]) -> Val { return v_str(str_new_units(es, u)); }

fn obj_class_name(es: Es&, o: i64) -> const u8[:] {
    let cls = es.objs[o].cls;
    if cls == OC_ARRAY { return "Array"; }
    if es.objs[o].callable { return "Function"; }
    if cls == OC_ERROR { return "Error"; }
    if cls == OC_BOOLEAN { return "Boolean"; }
    if cls == OC_NUMBER { return "Number"; }
    if cls == OC_STRING { return "String"; }
    if cls == OC_DATE { return "Date"; }
    if cls == OC_REGEXP { return "RegExp"; }
    if cls == OC_ARGUMENTS { return "Arguments"; }
    return "Object";
}

recursive fn from_property_descriptor(es: Es&, o: i64, key: i64) -> Val, bool {
    let cls = es.objs[o].cls;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 {
            let v = el_get(es, o, idx);
            if v.k == VK_HOLE { return v_undef(), true; }
            let d = plain_obj(es);
            add_prop(es, d, A_VALUE, v, PF_DEFAULT);
            let frozen = es.objs[o].pv.k == 2;
            add_prop(es, d, A_WRITABLE, v_bool(!frozen), PF_DEFAULT);
            add_prop(es, d, A_ENUMERABLE, v_bool(true), PF_DEFAULT);
            add_prop(es, d, A_CONFIGURABLE, v_bool(!frozen), PF_DEFAULT);
            return v_obj(d), true;
        }
        if key == A_LENGTH && cls == OC_ARRAY {
            let d = plain_obj(es);
            add_prop(es, d, A_VALUE, v_int(es.objs[o].el_len), PF_DEFAULT);
            add_prop(es, d, A_WRITABLE, v_bool(es.objs[o].pv.k != 2), PF_DEFAULT);
            add_prop(es, d, A_ENUMERABLE, v_bool(false), PF_DEFAULT);
            add_prop(es, d, A_CONFIGURABLE, v_bool(false), PF_DEFAULT);
            return v_obj(d), true;
        }
    }
    if cls == OC_STRING && !key_is_sym(key) {
        let s = es.objs[o].pv.r;
        let idx = str_index(es, key);
        if idx >= 0 && idx < es.strs[s].len || key == A_LENGTH {
            let d = plain_obj(es);
            var v = v_int(es.strs[s].len);
            if key != A_LENGTH { v = v_str(str_slice(es, s, idx, idx + 1)); }
            add_prop(es, d, A_VALUE, v, PF_DEFAULT);
            add_prop(es, d, A_WRITABLE, v_bool(false), PF_DEFAULT);
            add_prop(es, d, A_ENUMERABLE, v_bool(key != A_LENGTH), PF_DEFAULT);
            add_prop(es, d, A_CONFIGURABLE, v_bool(false), PF_DEFAULT);
            return v_obj(d), true;
        }
    }
    if cls == OC_HOST && host_has_own(es, o, key) {
        let v, ok = get_from(es, o, key, v_obj(o));
        if !ok { return v_undef(), false; }
        let d = plain_obj(es);
        add_prop(es, d, A_VALUE, v, PF_DEFAULT);
        add_prop(es, d, A_WRITABLE, v_bool(true), PF_DEFAULT);
        add_prop(es, d, A_ENUMERABLE, v_bool(true), PF_DEFAULT);
        add_prop(es, d, A_CONFIGURABLE, v_bool(true), PF_DEFAULT);
        return v_obj(d), true;
    }
    if cls == OC_PROXY { return proxy_get_own_descriptor(es, o, key); }
    if cls == OC_NODE && es.objs[o].b > 0 {
        let v, has, ok = node_named(es, o, key);
        if !ok { return v_undef(), false; }
        if has {
            let d = plain_obj(es);
            let at = str_index(es, key) >= 0;
            add_prop(es, d, A_VALUE, v, PF_DEFAULT);
            add_prop(es, d, A_WRITABLE, v_bool(at && es.objs[o].b == NODE_SELECT), PF_DEFAULT);
            add_prop(es, d, A_ENUMERABLE, v_bool(at), PF_DEFAULT);
            add_prop(es, d, A_CONFIGURABLE, v_bool(true), PF_DEFAULT);
            return v_obj(d), true;
        }
    }
    let p = own(es, o, key);
    if p < 0 { return v_undef(), true; }
    let pr = es.props[p];
    let d = plain_obj(es);
    if (pr.flags & PF_ACCESSOR) != 0 {
        var gv = v_undef();
        var sv = v_undef();
        if es.accessors[pr.access].getter >= 0 { gv = v_obj(es.accessors[pr.access].getter); }
        if es.accessors[pr.access].setter >= 0 { sv = v_obj(es.accessors[pr.access].setter); }
        add_prop(es, d, A_GET, gv, PF_DEFAULT);
        add_prop(es, d, A_SET, sv, PF_DEFAULT);
    } else {
        add_prop(es, d, A_VALUE, pr.v, PF_DEFAULT);
        add_prop(es, d, A_WRITABLE, v_bool((pr.flags & PF_WRITE) != 0), PF_DEFAULT);
    }
    add_prop(es, d, A_ENUMERABLE, v_bool((pr.flags & PF_ENUM) != 0), PF_DEFAULT);
    add_prop(es, d, A_CONFIGURABLE, v_bool((pr.flags & PF_CONF) != 0), PF_DEFAULT);
    return v_obj(d), true;
}

recursive fn owns(es: Es&, o: i64, key: i64) -> Val, bool {
    if es.objs[o].cls == OC_PROXY {
        let d, ok = proxy_get_own_descriptor(es, o, key);
        return v_bool(d.k == VK_OBJ), ok;
    }
    return v_bool(has_own(es, o, key)), true;
}

recursive fn define_from_descriptor(es: Es&, o: i64, key: i64, desc: Val) -> bool {
    let accepted, ok = define_result(es, o, key, desc);
    if !ok { return false; }
    if !accepted {
        var b: u8[>..] = [];
        b.append("Cannot redefine property: ");
        if !key_is_sym(key) { str_utf8(es, key, b); }
        return throw_type(es, b[..]);
    }
    return true;
}
// Convert exactly once, in observable order, before invoking a proxy or
// looking up the target property. A hole distinguishes absent from undefined.
// The second result separates a JS exception from a rejected definition.
recursive fn define_result(es: Es&, o: i64, key: i64, desc: Val) -> bool, bool {
    if desc.k != VK_OBJ { return false, throw_type(es, "Property description must be an object"); }
    let names: i64[6] = [A_ENUMERABLE, A_CONFIGURABLE, A_VALUE, A_WRITABLE, A_GET, A_SET];
    var d: Val[6] = [v_hole(); 6];
    for i in 6 {
        let has, ok = has_property(es, desc.r, names[i]);
        if !ok { return false, false; }
        if !has { continue; }
        let v, read = get(es, desc, names[i]);
        if !read { return false, false; }
        if i >= 4 && v.k != VK_UNDEF && !is_callable(es, v) {
            return false, throw_type(es, "Accessor must be a function");
        }
        d[i] = if i < 2 || i == 3 { v_bool(truthy(es, v)) } else { v };
    }
    if (d[4].k != VK_HOLE || d[5].k != VK_HOLE) && (d[2].k != VK_HOLE || d[3].k != VK_HOLE) {
        return false, throw_type(es, "Invalid property descriptor");
    }
    return apply_descriptor(es, o, key, d);
}
recursive fn apply_descriptor(es: Es&, o: i64, key: i64, d: Val[6]) -> bool, bool {
    if es.objs[o].cls == OC_PROXY {
        let target = es.objs[o].a;
        let handler = es.objs[o].b;
        let trap, ok = proxy_trap(es, o, atom(es, "defineProperty"));
        if !ok { return false, false; }
        if trap.k == VK_UNDEF { return apply_descriptor(es, target, key, d); }
        let copy = plain_obj(es);
        let names: i64[6] = [A_ENUMERABLE, A_CONFIGURABLE, A_VALUE, A_WRITABLE, A_GET, A_SET];
        let order: i64[6] = [2,3,4,5,0,1];
        for i in order {
            if d[i].k != VK_HOLE { add_prop(es, copy, names[i], d[i], PF_DEFAULT); }
        }
        let r, called = call3(es, trap, v_obj(handler), v_obj(target), key_to_val(es, key), v_obj(copy));
        return called && truthy(es, r), called;
    }
    let has_e = d[0].k != VK_HOLE;
    let has_c = d[1].k != VK_HOLE;
    let has_value = d[2].k != VK_HOLE;
    let has_w = d[3].k != VK_HOLE;
    let has_get = d[4].k != VK_HOLE;
    let has_set = d[5].k != VK_HOLE;
    // existing property flags
    var flags: i64 = 0;
    let cls = es.objs[o].cls;
    var existing = -1;
    var el_existing = false;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) && str_index(es, key) >= 0 {
        if el_get(es, o, str_index(es, key)).k != VK_HOLE { el_existing = true; flags = PF_DEFAULT; }
    } else {
        existing = own(es, o, key);
        if existing >= 0 {
            flags = es.props[existing].flags & (PF_ENUM | PF_WRITE | PF_CONF | PF_ACCESSOR);
            if (flags & PF_CONF) == 0 {
                if (has_c && truthy(es, d[1])) || (has_e && truthy(es, d[0]) != ((flags & PF_ENUM) != 0)) { return false, true; }
                if (flags & PF_ACCESSOR) != 0 {
                    let old = es.accessors[es.props[existing].access];
                    if has_value || has_w ||
                        (has_get && old.getter != (if d[4].k == VK_OBJ { d[4].r } else { -1 })) ||
                        (has_set && old.setter != (if d[5].k == VK_OBJ { d[5].r } else { -1 })) { return false, true; }
                } else {
                    if has_get || has_set { return false, true; }
                    if (flags & PF_WRITE) == 0 && ((has_w && truthy(es, d[3])) ||
                        (has_value && !same_value(es, es.props[existing].v, d[2]))) { return false, true; }
                }
            }
        } else if !es.objs[o].extensible { return false, true; }
    }
    if has_e {
        if truthy(es, d[0]) { flags = flags | PF_ENUM; } else { flags = flags & ~PF_ENUM; }
    }
    if has_c {
        if truthy(es, d[1]) { flags = flags | PF_CONF; } else { flags = flags & ~PF_CONF; }
    }
    if has_get || has_set {
        var gf: i64 = if d[4].k == VK_OBJ { d[4].r } else { -1 };
        var sf: i64 = if d[5].k == VK_OBJ { d[5].r } else { -1 };
        if el_existing {
            // convert element into a named accessor: rare; store as named prop
            el_set(es, o, str_index(es, key), v_hole());
        }
        var p = own(es, o, key);
        if p < 0 { p = add_prop(es, o, key, v_undef(), flags | PF_ACCESSOR); }
        let old = es.props[p];
        if (old.flags & PF_ACCESSOR) != 0 {
            if !has_get { gf = es.accessors[old.access].getter; }
            if !has_set { sf = es.accessors[old.access].setter; }
        }
        es.props[p].flags = ((flags | PF_ACCESSOR) & ~PF_WRITE) as i32;
        set_access(es, p, gf, sf);
        es.props[p].v = v_undef();
        return true, true;
    }
    var v = if has_value { d[2] } else { v_undef() };
    if has_w {
        if truthy(es, d[3]) { flags = flags | PF_WRITE; } else { flags = flags & ~PF_WRITE; }
    }
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 {
            if (flags & (PF_ENUM | PF_WRITE | PF_CONF)) == PF_DEFAULT || (el_existing && !has_e && !has_c && !has_w) {
                if !has_value && el_existing { return true, true; }
                el_set(es, o, idx, v);
                return true, true;
            }
            if !has_value && el_existing { v = el_get(es, o, idx); }
            if idx < es.objs[o].el_len { el_set(es, o, idx, v_hole()); }
        }
        if key == A_LENGTH && cls == OC_ARRAY {
            if has_value { if !set_length(es, o, v) { return false, false; } }
            if has_w && (flags & PF_WRITE) == 0 { es.objs[o].pv = Val { k: 2, r: 0, n: 0.0 }; }
            return true, true;
        }
    }
    let p = own(es, o, key);
    if p >= 0 {
        if (es.props[p].flags & PF_ACCESSOR) != 0 && !has_value && !has_w {
            // a generic descriptor keeps the accessor, changing only its flags
            es.props[p].flags = ((flags | PF_ACCESSOR) & ~PF_WRITE) as i32;
            return true, true;
        }
        if (es.props[p].flags & PF_ACCESSOR) != 0 {
            clear_access(es, p);
            flags = flags & ~PF_ACCESSOR;
            es.props[p].v = v;
        } else if has_value { es.props[p].v = v; }
        es.props[p].flags = (flags & ~PF_ACCESSOR) as i32;
        return true, true;
    }
    add_prop(es, o, key, v, flags & ~PF_ACCESSOR);
    return true, true;
}

// Make array-like elements frozen/sealed etc.
fn freeze_obj(es: Es&, o: i64, freeze: bool) {
    if es.objs[o].callable { materialize(es, o); }
    es.objs[o].extensible = false;
    var p = es.objs[o].first;
    while p >= 0 {
        var fl = es.props[p].flags & ~PF_CONF;
        if freeze && (fl & PF_ACCESSOR) == 0 { fl = fl & ~PF_WRITE; }
        es.props[p].flags = fl as i32;
        p = es.props[p].next;
    }
    if freeze && has_elements(es, o) { es.objs[o].pv = Val { k: 2, r: 0, n: 0.0 }; }
}
fn is_frozen(es: Es&, o: i64, check_write: bool) -> bool {
    if es.objs[o].extensible { return false; }
    if has_elements(es, o) && es.objs[o].el_len > 0 && check_write && es.objs[o].pv.k != 2 { return false; }
    var p = es.objs[o].first;
    while p >= 0 {
        let fl = es.props[p].flags;
        if (fl & PF_CONF) != 0 { return false; }
        if check_write && (fl & PF_ACCESSOR) == 0 && (fl & PF_WRITE) != 0 { return false; }
        p = es.props[p].next;
    }
    return true;
}

// ---------------------------------------------------------------------------
// Native dispatcher

recursive fn native_call(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    if id < 200 { return native_object(es, id, f, this, ab, argc, construct, nt); }
    if id < 300 { return native_function(es, id, f, this, ab, argc, construct, nt); }
    if id < 400 { return native_array(es, id, f, this, ab, argc, construct, nt); }
    if id < 500 { return native_string(es, id, f, this, ab, argc, construct, nt); }
    if id < 600 { return native_number(es, id, f, this, ab, argc, construct, nt); }
    if id < 650 { return native_math(es, id, this, ab, argc); }
    if id < 700 { return native_json(es, id, this, ab, argc); }
    if id < 750 { return native_global(es, id, f, this, ab, argc); }
    if id < 800 { return native_error(es, id, f, this, ab, argc, construct, nt); }
    if id < 870 { return native_collection(es, id, f, this, ab, argc, construct, nt); }
    if id < 900 { return native_iter(es, id, f, this, ab, argc, construct, nt); }
    if id < 950 { return native_promise(es, id, f, this, ab, argc, construct, nt); }
    if id < 1000 { return native_regexp(es, id, f, this, ab, argc, construct, nt); }
    if id < 1100 { return native_date(es, id, f, this, ab, argc, construct, nt); }
    if id < 1200 { return native_reflect(es, id, f, this, ab, argc, construct, nt); }
    if id < 1300 { return native_console(es, id, this, ab, argc); }
    if id == 1301 {
        if construct { throw_type(es, "BigInt is not a constructor"); return v_undef(), false; }
        let p, ok = to_primitive(es, arg(es, ab, argc, 0), 1);
        if !ok { return v_undef(), false; }
        if p.k == VK_NUM {
            if !num_is_finite(p.n) || floor(p.n) != p.n {
                var m: u8[>..] = [];
                m.append("The number ");
                units_to_utf8(m, str_units(es, num_to_str(es, p.n)));
                m.append(" cannot be converted to a BigInt because it is not an integer");
                throw_range(es, m[..]);
                return v_undef(), false;
            }
            return big_of_num(es, p.n), true;
        }
        let b, ok2 = to_bigint(es, p);
        return v_big(b), ok2;
    }
    if id >= 1302 && id <= 1304 { // toString, toLocaleString, valueOf
        var b = this;
        if this.k == VK_OBJ && es.objs[this.r].pv.k == VK_BIG { b = es.objs[this.r].pv; }
        if b.k != VK_BIG { throw_type(es, "BigInt.prototype method called on a value that is not a BigInt"); return v_undef(), false; }
        if id == 1304 { return b, true; }
        var radix = 10.0;
        let a0 = arg(es, ab, argc, 0);
        if id == 1302 && a0.k != VK_UNDEF {
            let n, ok = to_number(es, a0);
            if !ok { return v_undef(), false; }
            radix = trunc_f(n);
            if !(radix >= 2.0 && radix <= 36.0) { throw_range(es, "toString() radix must be between 2 and 36"); return v_undef(), false; }
        }
        let s = big_text(es, b.r, radix as! i64);
        if id == 1302 || radix != 10.0 { return v_str(s), true; }
        // thousands, as en-US groups them
        let st = es.strs[s];
        let u0 = es.units.len;
        for i in st.len {
            let c = es.units[st.start + i];
            if i > 0 && (st.len - i) % 3 == 0 && es.units[st.start + i - 1] as i64 != '-' { es.units.push(','); }
            es.units.push(c);
        }
        return v_str(str_from_tail(es, u0)), true;
    }
    if id == 1305 || id == 1306 { // asIntN, asUintN
        let n, ok = to_number(es, arg(es, ab, argc, 0));
        if !ok { return v_undef(), false; }
        if n < 0.0 || n > 9007199254740991.0 { throw_range(es, "Invalid value: not (convertible to) a safe integer"); return v_undef(), false; }
        let b, ok2 = to_bigint(es, arg(es, ab, argc, 1));
        if !ok2 { return v_undef(), false; }
        return big_wrap(es, b, n as! i64, id == 1305), true;
    }
    return native_host(es, id, f, this, ab, argc, construct, nt);
}

recursive fn native_object(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    match id {
        100 => {
            if construct && nt.k == VK_OBJ && nt.r != f {
                let o, ok = ordinary_create_from(es, nt, P_OBJECT, OC_PLAIN);
                return v_obj(o), ok;
            }
            if is_nullish(a0) { return v_obj(plain_obj(es)), true; }
            let o, ok = to_object(es, a0);
            return v_obj(o), ok;
        },
        101, 102, 103 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            let kmark = es.ktmp.len;
            own_keys(es, o, true, false, true);
            let kend = es.ktmp.len;
            let out = array_new(es);
            for kix in kmark..kend {
                let k = es.ktmp[kix];
                if id == 101 { el_push(es, out, v_str(k)); continue; }
                let v, ok2 = get_from(es, o, k, v_obj(o));
                if !ok2 { return v_undef(), false; }
                if id == 102 { el_push(es, out, v); }
                else {
                    let pair = array_new(es);
                    el_push(es, pair, v_str(k));
                    el_push(es, pair, v);
                    el_push(es, out, v_obj(pair));
                }
            }
            es.ktmp.resize(kmark);
            return v_obj(out), true;
        },
        104 => {
            let t, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            for i in 1..argc {
                let src = arg(es, ab, argc, i);
                if is_nullish(src) { continue; }
                let so, ok2 = to_object(es, src);
                if !ok2 { return v_undef(), false; }
                let kmark = es.ktmp.len;
                own_keys(es, so, true, true, true);
                let kend = es.ktmp.len;
                for kix in kmark..kend {
                    let k = es.ktmp[kix];
                    let v, ok3 = get_from(es, so, k, v_obj(so));
                    if !ok3 { return v_undef(), false; }
                    if !set_on(es, t, k, v, v_obj(t)) { return v_undef(), false; }
                }
                es.ktmp.resize(kmark);
            }
            return v_obj(t), true;
        },
        105 => {
            var proto: i64 = -1;
            if a0.k == VK_OBJ { proto = a0.r; }
            else if a0.k != VK_NULL { throw_type(es, "Object prototype may only be an Object or null"); return v_undef(), false; }
            let o = obj_new(es, proto, OC_PLAIN);
            let props = arg(es, ab, argc, 1);
            if props.k == VK_OBJ {
                if !define_properties(es, o, props) { return v_undef(), false; }
            }
            return v_obj(o), true;
        },
        106 => {
            if a0.k != VK_OBJ { throw_type(es, "Object.defineProperty called on non-object"); return v_undef(), false; }
            let key, ok = to_key(es, arg(es, ab, argc, 1));
            if !ok { return v_undef(), false; }
            if !define_from_descriptor(es, a0.r, key, arg(es, ab, argc, 2)) { return v_undef(), false; }
            return a0, true;
        },
        107 => {
            if a0.k != VK_OBJ { throw_type(es, "Object.defineProperties called on non-object"); return v_undef(), false; }
            if !define_properties(es, a0.r, arg(es, ab, argc, 1)) { return v_undef(), false; }
            return a0, true;
        },
        108, 119 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            let kmark = es.ktmp.len;
            own_keys(es, o, id == 108, id == 119, false);
            let kend = es.ktmp.len;
            let out = array_new(es);
            for kix in kmark..kend {
                let k = es.ktmp[kix]; el_push(es, out, key_to_val(es, k)); }
            es.ktmp.resize(kmark);
            return v_obj(out), true;
        },
        109 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            let key, ok2 = to_key(es, arg(es, ab, argc, 1));
            if !ok2 { return v_undef(), false; }
            return from_property_descriptor(es, o, key);
        },
        121 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            let kmark = es.ktmp.len;
            own_keys(es, o, true, true, false);
            let kend = es.ktmp.len;
            let out = plain_obj(es);
            for kix in kmark..kend {
                let k = es.ktmp[kix];
                let d, ok2 = from_property_descriptor(es, o, k);
                if !ok2 { return v_undef(), false; }
                add_prop(es, out, k, d, PF_DEFAULT);
            }
            es.ktmp.resize(kmark);
            return v_obj(out), true;
        },
        110 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            if es.objs[o].cls == OC_PROXY { return proxy_get_proto(es, o); }
            let p = es.objs[o].proto;
            if p < 0 { return v_null(), true; }
            return v_obj(p), true;
        },
        111 => {
            let p = arg(es, ab, argc, 1);
            if a0.k != VK_OBJ { return a0, true; }
            if p.k == VK_OBJ { es.objs[a0.r].proto = p.r; }
            else if p.k == VK_NULL { es.objs[a0.r].proto = -1; }
            else { throw_type(es, "Object prototype may only be an Object or null"); return v_undef(), false; }
            return a0, true;
        },
        112, 114 => {
            if a0.k == VK_OBJ { freeze_obj(es, a0.r, id == 112); }
            return a0, true;
        },
        113, 115 => {
            if a0.k != VK_OBJ { return v_bool(true), true; }
            return v_bool(is_frozen(es, a0.r, id == 113)), true;
        },
        116 => {
            if a0.k == VK_OBJ { es.objs[a0.r].extensible = false; }
            return a0, true;
        },
        117 => {
            if a0.k != VK_OBJ { return v_bool(false), true; }
            return v_bool(es.objs[a0.r].extensible), true;
        },
        118 => {
            let o = plain_obj(es);
            let it, nx, ok = get_iterator(es, a0);
            if !ok { return v_undef(), false; }
            loop {
                let e, done, ok2 = iter_step(es, it, nx);
                if !ok2 { return v_undef(), false; }
                if done { break; }
                let k, ok3 = get_index(es, e, 0.0);
                if !ok3 { return v_undef(), false; }
                let v, ok4 = get_index(es, e, 1.0);
                if !ok4 { return v_undef(), false; }
                let key, ok5 = to_key(es, k);
                if !ok5 { return v_undef(), false; }
                define_own(es, o, key, v, PF_DEFAULT);
            }
            return v_obj(o), true;
        },
        120 => { return v_bool(same_value(es, a0, arg(es, ab, argc, 1))), true; },
        122 => {
            let out = obj_new(es, -1, OC_PLAIN);
            let cb = arg(es, ab, argc, 1);
            let it, nx, ok = get_iterator(es, a0);
            if !ok { return v_undef(), false; }
            var i: i64 = 0;
            loop {
                let e, done, ok2 = iter_step(es, it, nx);
                if !ok2 { return v_undef(), false; }
                if done { break; }
                let k, ok3 = call2(es, cb, v_undef(), e, v_int(i));
                if !ok3 { return v_undef(), false; }
                let key, ok4 = to_key(es, k);
                if !ok4 { return v_undef(), false; }
                var p = own(es, out, key);
                if p < 0 { p = add_prop(es, out, key, v_obj(array_new(es)), PF_DEFAULT); }
                el_push(es, es.props[p].v.r, e);
                i += 1;
            }
            return v_obj(out), true;
        },
        123 => {
            let o, ok = to_object(es, a0);
            if !ok { return v_undef(), false; }
            let key, ok2 = to_key(es, arg(es, ab, argc, 1));
            if !ok2 { return v_undef(), false; }
            return owns(es, o, key);
        },
        130 => {
            let key, ok2 = to_key(es, a0);
            if !ok2 { return v_undef(), false; }
            let o, ok = to_object(es, this);
            if !ok { return v_undef(), false; }
            return owns(es, o, key);
        },
        131 => {
            if a0.k != VK_OBJ || this.k != VK_OBJ { return v_bool(false), true; }
            var x = es.objs[a0.r].proto;
            while x >= 0 {
                if x == this.r { return v_bool(true), true; }
                x = es.objs[x].proto;
            }
            return v_bool(false), true;
        },
        132 => {
            let key, ok2 = to_key(es, a0);
            if !ok2 { return v_undef(), false; }
            let o, ok = to_object(es, this);
            if !ok { return v_undef(), false; }
            if es.objs[o].cls == OC_PROXY {
                let d, ok3 = proxy_get_own_descriptor(es, o, key);
                if !ok3 { return v_undef(), false; }
                if d.k != VK_OBJ { return v_bool(false), true; }
                let e, ok4 = get(es, d, A_ENUMERABLE);
                return v_bool(ok4 && truthy(es, e)), ok4;
            }
            if !has_own(es, o, key) { return v_bool(false), true; }
            return v_bool(own_enumerable(es, o, key)), true;
        },
        133, 134 => {
            if this.k == VK_UNDEF { return v_str(atom(es, "[object Undefined]")), true; }
            if this.k == VK_NULL { return v_str(atom(es, "[object Null]")), true; }
            let o, ok = to_object(es, this);
            if !ok { return v_undef(), false; }
            let tag, ok2 = get(es, v_obj(o), key_sym(SYM_TO_STRING_TAG));
            if !ok2 { return v_undef(), false; }
            var b: u8[>..] = [];
            b.append("[object ");
            if tag.k == VK_STR { str_utf8(es, tag.r, b); }
            else { b.append(obj_class_name(es, o)); }
            b.push(']');
            return v_str(atom(es, b[..])), true;
        },
        135 => {
            let o, ok = to_object(es, this);
            return v_obj(o), ok;
        },
        136 => {
            let o, ok = to_object(es, this);
            if !ok { return v_undef(), false; }
            let p = es.objs[o].proto;
            if p < 0 { return v_null(), true; }
            return v_obj(p), true;
        },
        137 => {
            if this.k == VK_OBJ {
                if a0.k == VK_OBJ { es.objs[this.r].proto = a0.r; }
                else if a0.k == VK_NULL { es.objs[this.r].proto = -1; }
            }
            return v_undef(), true;
        },
        138 => {
            let key, ok = to_key(es, a0);
            if !ok || this.k != VK_OBJ { return v_undef(), ok; }
            var o: i64 = this.r;
            while o >= 0 {
                let p = own(es, o, key);
                if p >= 0 {
                    if (es.props[p].flags & PF_ACCESSOR) != 0 && es.accessors[es.props[p].access].getter >= 0 { return v_obj(es.accessors[es.props[p].access].getter), true; }
                    return v_undef(), true;
                }
                o = es.objs[o].proto;
            }
            return v_undef(), true;
        },
        139 => {
            let key, ok = to_key(es, a0);
            if !ok || this.k != VK_OBJ { return v_undef(), ok; }
            let fv = arg(es, ab, argc, 1);
            if fv.k == VK_OBJ { put_accessor(es, this.r, key, fv.r, -1, PF_ENUM | PF_CONF); }
            return v_undef(), true;
        },
        _ => { return v_undef(), true; },
    }
}

recursive fn define_properties(es: Es&, o: i64, props: Val) -> bool {
    let po, ok = to_object(es, props);
    if !ok { return false; }
    let kmark = es.ktmp.len;
    own_keys(es, po, true, true, true);
    let kend = es.ktmp.len;
    for kix in kmark..kend {
        let k = es.ktmp[kix];
        let d, ok2 = get_from(es, po, k, v_obj(po));
        if !ok2 { return false; }
        if !define_from_descriptor(es, o, k, d) { return false; }
    }
    es.ktmp.resize(kmark);
    return true;
}

fn append_str_utf8_src(es: Es&, s: i64) {
    let st = es.strs[s];
    var i: i64 = 0;
    while i < st.len {
        var c = es.units[st.start + i] as i64;
        if c >= 0xD800 && c < 0xDC00 && i + 1 < st.len {
            let d = es.units[st.start + i + 1] as i64;
            if d >= 0xDC00 && d < 0xE000 { c = ((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000; i += 1; }
        }
        push_utf8_cp(es.src, c);
        i += 1;
    }
}

// Function.prototype.toString source text.
fn function_source(es: Es&, f: i64) -> i64 {
    let cls = es.objs[f].cls;
    if cls == OC_FUNC {
        let t = es.tmpls[es.objs[f].a];
        if !is_prelude(es, es.objs[f].a) && t.src_end > t.src_start && t.src_end <= es.src.len {
            return str_new(es, es.src[t.src_start..t.src_end]);
        }
    }
    es.buf.clear();
    es.buf.append("function ");
    let nv, ok = get_from(es, f, A_NAME, v_obj(f));
    if ok && nv.k == VK_STR { str_utf8(es, nv.r, es.buf); }
    es.buf.append("() { [native code] }");
    return str_new(es, es.buf[..]);
}

recursive fn native_function(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    match id {
        200 => {
            // new Function(p1, ..., body)
            let mark = es.ktmp.len;
            for i in argc {
                let s, ok = to_string(es, arg(es, ab, argc, i));
                if !ok { es.ktmp.resize(mark); return v_undef(), false; }
                es.ktmp.push(s);
            }
            let start = es.src.len;
            es.src.append("(function anonymous(");
            for i in 0..argc - 1 {
                if i > 0 { es.src.push(','); }
                let s = es.ktmp[mark + i];
                append_str_utf8_src(es, s);
            }
            es.src.append("\n) {\n");
            if argc > 0 { let s = es.ktmp[mark + argc - 1]; append_str_utf8_src(es, s); }
            es.src.append("\n})");
            es.ktmp.resize(mark);
            return eval_source(es, start, es.src.len, 0);
        },
        201 => {
            if !is_callable(es, this) { throw_type(es, "Function.prototype.call called on non-function"); return v_undef(), false; }
            let base = es.sp;
            push(es, this);
            push(es, arg(es, ab, argc, 0));
            for i in 1..argc { push(es, es.stack[ab + i]); }
            return call_at(es, base + 2, max(argc - 1, 0));
        },
        202 => {
            if !is_callable(es, this) { throw_type(es, "Function.prototype.apply was called on a non-function"); return v_undef(), false; }
            let arr = arg(es, ab, argc, 1);
            let base = es.sp;
            push(es, this);
            push(es, arg(es, ab, argc, 0));
            var n: i64 = 0;
            if !is_nullish(arr) {
                if arr.k != VK_OBJ { throw_type(es, "CreateListFromArrayLike called on non-object"); return v_undef(), false; }
                let len, ok = len_of(es, arr);
                if !ok { return v_undef(), false; }
                for i in len {
                    let v, ok2 = get_index(es, arr, i as f64);
                    if !ok2 { return v_undef(), false; }
                    push(es, v);
                }
                n = len;
            }
            return call_at(es, base + 2, n);
        },
        203 => {
            if !is_callable(es, this) { throw_type(es, "Bind must be called on a function"); return v_undef(), false; }
            let b = obj_new(es, es.objs[this.r].proto, OC_BOUND);
            es.objs[b].a = this.r;
            es.objs[b].callable = true;
            es.objs[b].ctor = es.objs[this.r].ctor;
            el_push(es, b, arg(es, ab, argc, 0));
            for i in 1..argc { el_push(es, b, es.stack[ab + i]); }
            es.objs[b].pv = Val { k: 1, r: 0, n: 0.0 };
            let lv, ok = get(es, this, A_LENGTH);
            var len = 0.0;
            if ok && lv.k == VK_NUM { len = lv.n - ((max(argc - 1, 0)) as f64); if len < 0.0 { len = 0.0; } }
            add_prop(es, b, A_LENGTH, v_num(len), PF_CONF);
            let nv, ok2 = get(es, this, A_NAME);
            es.ubuf.clear();
            push_ascii(es.ubuf, "bound ");
            if ok2 && nv.k == VK_STR { for u in str_units(es, nv.r) { es.ubuf.push(u); } }
            add_prop(es, b, A_NAME, v_str(atom_units(es, es.ubuf[..])), PF_CONF);
            return v_obj(b), true;
        },
        204 => {
            if !is_callable(es, this) { throw_type(es, "Function.prototype.toString requires that 'this' be a Function"); return v_undef(), false; }
            return v_str(function_source(es, this.r)), true;
        },
        205 => {
            let r, ok = ordinary_has_instance(es, this, arg(es, ab, argc, 0));
            return v_bool(r), ok;
        },
        206 => { return v_undef(), true; },
        _ => { return v_undef(), true; },
    }
}

// ---------------------------------------------------------------------------
// Array natives

recursive fn array_species_create(es: Es&, orig: Val, n: i64) -> i64, bool {
    let a = array_new(es);
    if n > 0 && n < 10000000 { el_reserve(es, a, n); }
    return a, true;
}

// Merge sort helper with JS comparator. Returns false on exception.
recursive fn sort_compare(es: Es&, cmp: Val, a: Val, b: Val) -> i64, bool {
    if a.k == VK_UNDEF && b.k == VK_UNDEF { return 0, true; }
    if a.k == VK_UNDEF { return 1, true; }
    if b.k == VK_UNDEF { return -1, true; }
    if cmp.k != VK_UNDEF {
        let r, ok = call2(es, cmp, v_undef(), a, b);
        if !ok { return 0, false; }
        let n, ok2 = to_number(es, r);
        if !ok2 { return 0, false; }
        if n < 0.0 { return -1, true; }
        if n > 0.0 { return 1, true; }
        return 0, true;
    }
    if a.k == VK_NUM && b.k == VK_NUM {
        // default sort compares string forms
    }
    let sa, ok1 = to_string(es, a);
    if !ok1 { return 0, false; }
    let sb, ok2 = to_string(es, b);
    if !ok2 { return 0, false; }
    return str_cmp(es, sa, sb), true;
}
// Merge sort of es.stack[vb+lo..vb+hi) using es.stack[tb..] as scratch.
recursive fn merge_sort(es: Es&, vb: i64, tb: i64, lo: i64, hi: i64, cmp: Val) -> bool {
    if hi - lo < 2 { return true; }
    if hi - lo <= 8 {
        var i = lo + 1;
        while i < hi {
            let x = es.stack[vb + i];
            var j = i - 1;
            while j >= lo {
                let c, ok = sort_compare(es, cmp, es.stack[vb + j], x);
                if !ok { return false; }
                if c <= 0 { break; }
                es.stack[vb + j + 1] = es.stack[vb + j];
                j -= 1;
            }
            es.stack[vb + j + 1] = x;
            i += 1;
        }
        return true;
    }
    let mid = (lo + hi) / 2;
    if !merge_sort(es, vb, tb, lo, mid, cmp) { return false; }
    if !merge_sort(es, vb, tb, mid, hi, cmp) { return false; }
    var i = lo;
    var j = mid;
    var k = lo;
    while i < mid && j < hi {
        let c, ok = sort_compare(es, cmp, es.stack[vb + i], es.stack[vb + j]);
        if !ok { return false; }
        if c <= 0 { es.stack[tb + k] = es.stack[vb + i]; i += 1; } else { es.stack[tb + k] = es.stack[vb + j]; j += 1; }
        k += 1;
    }
    while i < mid { es.stack[tb + k] = es.stack[vb + i]; i += 1; k += 1; }
    while j < hi { es.stack[tb + k] = es.stack[vb + j]; j += 1; k += 1; }
    for x in lo..hi { es.stack[vb + x] = es.stack[tb + x]; }
    return true;
}

recursive fn join_array(es: Es&, o: Val, sep: i64, len: i64) -> Val, bool {
    let mark = es.ktmp.len;
    for i in len {
        let v, ok2 = get_index(es, o, i as f64);
        if !ok2 { es.ktmp.resize(mark); return v_undef(), false; }
        if is_nullish(v) { es.ktmp.push(A_EMPTY); continue; }
        let s, ok3 = to_string(es, v);
        if !ok3 { es.ktmp.resize(mark); return v_undef(), false; }
        es.ktmp.push(s);
    }
    let st = es.units.len;
    for i in len {
        if i > 0 { let ss = es.strs[sep]; for j in ss.len { es.units.push(es.units[ss.start + j]); } }
        let ps = es.strs[es.ktmp[mark + i]];
        for j in ps.len { es.units.push(es.units[ps.start + j]); }
    }
    es.ktmp.resize(mark);
    return fresh_text_result(es, str_from_tail(es, st)), true;
}

var JOIN_DEPTH: i64 = 0;

recursive fn is_concat_spreadable(es: Es&, v: Val) -> bool, bool {
    if v.k != VK_OBJ { return false, true; }
    let s, ok = get(es, v, key_sym(SYM_IS_CONCAT_SPREADABLE));
    if !ok { return false, false; }
    if s.k != VK_UNDEF { return truthy(es, s), true; }
    return is_array(es, v) || (es.objs[v.r].cls == OC_PROXY && is_array(es, v_obj(es.objs[v.r].a))), true;
}

recursive fn flatten_into(es: Es&, target: i64, src: Val, depth: f64, mapper: Val, this_arg: Val) -> bool {
    let len, ok = len_of(es, src);
    if !ok { return false; }
    for i in len {
        if src.k == VK_OBJ && has_elements(es, src.r) && el_get(es, src.r, i).k == VK_HOLE { continue; }
        var v, ok2 = get_index(es, src, i as f64);
        if !ok2 { return false; }
        if mapper.k != VK_UNDEF {
            let r, ok3 = call3(es, mapper, this_arg, v, v_int(i), src);
            if !ok3 { return false; }
            v = r;
        }
        if depth > 0.0 && is_array(es, v) {
            if !flatten_into(es, target, v, depth - 1.0, v_undef(), v_undef()) { return false; }
        } else {
            el_push(es, target, v);
        }
    }
    return true;
}

// Array-like receivers (including proxies) must observe the changes in
// order. Read only the removed range and the tail that actually moves.
recursive fn splice_read(es: Es&, o: i64, i: i64) -> Val, bool {
    let key, ok = to_key(es, v_int(i));
    if !ok { return v_undef(), false; }
    let present, checked = has_property(es, o, key);
    if !checked || !present { return v_hole(), checked; }
    return get(es, v_obj(o), key);
}
recursive fn splice_write(es: Es&, o: i64, i: i64, v: Val) -> bool {
    if v.k == VK_HOLE {
        let key, ok = to_key(es, v_int(i));
        if !ok { return false; }
        if delete_prop(es, o, key) { return true; }
        throw_type(es, "Cannot delete array element");
        return false;
    }
    if !set_index(es, v_obj(o), i as f64, v) { return false; }
    if es.set_failed { throw_type(es, "Cannot set array element"); return false; }
    return true;
}
recursive fn splice_generic(es: Es&, receiver: Val, len: i64, start: i64, del: i64, items: i64, ab: i64) -> Val, bool {
    let o, ok = to_object(es, receiver);
    if !ok { return v_undef(), false; }
    let removed = array_new(es);
    for i in del {
        let elem, read = splice_read(es, o, start + i);
        if !read { return v_undef(), false; }
        el_push(es, removed, elem);
    }
    let tail = len - start - del;
    if items != del {
        for j in tail {
            let at = start + (if items < del { j } else { tail - 1 - j });
            let elem, read = splice_read(es, o, at + del);
            if !read || !splice_write(es, o, at + items, elem) { return v_undef(), false; }
        }
        for j in max(0, del - items) {
            if !splice_write(es, o, len - 1 - j, v_hole()) { return v_undef(), false; }
        }
    }
    for j in items {
        if !splice_write(es, o, start + j, es.stack[ab + 2 + j]) { return v_undef(), false; }
    }
    if !set(es, v_obj(o), A_LENGTH, v_int(len - del + items)) { return v_undef(), false; }
    return v_obj(removed), true;
}
fn array_species_method(id: i64) -> bool {
    return id == 314 || id == 315 || id == 316 || id == 326 || id == 327 || id == 334 || id == 335;
}
recursive fn native_array(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    es.set_failed = false;
    let v, ok = native_array_impl(es, id, f, this, ab, argc, construct, nt);
    if ok && es.set_failed {
        es.set_failed = false;
        throw_type(es, "Cannot modify a frozen or read-only array");
        return v_undef(), false;
    }
    if ok && array_species_method(id) && this.k == VK_OBJ && v.k == VK_OBJ && es.objs[this.r].cls == OC_ARRAY {
        es.objs[v.r].proto = es.objs[this.r].proto;
    }
    return v, ok;
}
recursive fn native_array_impl(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    let a1 = arg(es, ab, argc, 1);
    if id == 300 {
        var a = array_new(es);
        if construct && nt.k == VK_OBJ && nt.r != f {
            let o, ok = ordinary_create_from(es, nt, P_ARRAY, OC_ARRAY);
            if !ok { return v_undef(), false; }
            a = o;
        }
        if argc == 1 && a0.k == VK_NUM {
            if a0.n < 0.0 || a0.n != floor(a0.n) || a0.n > 4294967295.0 { throw_range(es, "Invalid array length"); return v_undef(), false; }
            if !set_length(es, a, a0) { return v_undef(), false; }
            return v_obj(a), true;
        }
        for i in argc { el_push(es, a, es.stack[ab + i]); }
        return v_obj(a), true;
    }
    if id == 301 { return v_bool(is_array(es, a0) || (a0.k == VK_OBJ && es.objs[a0.r].cls == OC_PROXY && is_array(es, v_obj(es.objs[a0.r].a)))), true; }
    if id == 302 {
        let mapper = a1;
        let this_arg = arg(es, ab, argc, 2);
        if is_nullish(a0) { throw_type(es, "Array.from requires an array-like object"); return v_undef(), false; }
        let im, ok = get(es, a0, key_sym(SYM_ITERATOR));
        if !ok { return v_undef(), false; }
        let out = array_new(es);
        if !is_nullish(im) {
            let it, nx, ok2 = get_iterator(es, a0);
            if !ok2 { return v_undef(), false; }
            var i: i64 = 0;
            loop {
                let v, done, ok3 = iter_step(es, it, nx);
                if !ok3 { return v_undef(), false; }
                if done { break; }
                var x = v;
                if mapper.k != VK_UNDEF {
                    let r, ok4 = call2(es, mapper, this_arg, v, v_int(i));
                    if !ok4 { return v_undef(), false; }
                    x = r;
                }
                el_push(es, out, x);
                i += 1;
            }
            return v_obj(out), true;
        }
        let len, ok5 = len_of(es, a0);
        if !ok5 { return v_undef(), false; }
        for i in len {
            let v, ok6 = get_index(es, a0, i as f64);
            if !ok6 { return v_undef(), false; }
            var x = v;
            if mapper.k != VK_UNDEF {
                let r, ok7 = call2(es, mapper, this_arg, v, v_int(i));
                if !ok7 { return v_undef(), false; }
                x = r;
            }
            el_push(es, out, x);
        }
        return v_obj(out), true;
    }
    if id == 303 {
        let out = array_new(es);
        for i in argc { el_push(es, out, es.stack[ab + i]); }
        return v_obj(out), true;
    }
    // prototype methods
    if is_nullish(this) { throw_type(es, "Array.prototype method called on null or undefined"); return v_undef(), false; }
    let o = this;
    let fast = o.k == VK_OBJ && es.objs[o.r].cls == OC_ARRAY;
    match id {
        310 => {
            if fast && es.objs[o.r].pv.k != 2 {
                for i in argc { el_push(es, o.r, es.stack[ab + i]); }
                return v_int(es.objs[o.r].el_len), true;
            }
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            for i in argc { if !set_index(es, o, (len + i) as f64, es.stack[ab + i]) { return v_undef(), false; } }
            if !set(es, o, A_LENGTH, v_int(len + argc)) { return v_undef(), false; }
            return v_int(len + argc), true;
        },
        311 => {
            if fast {
                let n = es.objs[o.r].el_len;
                if n == 0 { return v_undef(), true; }
                var v = el_get(es, o.r, n - 1);
                if v.k == VK_HOLE {
                    let x, ok = get_index(es, o, (n - 1) as f64);
                    v = x;
                }
                el_truncate(es, o.r, n - 1);
                return v, true;
            }
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if len == 0 { set(es, o, A_LENGTH, v_int(0)); return v_undef(), true; }
            let v, ok2 = get_index(es, o, (len - 1) as f64);
            let k, ok3 = to_key(es, v_int(len - 1));
            delete_prop(es, o.r, k);
            set(es, o, A_LENGTH, v_int(len - 1));
            return v, ok2;
        },
        312 => {
            if fast {
                let n = es.objs[o.r].el_len;
                if n == 0 { return v_undef(), true; }
                if el_compact(es, o.r) && !el_uniform(es, o.r) { el_reserve(es, o.r, n); }
                let s = es.objs[o.r].el_start;
                var v = es.els[s];
                if v.k == VK_HOLE { v = v_undef(); }
                if !el_uniform(es, o.r) {
                    for i in 1..n { es.els[s + i - 1] = es.els[s + i]; }
                }
                el_truncate(es, o.r, n - 1);
                return v, true;
            }
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if len == 0 { return v_undef(), true; }
            let first, ok2 = get_index(es, o, 0.0);
            for i in 1..len {
                let v, ok3 = get_index(es, o, i as f64);
                set_index(es, o, (i - 1) as f64, v);
            }
            let k, ok4 = to_key(es, v_int(len - 1));
            delete_prop(es, o.r, k);
            set(es, o, A_LENGTH, v_int(len - 1));
            return first, true;
        },
        313 => {
            if fast {
                let n = es.objs[o.r].el_len;
                el_reserve(es, o.r, n + argc);
                let s = es.objs[o.r].el_start;
                var i = n - 1;
                while i >= 0 { es.els[s + i + argc] = es.els[s + i]; i -= 1; }
                for j in argc { es.els[s + j] = es.stack[ab + j]; }
                es.objs[o.r].el_len = n + argc;
                return v_int(n + argc), true;
            }
            return v_undef(), true;
        },
        314 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            var start: i64 = 0;
            var end = len;
            if a0.k != VK_UNDEF { let n, ok2 = to_number(es, a0); start = rel_index(n, len); }
            if a1.k != VK_UNDEF { let n, ok2 = to_number(es, a1); end = rel_index(n, len); }
            let out = array_new(es);
            var i = start;
            while i < end {
                if fast {
                    let v = el_get(es, o.r, i);
                    if v.k == VK_HOLE { el_set(es, out, i - start, v_hole()); }
                    else { el_push(es, out, v); }
                } else {
                    let v, ok3 = get_index(es, o, i as f64);
                    if !ok3 { return v_undef(), false; }
                    el_push(es, out, v);
                }
                i += 1;
            }
            return v_obj(out), true;
        },
        315, 345 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            let n0, ok1 = to_number(es, a0);
            if !ok1 { return v_undef(), false; }
            let start = rel_index(n0, len);
            var del: i64 = 0;
            if argc == 0 { del = 0; }
            else if argc == 1 { del = len - start; }
            else {
                let n1, ok2 = to_number(es, a1);
                if !ok2 { return v_undef(), false; }
                var d = to_integer_f(n1);
                if d < 0.0 { d = 0.0; }
                del = min(d, (len - start) as f64) as! i64;
            }
            let items = max(argc - 2, 0);
            if len - del + items > 9007199254740991 { throw_type(es, "Invalid array-like length"); return v_undef(), false; }
            if id == 315 && !fast { return splice_generic(es, o, len, start, del, items, ab); }
            // collect all values
            let vb = es.sp;
            for i in len {
                let v, ok3 = get_index(es, o, i as f64);
                if !ok3 { es.sp = vb; return v_undef(), false; }
                push(es, v);
            }
            let removed = array_new(es);
            for i in start..start + del { el_push(es, removed, es.stack[vb + i]); }
            var target: i64 = o.r;
            if id == 345 { target = array_new(es); }
            if es.objs[target].cls == OC_ARRAY {
                es.objs[target].el_len = 0;
                for i in start { el_push(es, target, es.stack[vb + i]); }
                for j in items { el_push(es, target, es.stack[ab + 2 + j]); }
                for i in start + del..len { el_push(es, target, es.stack[vb + i]); }
            }
            es.sp = vb;
            if id == 345 { return v_obj(target), true; }
            return v_obj(removed), true;
        },
        316 => {
            let out = array_new(es);
            for i in argc + 1 {
                var item = o;
                if i > 0 { item = es.stack[ab + i - 1]; }
                let spread, ok = is_concat_spreadable(es, item);
                if !ok { return v_undef(), false; }
                if spread {
                    let len, ok2 = len_of(es, item);
                    if !ok2 { return v_undef(), false; }
                    let base = es.objs[out].el_len;
                    for j in len {
                        if es.objs[item.r].cls == OC_ARRAY {
                            let v = el_get(es, item.r, j);
                            if v.k == VK_HOLE {
                                let x, ok3 = get_index(es, item, j as f64);
                                if has_own(es, item.r, index_atom(es, j)) || x.k != VK_UNDEF { el_set(es, out, base + j, x); }
                                else { el_set(es, out, base + j, v_hole()); }
                            } else { el_set(es, out, base + j, v); }
                        } else {
                            let v, ok3 = get_index(es, item, j as f64);
                            if !ok3 { return v_undef(), false; }
                            el_set(es, out, base + j, v);
                        }
                    }
                    if es.objs[out].el_len < base + len { el_set(es, out, base + len - 1, v_hole()); }
                } else {
                    el_push(es, out, item);
                }
            }
            return v_obj(out), true;
        },
        317, 341, 347 => {
            if id == 341 && !fast {
                let j, ok = get(es, o, atom(es, "join"));
                if ok && is_callable(es, j) && !(j.k == VK_OBJ && es.objs[j.r].cls == OC_NATIVE && es.objs[j.r].a == 317) {
                    return call0(es, j, o);
                }
            }
            var sep = atom(es, ",");
            let jlen, jok = len_of(es, o);
            if !jok { return v_undef(), false; }
            if id == 317 && a0.k != VK_UNDEF {
                let s, ok = to_string(es, a0);
                if !ok { return v_undef(), false; }
                sep = s;
            }
            if JOIN_DEPTH > 100 { return v_str(A_EMPTY), true; }
            // cycle guard
            if o.k == VK_OBJ && es.host_obj_cache.contains((o.r as i64) + 9000000000000) { return v_str(A_EMPTY), true; }
            if o.k == VK_OBJ { es.host_obj_cache.insert((o.r as i64) + 9000000000000, 1); }
            JOIN_DEPTH += 1;
            let r, ok = join_array(es, o, sep, jlen);
            JOIN_DEPTH -= 1;
            if o.k == VK_OBJ { es.host_obj_cache.remove((o.r as i64) + 9000000000000); }
            return r, ok;
        },
        318 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if fast {
                if el_uniform(es, o.r) { return o, true; }
                el_reserve(es, o.r, len);
                let s = es.objs[o.r].el_start;
                var i = 0;
                var j = len - 1;
                while i < j { let t = es.els[s + i]; es.els[s + i] = es.els[s + j]; es.els[s + j] = t; i += 1; j -= 1; }
                return o, true;
            }
            var i: i64 = 0;
            var j = len - 1;
            while i < j {
                let x, ok1 = get_index(es, o, i as f64);
                let y, ok2 = get_index(es, o, j as f64);
                set_index(es, o, i as f64, y);
                set_index(es, o, j as f64, x);
                i += 1; j -= 1;
            }
            return o, true;
        },
        343 => {
            let len, ok = len_of(es, o);
            let out = array_new(es);
            var i = len - 1;
            while i >= 0 { let v, ok2 = get_index(es, o, i as f64); el_push(es, out, v); i -= 1; }
            return v_obj(out), true;
        },
        319, 320, 321 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if len == 0 { if id == 321 { return v_bool(false), true; } return v_int(-1), true; }
            if id == 320 {
                var i = len - 1;
                if argc > 1 { let n, ok2 = to_number(es, a1); let x = to_integer_f(n); if x < 0.0 { i = ((len as f64) + x) as! i64; } else { i = min(x as! i64, len - 1); } }
                while i >= 0 {
                    if !fast || el_get(es, o.r, i).k != VK_HOLE {
                        let v, ok3 = get_index(es, o, i as f64);
                        if strict_eq(es, v, a0) { return v_int(i), true; }
                    }
                    i -= 1;
                }
                return v_int(-1), true;
            }
            var i: i64 = 0;
            if argc > 1 { let n, ok2 = to_number(es, a1); i = rel_index(n, len); }
            while i < len {
                var v = v_undef();
                if fast {
                    v = el_get(es, o.r, i);
                    if v.k == VK_HOLE {
                        if id == 319 { i += 1; continue; }
                        v = v_undef();
                    }
                } else {
                    let x, ok3 = get_index(es, o, i as f64);
                    if !ok3 { return v_undef(), false; }
                    v = x;
                }
                if id == 321 { if same_value_zero(es, v, a0) { return v_bool(true), true; } }
                else if strict_eq(es, v, a0) { return v_int(i), true; }
                i += 1;
            }
            if id == 321 { return v_bool(false), true; }
            return v_int(-1), true;
        },
        322, 323, 324, 325 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if !is_callable(es, a0) { throw_type(es, "predicate is not a function"); return v_undef(), false; }
            let rev = id == 324 || id == 325;
            for k in len {
                var i = k;
                if rev { i = len - 1 - k; }
                let v, ok2 = get_index(es, o, i as f64);
                if !ok2 { return v_undef(), false; }
                let r, ok3 = call3(es, a0, a1, v, v_int(i), o);
                if !ok3 { return v_undef(), false; }
                if truthy(es, r) {
                    if id == 322 || id == 324 { return v, true; }
                    return v_int(i), true;
                }
            }
            if id == 322 || id == 324 { return v_undef(), true; }
            return v_int(-1), true;
        },
        326, 327, 328, 331, 332 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if !is_callable(es, a0) {
                var b: u8[>..] = [];
                describe_for_error(es, a0, b);
                b.append(" is not a function");
                throw_type(es, b[..]);
                return v_undef(), false;
            }
            var out: i64 = -1;
            if id == 326 { out = array_new(es); }
            if id == 327 { out = array_new(es); el_reserve(es, out, len); }
            for i in len {
                if o.k == VK_OBJ && has_elements(es, o.r) {
                    if i >= es.objs[o.r].el_len { break; }
                    if el_get(es, o.r, i).k == VK_HOLE {
                        let present, okp = has_property(es, o.r, index_atom(es, i));
                        if !present {
                            if id == 327 { el_set(es, out, i, v_hole()); }
                            continue;
                        }
                    }
                }
                let v, ok2 = get_index(es, o, i as f64);
                if !ok2 { return v_undef(), false; }
                let r, ok3 = call3(es, a0, a1, v, v_int(i), o);
                if !ok3 { return v_undef(), false; }
                if id == 326 { if truthy(es, r) { el_push(es, out, v); } }
                else if id == 327 { el_set(es, out, i, r); }
                else if id == 331 { if truthy(es, r) { return v_bool(true), true; } }
                else if id == 332 { if !truthy(es, r) { return v_bool(false), true; } }
            }
            if id == 327 && es.objs[out].el_len < len { set_length(es, out, v_int(len)); }
            if id == 326 || id == 327 { return v_obj(out), true; }
            if id == 331 { return v_bool(false), true; }
            if id == 332 { return v_bool(true), true; }
            return v_undef(), true;
        },
        329, 330 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            if !is_callable(es, a0) { throw_type(es, "reducer is not a function"); return v_undef(), false; }
            let rev = id == 330;
            var k: i64 = 0;
            var acc = v_undef();
            var have = argc > 1;
            if have { acc = a1; }
            while k < len {
                var i = k;
                if rev { i = len - 1 - k; }
                k += 1;
                if o.k == VK_OBJ && has_elements(es, o.r) && el_get(es, o.r, i).k == VK_HOLE { continue; }
                let v, ok2 = get_index(es, o, i as f64);
                if !ok2 { return v_undef(), false; }
                if !have { acc = v; have = true; continue; }
                let base = es.sp;
                push(es, a0); push(es, v_undef()); push(es, acc); push(es, v); push(es, v_int(i)); push(es, o);
                let r, ok3 = call_at(es, base + 2, 4);
                if !ok3 { return v_undef(), false; }
                acc = r;
            }
            if !have { throw_type(es, "Reduce of empty array with no initial value"); return v_undef(), false; }
            return acc, true;
        },
        333, 344 => {
            if a0.k != VK_UNDEF && !is_callable(es, a0) { throw_type(es, "The comparison function must be either a function or undefined"); return v_undef(), false; }
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            let vb = es.sp;
            var holes: i64 = 0;
            for i in len {
                if fast && el_get(es, o.r, i).k == VK_HOLE { holes += 1; continue; }
                let v, ok2 = get_index(es, o, i as f64);
                if !ok2 { es.sp = vb; return v_undef(), false; }
                push(es, v);
            }
            let n = es.sp - vb;
            let tb = es.sp;
            for i in n { push(es, es.stack[vb + i]); }
            if !merge_sort(es, vb, tb, 0, n, a0) { es.sp = vb; return v_undef(), false; }
            var target = o;
            if id == 344 { target = v_obj(array_new(es)); }
            for i in n { if !set_index(es, target, i as f64, es.stack[vb + i]) { es.sp = vb; return v_undef(), false; } }
            for h in holes {
                if id == 344 { set_index(es, target, (n + h) as f64, v_undef()); }
                else if fast { el_set(es, o.r, n + h, v_hole()); }
            }
            es.sp = vb;
            return target, true;
        },
        334, 335 => {
            let out = array_new(es);
            var depth = 1.0;
            if id == 334 && a0.k != VK_UNDEF { let n, ok = to_number(es, a0); depth = to_integer_f(n); }
            if id == 335 {
                if !is_callable(es, a0) { throw_type(es, "flatMap mapper function is not callable"); return v_undef(), false; }
                if !flatten_into(es, out, o, 1.0, a0, a1) { return v_undef(), false; }
            } else {
                if !flatten_into(es, out, o, depth, v_undef(), v_undef()) { return v_undef(), false; }
            }
            return v_obj(out), true;
        },
        336 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            var start: i64 = 0;
            var end = len;
            if argc > 1 { let n, ok2 = to_number(es, a1); start = rel_index(n, len); }
            if argc > 2 && arg(es, ab, argc, 2).k != VK_UNDEF { let n, ok2 = to_number(es, arg(es, ab, argc, 2)); end = rel_index(n, len); }
            if fast && len >= EL_REPEAT_MIN && start == 0 && end == len && es.objs[o.r].el_len == len &&
                es.objs[o.r].extensible && es.objs[o.r].pv.k != 2 {
                el_repeat(es, o.r, len, a0);
                return o, true;
            }
            for i in start..end { if !set_index(es, o, i as f64, a0) { return v_undef(), false; } }
            return o, true;
        },
        337, 338, 339 => {
            let ob, ok = to_object(es, o);
            if !ok { return v_undef(), false; }
            let it = obj_new(es, P_ARRAY_ITER, OC_ITER);
            es.objs[it].a = ITK_ARRAY_VALUES;
            if id == 337 { es.objs[it].a = ITK_ARRAY_KEYS; }
            if id == 339 { es.objs[it].a = ITK_ARRAY_ENTRIES; }
            es.objs[it].b = ob;
            es.objs[it].c = 0;
            return v_obj(it), true;
        },
        340 => {
            let len, ok = len_of(es, o);
            if !ok { return v_undef(), false; }
            let n, ok2 = to_number(es, a0);
            var i = to_integer_f(n);
            if i < 0.0 { i = i + (len as f64); }
            if i < 0.0 || i >= (len as f64) { return v_undef(), true; }
            return get_index(es, o, i);
        },
        342 => {
            let len, ok = len_of(es, o);
            let n0, ok0 = to_number(es, a0);
            let target = rel_index(n0, len);
            let n1, ok1 = to_number(es, a1);
            let start = rel_index(n1, len);
            var end = len;
            let a2 = arg(es, ab, argc, 2);
            if a2.k != VK_UNDEF { let n2, ok2 = to_number(es, a2); end = rel_index(n2, len); }
            let count = min(end - start, len - target);
            let vb = es.sp;
            for i in count { let v, okv = get_index(es, o, (start + i) as f64); push(es, v); }
            for i in max(count, 0) { set_index(es, o, (target + i) as f64, es.stack[vb + i]); }
            es.sp = vb;
            return o, true;
        },
        346 => {
            let len, ok = len_of(es, o);
            let n, ok2 = to_number(es, a0);
            var i = to_integer_f(n);
            if i < 0.0 { i = i + (len as f64); }
            if i < 0.0 || i >= (len as f64) { throw_range(es, "Invalid index"); return v_undef(), false; }
            let out = array_new(es);
            for j in len {
                if j == (i as! i64) { el_push(es, out, a1); }
                else { let v, okv = get_index(es, o, j as f64); el_push(es, out, v); }
            }
            return v_obj(out), true;
        },
        _ => { return v_undef(), true; },
    }
}
