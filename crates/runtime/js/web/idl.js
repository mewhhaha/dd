// Web IDL admission happens in the guest: getters, iterators, conversion
// hooks and callback exceptions must run as ordinary worker JavaScript.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const { ObjectGetPrototypeOf, ObjectPrototypeIsPrototypeOf } = p;
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const converters = { __proto__: null };
  const brand = p.Symbol("web interface");
  const AsyncSequence = p.Symbol("async sequence");
  const kinds = {
    __proto__: null,
    undefined: "Undefined",
    boolean: "Boolean",
    number: "Number",
    string: "String",
    symbol: "Symbol",
    bigint: "BigInt",
    object: "Object",
    function: "Object",
  };
  const type = (v) => (v === null ? "Null" : kinds[typeof v]);
  function makeException(ctor, message, prefix, context, code) {
    const error = new ctor((prefix ? prefix + ": " : "") + (context || "Value") + " " + message);
    if (code !== undefined) error.code = code;
    return error;
  }
  function requiredArguments(count, n, prefix, names) {
    if (count >= n) return;
    let message =
      (prefix ? prefix + ": " : "") +
      n +
      " argument" +
      (n === 1 ? "" : "s") +
      " required, but only " +
      count +
      " present";
    if (names) {
      const quoted = p.ArrayPrototypeMap(names, (name) => '"' + name + '"');
      message =
        "The " +
        p.ArrayPrototypeJoin(quoted, " and ") +
        (n === 1 ? " argument must be specified" : " arguments must be specified");
    }
    const error = new p.TypeError(message);
    error.code = "ERR_MISSING_ARGS";
    throw error;
  }
  function illegalConstructor() {
    const err = new p.TypeError("Illegal constructor");
    err.code = "ERR_ILLEGAL_CONSTRUCTOR";
    throw err;
  }
  function branded(value, proto) {
    if (value === null || (typeof value !== "object" && typeof value !== "function")) return false;
    // Continue the same prototype walk from the first observed parent, so a
    // Proxy's getPrototypeOf hook still runs once per link.
    const parent = ObjectGetPrototypeOf(value);
    if (parent !== proto && (parent === null || !ObjectPrototypeIsPrototypeOf(proto, parent))) {
      return false;
    }
    const key = brand;
    return value[key] === key;
  }
  function assertBranded(self, proto, name) {
    if (!branded(self, proto)) {
      const err = new p.TypeError(
        name ? 'Value of "this" must be of type ' + name : "Illegal invocation",
      );
      err.code = "ERR_INVALID_THIS";
      throw err;
    }
  }
  function createBranded(ctor) {
    const value = p.ObjectCreate(ctor.prototype);
    value[brand] = brand;
    return value;
  }
  function createInterfaceConverter(name, proto, isBranded = undefined) {
    return (value, prefix, context) => {
      if (!(isBranded ? isBranded(value) : branded(value, proto)))
        throw makeException(p.TypeError, "is not of type " + name, prefix, context);
      return value;
    };
  }
  function configureInterface(ctor) {
    const objects = [ctor, ctor.prototype];
    for (let i = 0; i < objects.length; i++) {
      const obj = objects[i];
      const descriptors = p.ObjectGetOwnPropertyDescriptors(obj);
      const keys = p.ObjectKeys(descriptors);
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i];
        const desc = descriptors[key];
        if (
          key !== "constructor" &&
          desc.configurable &&
          (desc.get || typeof desc.value === "function")
        )
          p.ObjectDefineProperty(obj, key, { __proto__: null, enumerable: true });
      }
    }
    p.ObjectDefineProperty(ctor.prototype, p.SymbolToStringTag, {
      __proto__: null,
      configurable: true,
      value: ctor.name,
    });
  }
  const c = converters;
  c.any = (value) => value;
  c.boolean = (value) => !!value;
  c.DOMString = (v, prefix, context, opts) => {
    if (typeof v === "symbol") throw new p.TypeError("Cannot convert a Symbol value to a string");
    return v === null && opts?.treatNullAsEmptyString ? "" : p.String(v);
  };
  c.USVString = (v, prefix, context, opts) =>
    p.StringPrototypeToWellFormed(c.DOMString(v, prefix, context, opts));
  c.ByteString = (v, prefix, context, opts) => {
    const s = c.DOMString(v, prefix, context, opts);
    if (p.RegExpPrototypeTest(/[^\x00-\xff]/, s))
      throw makeException(p.TypeError, "is not a valid ByteString", prefix, context);
    return s;
  };
  c.object = (v, prefix, context) => {
    if (type(v) !== "Object") throw makeException(p.TypeError, "is not an object", prefix, context);
    return v;
  };
  c.Function = c.VoidFunction = (v, prefix, context) => {
    if (typeof v !== "function")
      throw makeException(p.TypeError, "is not a function", prefix, context);
    return v;
  };
  function integer(bits, signed) {
    const extent = 2 ** bits;
    const low = signed ? (bits === 64 ? -p.NumberMAX_SAFE_INTEGER : -extent / 2) : 0;
    const high = bits === 64 ? p.NumberMAX_SAFE_INTEGER : (signed ? extent / 2 : extent) - 1;
    return (v, prefix, context, options) => {
      let x = +v;
      if (options?.enforceRange) {
        x = p.MathTrunc(x);
        if (!p.NumberIsFinite(x) || x < low || x > high)
          throw makeException(p.TypeError, "is outside the accepted range", prefix, context);
      } else if (options?.clamp) {
        if (p.NumberIsNaN(x)) return 0;
        x = p.MathMin(high, p.MathMax(low, x));
        const floor = p.MathFloor(x);
        x = x - floor < 0.5 || (x - floor === 0.5 && floor % 2 === 0) ? floor : floor + 1;
      } else {
        if (!p.NumberIsFinite(x)) return 0;
        x = p.MathTrunc(x);
        if (x < low || x > high) {
          if (bits === 64)
            x = p.Number((signed ? p.BigIntAsIntN : p.BigIntAsUintN)(64, p.BigInt(x)));
          else {
            x = ((x % extent) + extent) % extent;
            if (signed && x > high) x -= extent;
          }
        }
      }
      return x || 0;
    };
  }
  for (const entry of [
    ["byte", 8, true],
    ["octet", 8, false],
    ["short", 16, true],
    ["unsigned short", 16, false],
    ["long", 32, true],
    ["unsigned long", 32, false],
    ["long long", 64, true],
    ["unsigned long long", 64, false],
  ]) {
    c[entry[0]] = integer(entry[1], entry[2]);
  }
  c["unrestricted float"] = (v) => p.MathFround(+v);
  c["unrestricted double"] = (v) => +v;
  for (const key of ["float", "double"]) {
    const convert = c["unrestricted " + key];
    c[key] = (v, prefix, context) => {
      const n = convert(v);
      if (!p.NumberIsFinite(n))
        throw makeException(p.TypeError, "is not a finite floating-point value", prefix, context);
      return n;
    };
  }
  c.DOMTimeStamp = c["unsigned long long"];
  c.DOMHighResTimeStamp = c.double;
  function viewBuffer(v) {
    return core.isDataView(v) ? p.DataViewPrototypeGetBuffer(v) : p.TypedArrayPrototypeGetBuffer(v);
  }
  function buffer(type) {
    return (v, prefix, context, opts) => {
      const view = p.ArrayBufferIsView(v);
      let valid;
      switch (type) {
        case "BufferSource":
          valid = view || core.isAnyArrayBuffer(v);
          break;
        case "ArrayBuffer":
          valid = core.isAnyArrayBuffer(v);
          break;
        case "ArrayBufferView":
          valid = view;
          break;
        case "DataView":
          valid = core.isDataView(v);
          break;
        default:
          valid = view && p.TypedArrayPrototypeGetSymbolToStringTag(v) === type;
      }
      if (!valid || (!opts?.allowShared && core.isSharedArrayBuffer(view ? viewBuffer(v) : v)))
        throw makeException(
          p.TypeError,
          "is not a valid " + type,
          prefix,
          context,
          "ERR_INVALID_ARG_TYPE",
        );
      return v;
    };
  }
  for (const key of [
    "BufferSource",
    "ArrayBuffer",
    "ArrayBufferView",
    "DataView",
    "Int8Array",
    "Uint8Array",
    "Uint8ClampedArray",
    "Int16Array",
    "Uint16Array",
    "Int32Array",
    "Uint32Array",
    "Float32Array",
    "Float64Array",
    "BigInt64Array",
    "BigUint64Array",
  ])
    c[key] = buffer(key);
  function createNullableConverter(convert) {
    return (v, prefix, context, opts) => (v == null ? null : convert(v, prefix, context, opts));
  }
  function createEnumConverter(name, values) {
    const allowed = new p.SafeSet(values);
    return (v, prefix) => {
      const text = c.DOMString(v);
      if (!allowed.has(text)) {
        const error = new p.TypeError(
          (prefix ? prefix + ": " : "") +
            "The provided value '" +
            text +
            "' is not a valid enum value of type " +
            name,
        );
        error.code = "ERR_INVALID_ARG_VALUE";
        throw error;
      }
      return text;
    };
  }
  function createDictionaryConverter(name, ...groups) {
    const fields = [];
    for (let i = 0; i < groups.length; i++)
      for (let j = 0; j < groups[i].length; j++) p.ArrayPrototypePush(fields, groups[i][j]);
    p.ArrayPrototypeSort(fields, (a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return (v, prefix, context, opts) => {
      if (v != null && type(v) !== "Object")
        throw makeException(
          p.TypeError,
          "cannot be converted to " + name,
          prefix,
          context,
          "ERR_INVALID_ARG_TYPE",
        );
      const dict = { __proto__: null };
      for (let i = 0; i < fields.length; i++) {
        const f = fields[i];
        let value = v == null ? undefined : v[f.key];
        if (value === undefined) {
          if (f.required)
            throw makeException(
              p.TypeError,
              "requires member '" + f.key + "'",
              prefix,
              context,
              "ERR_INVALID_ARG_TYPE",
            );
          if (!p.ObjectHasOwn(f, "defaultValue")) continue;
          value = f.defaultValue;
        }
        dict[f.key] = f.converter(value, prefix, "'" + f.key + "' of '" + name + "'", opts);
      }
      return dict;
    };
  }
  function method(v, key) {
    const fn = v[key];
    if (fn == null) return undefined;
    if (typeof fn !== "function") throw new p.TypeError(p.String(key) + " is not a function");
    return fn;
  }
  function createSequenceConverter(convert) {
    return (v, prefix, context, opts) => {
      if (type(v) !== "Object")
        throw makeException(p.TypeError, "must be iterable", prefix, context);
      const iterMethod = method(v, p.SymbolIterator);
      if (!iterMethod) throw makeException(p.TypeError, "must be iterable", prefix, context);
      const iter = p.ReflectApply(iterMethod, v, []);
      const next = iter.next;
      const result = [];
      for (;;) {
        const step = p.ReflectApply(next, iter, []);
        if (type(step) !== "Object") throw new p.TypeError("Iterator result must be an object");
        if (step.done) return result;
        try {
          p.ArrayPrototypePush(result, convert(step.value, prefix, context, opts));
        } catch (error) {
          try {
            iter.return?.();
          } catch {}
          throw error;
        }
      }
    };
  }
  function isAsyncSequence(v) {
    return (
      type(v) === "Object" &&
      (method(v, p.SymbolAsyncIterator) !== undefined || method(v, p.SymbolIterator) !== undefined)
    );
  }
  function createAsyncSequenceConverter(convert) {
    return (v, prefix, context, opts) => {
      c.object(v, prefix, context);
      const async = method(v, p.SymbolAsyncIterator);
      const open = async ?? method(v, p.SymbolIterator);
      if (!open) throw makeException(p.TypeError, "must be iterable", prefix, context);
      return {
        value: v,
        [AsyncSequence]: AsyncSequence,
        open() {
          const iter = p.ReflectApply(open, v, []);
          c.object(iter, prefix, context);
          const next = iter.next;
          return {
            async next() {
              const result = async
                ? await p.ReflectApply(next, iter, [])
                : p.ReflectApply(next, iter, []);
              c.object(result, prefix, context);
              const done = !!result.done;
              const value = async ? (done ? undefined : result.value) : await result.value;
              return { done, value: done ? undefined : convert(value, prefix, context, opts) };
            },
            async return(reason) {
              const close = method(iter, "return");
              if (close) {
                const result = async
                  ? await p.ReflectApply(close, iter, [reason])
                  : p.ReflectApply(close, iter, [reason]);
                c.object(result, prefix, context);
                if (!async) await result.value;
              }
              return { done: true, value: undefined };
            },
            [p.SymbolAsyncIterator]() {
              return this;
            },
          };
        },
        [p.SymbolAsyncIterator]() {
          return this.open();
        },
      };
    };
  }
  for (const key of [
    "ByteString",
    "USVString",
    "DOMString",
    "object",
    "double",
    "unrestricted double",
  ])
    c["sequence<" + key + ">"] = createSequenceConverter(c[key]);
  for (const key of ["ByteString", "USVString"]) {
    c["sequence<sequence<" + key + ">>"] = createSequenceConverter(c["sequence<" + key + ">"]);
    c["record<" + key + ", " + key + ">"] = (obj, prefix, context, opts) => {
      c.object(obj, prefix, context);
      const record = { __proto__: null };
      const keys = p.ReflectOwnKeys(obj);
      for (let i = 0; i < keys.length; i++) {
        const k = keys[i];
        if (p.ObjectGetOwnPropertyDescriptor(obj, k)?.enumerable)
          record[c[key](k, prefix, context, opts)] = c[key](obj[k], prefix, context, opts);
      }
      return record;
    };
  }
  for (const key of ["unsigned short", "unsigned long", "unrestricted double", "USVString"])
    c[key + "?"] = createNullableConverter(c[key]);
  c["Promise<undefined>"] = (v) => p.PromisePrototypeThen(p.PromiseResolve(v), () => undefined);
  function invokeCallbackFunction(fn, args, self, convert, prefix, returnsPromise) {
    try {
      return convert(p.ReflectApply(fn, self, args), prefix, "return value");
    } catch (error) {
      if (returnsPromise) return p.PromiseReject(error);
      throw error;
    }
  }
  function mixinPairIterable(name, ctor, list, key, value, checkBrand = undefined) {
    const cursor = p.Symbol(name + " cursor");
    const proto = p.ObjectCreate(p.ObjectGetPrototypeOf(p.ArrayIteratorPrototype));
    const label = name + " Iterator";
    function project(pair, kind) {
      return kind === 0 ? pair[key] : kind === 1 ? pair[value] : [pair[key], pair[value]];
    }
    p.ObjectDefineProperties(
      proto,
      p.ObjectGetOwnPropertyDescriptors({
        next() {
          const c = this?.[cursor];
          if (!c) {
            const err = new p.TypeError('Value of "this" must be of type ' + name + "Iterator");
            err.code = "ERR_INVALID_THIS";
            throw err;
          }
          const pairs = c.self[list];
          if (c.index >= pairs.length) return { done: true, value: undefined };
          return { done: false, value: project(pairs[c.index++], c.kind) };
        },
        [privateCustomInspect](inspect, opts) {
          const c = this?.[cursor];
          if (!c) return label + " {}";
          const items = p.ArrayPrototypeMap(p.ArrayPrototypeSlice(c.self[list], c.index), (pair) =>
            inspect(project(pair, c.kind), opts),
          );
          const line = label + " { " + p.ArrayPrototypeJoin(items, ", ") + " }";
          return items.length && line.length > opts?.breakLength
            ? label + " {\n  " + p.ArrayPrototypeJoin(items, ",\n  ") + " }"
            : line;
        },
      }),
    );
    p.ObjectDefineProperty(proto, p.SymbolToStringTag, {
      __proto__: null,
      configurable: true,
      value: label,
    });
    function iterator(self, kind) {
      if (checkBrand) checkBrand(self);
      else assertBranded(self, ctor.prototype, name);
      const iter = p.ObjectCreate(proto);
      p.ObjectDefineProperty(iter, cursor, { __proto__: null, value: { self, kind, index: 0 } });
      return iter;
    }
    const methods = {
      entries() {
        return iterator(this, 2);
      },
      keys() {
        return iterator(this, 0);
      },
      values() {
        return iterator(this, 1);
      },
      forEach(fn, self = undefined) {
        if (checkBrand) checkBrand(this);
        else assertBranded(this, ctor.prototype, name);
        if (typeof fn !== "function")
          throw makeException(
            p.TypeError,
            "is not a function",
            name + ".forEach",
            "callback",
            "ERR_INVALID_ARG_TYPE",
          );
        for (let i = 0; ; i++) {
          const pairs = this[list];
          if (i >= pairs.length) break;
          p.ReflectApply(fn, self, [pairs[i][value], pairs[i][key], this]);
        }
      },
    };
    p.ObjectDefineProperties(ctor.prototype, p.ObjectGetOwnPropertyDescriptors(methods));
    p.ObjectDefineProperty(ctor.prototype, p.SymbolIterator, {
      __proto__: null,
      configurable: true,
      writable: true,
      value: methods.entries,
    });
  }
  return {
    converters,
    type,
    brand,
    assertBranded,
    createBranded,
    illegalConstructor,
    configureInterface,
    requiredArguments,
    makeException,
    createNullableConverter,
    createEnumConverter,
    createInterfaceConverter,
    createDictionaryConverter,
    createSequenceConverter,
    AsyncSequence,
    isAsyncSequence,
    createAsyncSequenceConverter,
    invokeCallbackFunction,
    mixinPairIterable,
  };
})();
