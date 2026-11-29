// The guest walks live JS values and invokes inspection hooks. Postorder
// records let Rust lay out a whole message, including nested collections.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const ops = core.ops;
  const push = p.ArrayPrototypePush;
  const privateCustomInspect = p.Symbol("dd.privateCustomInspect");
  const custom = p.SymbolFor("nodejs.util.inspect.custom");
  function number(n) {
    return p.ObjectIs(n, -0) ? "-0" : p.String(n);
  }
  function atom(v) {
    if (typeof v === "number") return number(v);
    if (typeof v === "bigint") return p.BigIntPrototypeToString(v) + "n";
    return p.String(v);
  }
  function message(e) {
    try {
      return p.String(core.isNativeError(e) ? e.message : e);
    } catch {
      return "unprintable error";
    }
  }
  function ctor(v) {
    for (let obj = v; obj !== null; obj = p.ObjectGetPrototypeOf(obj)) {
      const fn = p.ObjectGetOwnPropertyDescriptor(obj, "constructor")?.value;
      if (typeof fn === "function" && typeof fn.name === "string" && fn.name) return fn.name;
    }
    return null;
  }
  function tagOf(v) {
    try {
      const t = v[p.SymbolToStringTag];
      return typeof t === "string" ? t : "";
    } catch {
      return "";
    }
  }
  function title(name, tag, fallback, size = "") {
    const head = name === null ? "[" + fallback + size + ": null prototype]" : name + size;
    return head + (tag && tag !== (name ?? fallback) ? " [" + tag + "] " : " ");
  }
  function keysOf(v, indexed) {
    return indexed
      ? ops.op_own_non_index_keys(v)
      : p.ArrayPrototypeFilter(p.ReflectOwnKeys(v), (k) =>
          p.ObjectPrototypePropertyIsEnumerable(v, k),
        );
  }
  function functionName(v, kind) {
    const name = typeof v.name === "string" ? v.name : "";
    if (p.StringPrototypeStartsWith(p.FunctionPrototypeToString(v), "class")) {
      const parent = p.ObjectGetPrototypeOf(v)?.name;
      return "[class " + (name || "(anonymous)") + (parent ? " extends " + parent : "") + "]";
    }
    const label =
      kind === "AsyncFunction" || kind === "GeneratorFunction" || kind === "AsyncGeneratorFunction"
        ? kind
        : "Function";
    return "[" + label + (name ? ": " + name : " (anonymous)") + "]";
  }
  function quoted(out, value, limit) {
    const short =
      limit !== null && value.length > limit ? p.StringPrototypeSlice(value, 0, limit) : value;
    push(out, { quote: [short, value.length - short.length] });
  }
  function descriptor(out, ctx, d, depth) {
    if (d?.get || d?.set) push(out, d.get ? (d.set ? "[Getter/Setter]" : "[Getter]") : "[Setter]");
    else visit(out, ctx, d?.value, depth + 1);
  }
  function visit(out, ctx, v, depth) {
    if (typeof v === "string") {
      quoted(out, v, ctx.opts.maxStringLength);
      return;
    }
    if (v === null || (typeof v !== "object" && typeof v !== "function")) {
      push(out, atom(v));
      return;
    }
    if (core.isProxy(v)) {
      const details = ops.op_proxy_details(v);
      if (!details || details[0] === null) push(out, "<Revoked Proxy>");
      else visit(out, ctx, details[0], depth);
      return;
    }
    if (ctx.active.has(v)) {
      if (!ctx.refs.has(v)) ctx.refs.set(v, ctx.refs.size + 1);
      push(out, "[Circular *" + ctx.refs.get(v) + "]");
      return;
    }
    ctx.active.add(v);
    const start = out.length;
    try {
      const internal = v[privateCustomInspect];
      const hook = typeof internal === "function" ? internal : v[custom];
      if (typeof hook === "function") {
        const remaining = ctx.opts.depth === null ? null : ctx.opts.depth - depth;
        const opts = { ...ctx.opts, depth: remaining === null ? null : p.MathMax(0, remaining) };
        const args = hook === internal ? [inspect, opts] : [remaining, opts, inspect];
        const result = p.ReflectApply(hook, v, args);
        if (result !== v) {
          if (typeof result === "string") push(out, result);
          else visit(out, ctx, result, depth);
          return;
        }
      }
      describe(out, ctx, v, depth);
    } catch (e) {
      out.length = start;
      push(out, "[Inspection threw: " + message(e) + "]");
    } finally {
      ctx.active.delete(v);
    }
  }
  function describe(out, ctx, v, depth) {
    const name = ctor(v);
    const tag = tagOf(v);
    const array = p.ArrayIsArray(v);
    const typed = core.isTypedArray(v);
    const map = core.isMap(v);
    const set = core.isSet(v);
    const error = core.isNativeError(v);
    const indexed = array || typed || core.isStringObject(v);
    let base = "",
      open = "{",
      close = "}",
      count = 0;
    if (array || typed) {
      const type = array ? "Array" : p.TypedArrayPrototypeGetSymbolToStringTag(v);
      const n = array ? v.length : p.TypedArrayPrototypeGetLength(v);
      open = (array && name === "Array" && !tag ? "" : title(name, tag, type, "(" + n + ")")) + "[";
      close = "]";
    } else if (map || set) {
      const n = map ? p.MapPrototypeGetSize(v) : p.SetPrototypeGetSize(v);
      open = title(name, tag, map ? "Map" : "Set", "(" + n + ")") + "{";
    } else if (error) {
      let stack;
      try {
        stack = v.stack;
      } catch {
        /* use name and message */
      }
      base =
        typeof stack === "string" && stack
          ? stack
          : "[" + (v.name ?? "Error") + (v.message ? ": " + v.message : "") + "]";
    } else if (typeof v === "function") base = functionName(v, name);
    else if (core.isDate(v))
      base = p.NumberIsNaN(p.DatePrototypeGetTime(v))
        ? "Invalid Date"
        : p.DatePrototypeToISOString(v);
    else if (core.isRegExp(v)) base = p.RegExpPrototypeToString(v);
    else if (core.isBoxedPrimitive(v)) {
      if (core.isStringObject(v))
        base = "[String: " + inspect(p.StringPrototypeValueOf(v), ctx.opts) + "]";
      else {
        const kinds = [
          ["Number", p.NumberPrototypeValueOf],
          ["Boolean", p.BooleanPrototypeValueOf],
          ["BigInt", p.BigIntPrototypeValueOf],
          ["Symbol", p.SymbolPrototypeValueOf],
        ];
        for (let i = 0; i < kinds.length; i++) {
          try {
            base = "[" + kinds[i][0] + ": " + atom(kinds[i][1](v)) + "]";
            break;
          } catch {
            /* try the next internal slot */
          }
        }
      }
    } else if (tag === "WeakMap" || tag === "WeakSet" || tag === "WeakRef") {
      push(out, tag + " { <items unknown> }");
      return;
    } else if (name !== "Object" || tag) open = title(name, tag, "Object") + "{";
    if (ctx.opts.depth !== null && depth > ctx.opts.depth) {
      push(
        out,
        base && (error || keysOf(v, indexed).length === 0)
          ? base
          : "[" + (name ?? (tag || "Object")) + "]",
      );
      return;
    }
    if (array || typed) {
      const n = array ? v.length : p.TypedArrayPrototypeGetLength(v);
      const limit = p.MathMin(n, ctx.opts.maxArrayLength ?? n);
      let holes = 0;
      const flush = () => {
        if (holes) {
          push(out, "<" + holes + " empty item" + (holes === 1 ? ">" : "s>"));
          count++;
          holes = 0;
        }
      };
      for (let i = 0; i < limit; i++) {
        if (array && !p.ObjectHasOwn(v, i)) {
          holes++;
          continue;
        }
        flush();
        if (typed) push(out, atom(v[i]));
        else descriptor(out, ctx, p.ObjectGetOwnPropertyDescriptor(v, i), depth);
        count++;
      }
      flush();
      if (n > limit) {
        push(out, "... " + (n - limit) + " more item" + (n - limit === 1 ? "" : "s"));
        count++;
      }
    } else if (map) {
      p.MapPrototypeForEach(v, (value, key) => {
        visit(out, ctx, key, depth + 1);
        push(out, " => ");
        visit(out, ctx, value, depth + 1);
        push(out, { join: 3 });
        count++;
      });
    } else if (set) {
      p.SetPrototypeForEach(v, (value) => {
        visit(out, ctx, value, depth + 1);
        count++;
      });
    } else if (core.isPromise(v)) {
      const state = ops.op_promise_state(v);
      if (state[0] === 0) push(out, "<pending>");
      else {
        if (state[0] === 2) push(out, "<rejected> ");
        visit(out, ctx, state[1], depth + 1);
        if (state[0] === 2) push(out, { join: 2 });
      }
      count++;
    } else if (core.isAnyArrayBuffer(v)) {
      try {
        const bytes = new p.Uint8Array(v);
        const n = p.TypedArrayPrototypeGetLength(bytes);
        let hex = "";
        for (let i = 0; i < p.MathMin(n, 50); i++)
          hex +=
            (i ? " " : "") + (bytes[i] < 16 ? "0" : "") + p.NumberPrototypeToString(bytes[i], 16);
        if (n > 50) hex += " ... " + (n - 50) + " more byte" + (n === 51 ? "" : "s");
        push(out, "[Uint8Contents]: <" + hex + ">", "byteLength: " + n);
        count += 2;
      } catch {
        push(out, "(detached)");
        count++;
      }
    }
    const keys = keysOf(v, indexed);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i];
      if (error && (k === "stack" || k === "message")) continue;
      push(
        out,
        typeof k === "symbol" ? "[" + p.SymbolPrototypeToString(k) + "]" : { key: k },
        ": ",
      );
      descriptor(out, ctx, p.ObjectGetOwnPropertyDescriptor(v, k), depth);
      push(out, { join: 3 });
      count++;
    }
    if (error)
      for (const k of new p.SafeArrayIterator(["cause", "errors"])) {
        if (p.ObjectHasOwn(v, k) && !p.ArrayPrototypeIncludes(keys, k)) {
          push(out, "[" + k + "]: ");
          descriptor(out, ctx, p.ObjectGetOwnPropertyDescriptor(v, k), depth);
          push(out, { join: 2 });
          count++;
        }
      }
    push(out, {
      group: {
        count,
        open,
        close,
        base,
        width: p.MathMax(0, p.MathMin(p.Number(ctx.opts.breakLength) || 0, 0x1fffffffffffff)),
        reference: ctx.refs.get(v) ?? 0,
      },
    });
  }
  function collect(out, v, options, depth = 0) {
    const opts = {
      depth: options?.depth ?? 4,
      breakLength: options?.breakLength ?? 80,
      maxStringLength: options?.maxStringLength ?? 10000,
      maxArrayLength: options?.maxArrayLength ?? 100,
    };
    visit(out, { opts, refs: new p.SafeMap(), active: new p.SafeSet() }, v, depth);
  }
  function inspect(v, opts) {
    const out = [];
    collect(out, v, opts);
    return ops.op_console_inspect(out);
  }
  // Run JS conversions in argument order, before sending the inspection
  // records to Rust. A custom hook may observe or mutate the next argument.
  function argsDoc(args, prefix = "", suffix = "") {
    if (args.length === 1 && typeof args[0] === "string") return prefix + args[0] + suffix;
    const out = [prefix];
    let i = 0;
    if (typeof args[0] === "string") {
      const fmt = args[i++];
      let from = 0;
      for (let j = 0; args.length > 1 && j + 1 < fmt.length; j++) {
        if (fmt[j] !== "%") continue;
        const spec = fmt[j + 1];
        if (spec !== "%" && (i >= args.length || !p.StringPrototypeIncludes("sdifjoOc", spec)))
          continue;
        push(out, p.StringPrototypeSlice(fmt, from, j));
        from = j + 2;
        j++;
        if (spec === "%") {
          push(out, "%");
          continue;
        }
        const v = args[i++];
        if (spec === "o" || spec === "O") collect(out, v);
        else if (spec === "s") {
          if (v !== null && (typeof v === "object" || typeof v === "function"))
            collect(out, v, { depth: 1 });
          else push(out, atom(v));
        } else if (spec === "j") {
          try {
            const json = p.JSONStringify(v);
            if (json === undefined) {
              i--;
              push(out, "%j");
            } else push(out, json);
          } catch (e) {
            if (!p.StringPrototypeIncludes(message(e), "circular")) throw e;
            push(out, "[Circular]");
          }
        } else if (spec !== "c") {
          if (typeof v === "bigint" && spec !== "f") push(out, atom(v));
          else if (typeof v === "symbol" || (spec !== "f" && typeof v === "object" && v !== null))
            push(out, "NaN");
          else
            push(
              out,
              number(
                spec === "f"
                  ? p.NumberParseFloat(v)
                  : spec === "i"
                    ? p.NumberParseInt(v)
                    : p.MathFloor(p.Number(v)),
              ),
            );
        }
      }
      push(out, p.StringPrototypeSlice(fmt, from));
    }
    for (; i < args.length; i++) {
      if (i) push(out, " ");
      if (typeof args[i] === "string") push(out, args[i]);
      else collect(out, args[i]);
    }
    push(out, suffix);
    return out;
  }
  function table(data, properties) {
    const rows = [],
      columns = [],
      limit = 1000;
    let omitted = 0,
      hasValues = false;
    const isMap = core.isMap(data),
      isSet = core.isSet(data);
    const column = (k) => {
      if (!p.ArrayPrototypeIncludes(columns, k)) push(columns, k);
    };
    const cell = (v) => {
      const tokens = [];
      collect(tokens, v, { depth: 1 }, 1);
      return tokens;
    };
    function row(index, v, mapKey) {
      const fields = { __proto__: null };
      if (isMap) {
        column("Key");
        fields.Key = cell(mapKey);
      }
      if (v !== null && typeof v === "object" && !core.isNativeError(v)) {
        const keys = p.ArrayIsArray(properties) ? properties : tableKeys(v)[0];
        for (let i = 0; i < keys.length; i++) {
          const k = keys[i];
          if (typeof k === "symbol") continue;
          column(k);
          if (p.ObjectHasOwn(v, k)) fields[k] = cell(v[k]);
        }
      } else {
        hasValues = true;
        fields.Values = cell(v);
      }
      fields["(index)"] = index;
      push(rows, fields);
    }
    function tableKeys(v) {
      if (!p.ArrayIsArray(v) && !core.isTypedArray(v)) {
        const keys = keysOf(v, false);
        return [p.ArrayPrototypeSlice(keys, 0, limit), p.MathMax(0, keys.length - limit)];
      }
      const keys = [];
      for (let i = 0; i < p.MathMin(v.length, limit); i++)
        if (p.ObjectHasOwn(v, i)) push(keys, p.String(i));
      return [p.ArrayPrototypeConcat(keys, keysOf(v, true)), p.MathMax(0, v.length - limit)];
    }
    if (isMap) {
      let i = 0;
      p.MapPrototypeForEach(data, (v, k) => row(p.String(i++), v, k));
    } else if (isSet) {
      let i = 0;
      p.SetPrototypeForEach(data, (v) => row(p.String(i++), v));
    } else {
      const listed = tableKeys(data);
      const keys = listed[0];
      omitted = listed[1];
      for (let i = 0; i < keys.length; i++)
        if (typeof keys[i] === "string") row(keys[i], data[keys[i]]);
    }
    if (hasValues) push(columns, "Values");
    const keys = p.ArrayPrototypeConcat(["(index)"], columns);
    const headers = p.ArrayPrototypeConcat(
      [isSet || isMap ? "(iteration index)" : "(index)"],
      columns,
    );
    return {
      headers,
      cells: p.ArrayPrototypeMap(rows, (r) => p.ArrayPrototypeMap(keys, (k) => r[k] ?? "")),
      omitted,
    };
  }
  function createConsole(write, now, writeTable) {
    let indent = "";
    const counts = new p.SafeMap(),
      timers = new p.SafeMap();
    const print = (level, args, before, after) =>
      write(level, argsDoc(args, before, after), indent);
    const method =
      (level) =>
      (...args) =>
        print(level, args);
    function group(...label) {
      if (label.length) print(1, label);
      indent += "  ";
    }
    function timer(label, args, end) {
      const key = `${label}`;
      if (!timers.has(key)) {
        print(2, ["Timer '" + key + "' does not exist"]);
        return;
      }
      const ms = now() - timers.get(key);
      if (end) timers.delete(key);
      const elapsed =
        ms >= 1000
          ? p.NumberPrototypeToFixed(ms / 1000, 3) + "s"
          : p.NumberPrototypeToFixed(ms, 3) + "ms";
      print(1, args, key + ": " + elapsed + (args.length ? " " : ""));
    }
    function trace(...args) {
      const holder = {};
      p.ErrorCaptureStackTrace(holder, trace);
      const stack = holder.stack ?? "";
      const i = p.StringPrototypeIndexOf(stack, "\n");
      print(
        3,
        args,
        args.length ? "Trace: " : "Trace",
        i < 0 ? "" : p.StringPrototypeSlice(stack, i),
      );
    }
    const console = {
      log: method(1),
      info: method(1),
      warn: method(2),
      error: method(3),
      debug: method(0),
      dirxml: method(1),
      trace,
      dir(value, options) {
        const out = [];
        collect(out, value, options);
        write(1, out, indent);
      },
      assert(condition, ...args) {
        if (!condition)
          print(
            3,
            args,
            args.length
              ? typeof args[0] === "string"
                ? "Assertion failed: "
                : "Assertion failed "
              : "Assertion failed",
          );
      },
      group,
      groupCollapsed: group,
      groupEnd() {
        indent = p.StringPrototypeSlice(indent, 2);
      },
      table(data, props) {
        if (data !== null && typeof data === "object") writeTable(table(data, props), indent);
        else print(1, [data]);
      },
      count(label = "default") {
        const key = `${label}`;
        const n = (counts.get(key) ?? 0) + 1;
        counts.set(key, n);
        print(1, [key + ": " + n]);
      },
      countReset(label = "default") {
        const key = `${label}`;
        if (counts.has(key)) counts.set(key, 0);
        else print(2, ["Count for '" + key + "' does not exist"]);
      },
      time(label = "default") {
        const key = `${label}`;
        if (timers.has(key)) print(2, ["Timer '" + key + "' already exists"]);
        else timers.set(key, now());
      },
      timeLog(label = "default", ...args) {
        timer(label, args, false);
      },
      timeEnd(label = "default") {
        timer(label, [], true);
      },
      clear() {},
      profile() {},
      profileEnd() {},
      timeStamp() {},
    };
    p.ObjectDefineProperty(console, p.SymbolToStringTag, {
      __proto__: null,
      value: "console",
      configurable: true,
    });
    return console;
  }
  function inspectFields({ object, keys, evaluate }) {
    const fields = p.ObjectCreate(null);
    p.ObjectDefineProperty(fields, "constructor", { __proto__: null, value: object.constructor });
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i];
      let d;
      if (!evaluate)
        for (let obj = object; obj !== null && !d; obj = p.ObjectGetPrototypeOf(obj))
          d = p.ObjectGetOwnPropertyDescriptor(obj, key);
      p.ObjectDefineProperty(
        fields,
        key,
        d ?? { __proto__: null, value: object[key], enumerable: true },
      );
    }
    return fields;
  }
  return { createConsole, privateCustomInspect, inspectFields };
})();
