// Rust canonicalizes the pattern and input. ECMAScript RegExp instances live
// in the guest so their execution and lifetime follow the worker's limits.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const { op_urlpattern_parse, op_urlpattern_process_match_input } = core.ops;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const keys = [
    "protocol",
    "username",
    "password",
    "hostname",
    "port",
    "pathname",
    "search",
    "hash",
  ];
  const usv = idl.converters.USVString;
  const asInit = idl.createDictionaryConverter(
    "URLPatternInit",
    p.ArrayPrototypeMap(p.ArrayPrototypeConcat(keys, ["baseURL"]), (key) => ({
      key,
      converter: usv,
    })),
  );
  const asOptions = idl.createDictionaryConverter("URLPatternOptions", [
    { key: "ignoreCase", converter: idl.converters.boolean, defaultValue: false },
  ]);

  function asInput(input) {
    return typeof input === "object" || typeof input === "function" ? asInit(input) : usv(input);
  }

  class URLPattern {
    #pattern;
    #matchers;

    constructor(input, baseOrOptions = undefined, options = undefined) {
      let base;
      input = input === undefined ? {} : asInput(input);
      if (typeof baseOrOptions === "string") {
        base = usv(baseOrOptions);
      } else {
        options = baseOrOptions;
      }
      options = asOptions(options);
      this.#pattern = op_urlpattern_parse(input, base, options);
      this.#matchers = p.ArrayPrototypeMap(keys, (key) => {
        try {
          return new p.SafeRegExp(this.#pattern[key].regexpString, options.ignoreCase ? "ui" : "u");
        } catch (error) {
          throw new p.TypeError("Invalid URLPattern " + key + ": " + error.message);
        }
      });
      this[idl.brand] = idl.brand;
    }

    get protocol() {
      return this.#pattern.protocol.patternString;
    }
    get username() {
      return this.#pattern.username.patternString;
    }
    get password() {
      return this.#pattern.password.patternString;
    }
    get hostname() {
      return this.#pattern.hostname.patternString;
    }
    get port() {
      return this.#pattern.port.patternString;
    }
    get pathname() {
      return this.#pattern.pathname.patternString;
    }
    get search() {
      return this.#pattern.search.patternString;
    }
    get hash() {
      return this.#pattern.hash.patternString;
    }
    get hasRegExpGroups() {
      return this.#pattern.hasRegexpGroups;
    }

    #match(input, base, full) {
      input = asInput(input);
      if (base !== undefined) base = usv(base);
      const values = op_urlpattern_process_match_input(input, base);
      if (values === null) return full ? null : false;
      const result = full ? { inputs: base === undefined ? [input] : [input, base] } : null;
      for (let i = 0; i < keys.length; ++i) {
        const key = keys[i];
        const match = p.RegExpPrototypeExec(this.#matchers[i], values[key]);
        if (match === null) return full ? null : false;
        if (full) {
          const names = this.#pattern[key].groupNameList;
          const groups = {};
          for (let j = 0; j < names.length; ++j) {
            p.ObjectDefineProperty(groups, names[j], {
              __proto__: null,
              value: match[j + 1],
              enumerable: true,
              configurable: true,
              writable: true,
            });
          }
          p.ObjectDefineProperty(result, key, {
            __proto__: null,
            value: { input: values[key], groups },
            enumerable: true,
            configurable: true,
            writable: true,
          });
        }
      }
      return full ? result : true;
    }

    test(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URLPattern.test");
      return this.#match(input, base, false);
    }
    exec(input, base = undefined) {
      idl.requiredArguments(arguments.length, 1, "URLPattern.exec");
      return this.#match(input, base, true);
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          keys: p.ArrayPrototypeConcat(keys, ["hasRegExpGroups"]),
          evaluate: p.ObjectPrototypeIsPrototypeOf(URLPattern.prototype, this),
        }),
        options,
      );
    }
  }

  idl.configureInterface(URLPattern);
  return { URLPattern };
})();
