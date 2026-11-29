// Utilities shared by the Promise-facing sides of Web Streams.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const then = p.PromisePrototypeThen,
    resolved = p.PromiseResolve;
  const noop = () => {};
  function handled(promise) {
    then(promise, undefined, noop);
    return promise;
  }
  function deferred(internal = false) {
    let resolve, reject;
    const promise = new p.Promise((yes, no) => {
      resolve = yes;
      reject = no;
    });
    if (internal) handled(promise);
    return { __proto__: null, promise, resolve, reject };
  }
  function callback(obj, name) {
    const fn = obj?.[name];
    if (fn === undefined) return noop;
    if (typeof fn !== "function") throw new p.TypeError(name + " must be a function");
    return (...args) => p.ReflectApply(fn, obj, args);
  }
  function promiseCall(fn, ...args) {
    try {
      return resolved(p.ReflectApply(fn, undefined, args));
    } catch (e) {
      return p.PromiseReject(e);
    }
  }
  const one = () => 1;
  function strategy(input, fallback, bytes = false) {
    const hwm = input?.highWaterMark;
    const size = input?.size;
    const high = hwm === undefined ? fallback : +hwm;
    if (size !== undefined && (typeof size !== "function" || bytes))
      throw new (bytes ? p.RangeError : p.TypeError)("Invalid size algorithm");
    if (high < 0 || p.NumberIsNaN(high)) throw new p.RangeError("Invalid highWaterMark");
    return { high, size: size ?? one, customSize: size !== undefined };
  }
  function chunkSize(fn, chunk) {
    const n = +fn(chunk);
    if (!p.NumberIsFinite(n) || n < 0) throw new p.RangeError("Invalid chunk size");
    return n;
  }
  class Queue {
    #items = [];
    #head = 0;
    get length() {
      return this.#items.length - this.#head;
    }
    get first() {
      return this.#items[this.#head];
    }
    push(value) {
      p.ArrayPrototypePush(this.#items, value);
    }
    shift() {
      if (!this.length) return undefined;
      const value = this.#items[this.#head];
      this.#items[this.#head] = undefined;
      this.#head += 1;
      if (this.#head === this.#items.length) {
        this.#head = 0;
        this.#items = [];
      } else if (this.#head >= 1024 && this.#head >= this.length) {
        this.#items = p.ArrayPrototypeSlice(this.#items, this.#head);
        this.#head = 0;
      }
      return value;
    }
  }
  function state(table, receiver) {
    const s = p.WeakMapPrototypeGet(table, receiver);
    if (!s) throw new p.TypeError("Illegal invocation");
    return s;
  }
  function install(ctor, host = false) {
    idl.configureInterface(ctor);
    if (host)
      p.ObjectDefineProperty(ctor.prototype, core.hostObjectBrand, {
        __proto__: null,
        value: ctor.name,
      });
  }
  const initStrategy = idl.createDictionaryConverter("QueuingStrategyInit", [
    { key: "highWaterMark", required: true, converter: idl.converters["unrestricted double"] },
  ]);
  const byteSize = {
    size(chunk) {
      return chunk.byteLength;
    },
  }.size;
  const countSize = {
    size() {
      return 1;
    },
  }.size;
  class ByteLengthQueuingStrategy {
    #high;
    constructor(init) {
      this.#high = initStrategy(init).highWaterMark;
    }
    get highWaterMark() {
      return this.#high;
    }
    get size() {
      void this.#high;
      return byteSize;
    }
  }
  class CountQueuingStrategy {
    #high;
    constructor(init) {
      this.#high = initStrategy(init).highWaterMark;
    }
    get highWaterMark() {
      return this.#high;
    }
    get size() {
      void this.#high;
      return countSize;
    }
  }
  install(ByteLengthQueuingStrategy);
  install(CountQueuingStrategy);
  return {
    then,
    resolved,
    noop,
    handled,
    deferred,
    callback,
    promiseCall,
    strategy,
    chunkSize,
    Queue,
    state,
    install,
    ByteLengthQueuingStrategy,
    CountQueuingStrategy,
  };
})();
