// Only the timeout uses a host timer. Reasons, dependents and abort steps
// belong to the guest so that closures can survive an isolate suspension.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const E = core.loadExtScript("ext:web/events.js");
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const { inspectFields, privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const add = p.Symbol("add abort step"),
    remove = p.Symbol("remove abort step");
  const signalAbort = p.Symbol("abort signal"),
    key = p.Symbol("signal constructor");
  const slot = p.Symbol("abort state");
  const cleanup = new p.SafeFinalizationRegistry((edge) => {
    const source = p.WeakRefPrototypeDeref(edge.source);
    if (source) p.SetPrototypeDelete(source[slot].dependents, edge.child);
  });
  const dispatch = p.uncurryThis(E.EventTarget.prototype.dispatchEvent);
  const each = (set) => new p.SafeSetIterator(set);
  function reasonOf(reason) {
    return reason === undefined
      ? new DOMException("The signal has been aborted", "AbortError")
      : reason;
  }
  function retain(signal) {
    const s = signal[slot];
    if (!s.sources) return;
    const live =
      s.reason === undefined &&
      (E.listenerCount(signal, "abort") > 0 || (s.steps && p.SetPrototypeGetSize(s.steps) > 0));
    for (const ref of each(s.sources)) {
      const parent = p.WeakRefPrototypeDeref(ref);
      if (!parent) continue;
      if (live) p.SetPrototypeAdd((parent[slot].active ??= new p.SafeSet()), signal);
      else if (parent[slot].active) p.SetPrototypeDelete(parent[slot].active, signal);
    }
  }
  function deliver(signal) {
    const s = signal[slot];
    const steps = s.steps;
    s.steps = null;
    if (steps) for (const fn of each(steps)) fn();
    if (E.listenerCount(signal, "abort")) {
      const event = new E.Event("abort");
      E.setIsTrusted(event, true);
      dispatch(signal, event);
    }
    retain(signal);
    s.active = s.sources = null;
  }
  class AbortSignal extends E.EventTarget {
    constructor(token = undefined) {
      if (token !== key) idl.illegalConstructor();
      super();
      this[slot] = {
        __proto__: null,
        reason: undefined,
        steps: null,
        dependents: null,
        sources: null,
        active: null,
      };
    }
    static any(signals) {
      idl.requiredArguments(arguments.length, 1, "AbortSignal.any");
      return createDependentAbortSignal(signals, "AbortSignal.any");
    }
    static abort(reason = undefined) {
      const signal = newSignal();
      signal[slot].reason = reasonOf(reason);
      return signal;
    }
    static timeout(milliseconds) {
      idl.requiredArguments(arguments.length, 1, "AbortSignal.timeout");
      const delay = idl.converters["unsigned long long"](
        milliseconds,
        "AbortSignal.timeout",
        "delay",
        { enforceRange: true },
      );
      const signal = newSignal();
      core.createSystemTimer(
        () =>
          signal[signalAbort](
            new DOMException("The operation was aborted due to timeout", "TimeoutError"),
          ),
        delay,
      );
      return signal;
    }
    get aborted() {
      return this[slot].reason !== undefined;
    }
    get reason() {
      return this[slot].reason;
    }
    throwIfAborted() {
      const reason = this[slot].reason;
      if (reason !== undefined) throw reason;
    }
    [add](fn) {
      const s = this[slot];
      if (s.reason === undefined) {
        p.SetPrototypeAdd((s.steps ??= new p.SafeSet()), fn);
        retain(this);
      }
    }
    [remove](fn) {
      if (this[slot].steps) p.SetPrototypeDelete(this[slot].steps, fn);
      retain(this);
    }
    [signalAbort](reason) {
      const s = this[slot];
      if (s.reason !== undefined) return;
      reason = s.reason = reasonOf(reason);
      const children = [];
      if (s.dependents) {
        for (const ref of each(s.dependents)) {
          const child = p.WeakRefPrototypeDeref(ref);
          if (child && child[slot].reason === undefined) {
            child[slot].reason = reason;
            p.ArrayPrototypePush(children, child);
          }
        }
      }
      deliver(this);
      for (let i = 0; i < children.length; i++) deliver(children[i]);
    }
    addEventListener(type, callback, options = undefined) {
      p.FunctionPrototypeApply(super.addEventListener, this, arguments);
      retain(this);
    }
    removeEventListener(type, callback, options = undefined) {
      p.FunctionPrototypeApply(super.removeEventListener, this, arguments);
      retain(this);
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(AbortSignal.prototype, this),
          keys: ["aborted", "reason", "onabort"],
        }),
        options,
      );
    }
  }
  E.defineEventHandler(AbortSignal.prototype, "abort");
  class AbortController {
    #signal = newSignal();
    constructor() {
      this[idl.brand] = idl.brand;
    }
    get signal() {
      return this.#signal;
    }
    abort(reason = undefined) {
      this.#signal[signalAbort](reason);
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(AbortController.prototype, this),
          keys: ["signal"],
        }),
        options,
      );
    }
  }
  idl.configureInterface(AbortSignal);
  idl.configureInterface(AbortController);
  idl.converters.AbortSignal = idl.createInterfaceConverter("AbortSignal", AbortSignal.prototype);
  const sequence = idl.createSequenceConverter(idl.converters.AbortSignal);
  function newSignal() {
    return new AbortSignal(key);
  }
  function createDependentAbortSignal(input, prefix) {
    const list = sequence(input, prefix, "signals");
    const child = newSignal();
    const sources = new p.SafeSet();
    for (let i = 0; i < list.length; i++) {
      const source = list[i];
      const s = source[slot];
      if (s.reason !== undefined) {
        child[slot].reason = s.reason;
        return child;
      }
      if (s.sources === null) p.SetPrototypeAdd(sources, source);
      else
        for (const ref of each(s.sources)) {
          const root = p.WeakRefPrototypeDeref(ref);
          if (root) p.SetPrototypeAdd(sources, root);
        }
    }
    child[slot].sources = new p.SafeSet();
    const childRef = new p.SafeWeakRef(child);
    for (const source of each(sources)) {
      const ref = new p.SafeWeakRef(source);
      p.SetPrototypeAdd((source[slot].dependents ??= new p.SafeSet()), childRef);
      p.SetPrototypeAdd(child[slot].sources, ref);
      cleanup.register(child, { source: ref, child: childRef });
    }
    return child;
  }
  return {
    AbortController,
    AbortSignal,
    AbortSignalPrototype: AbortSignal.prototype,
    add,
    remove,
    signalAbort,
    createDependentAbortSignal,
    newSignal,
  };
})();
