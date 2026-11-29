// Workers expose EventTarget without a DOM node tree. Listener callbacks and
// their event objects stay in the same GC heap as the worker.
return (() => {
  const { core, primordials: p, dd } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const c = idl.converters;
  const state = p.Symbol("event state");
  const listeners = p.Symbol("event listeners");
  const attributes = p.Symbol("event attributes");
  const eventInit = idl.createDictionaryConverter(
    "EventInit",
    p.ArrayPrototypeMap(["bubbles", "cancelable", "composed"], (key) => ({
      key,
      converter: c.boolean,
      defaultValue: false,
    })),
  );
  function required(count, minimum, name) {
    idl.requiredArguments(count, minimum, name);
  }
  function dictionary(value) {
    if (value == null) return { __proto__: null };
    if (idl.type(value) !== "Object")
      throw new p.TypeError("Expected an event initialization dictionary");
    return value;
  }
  class Event {
    constructor(type, init = undefined) {
      required(arguments.length, 1, "Event");
      type = c.DOMString(type);
      const flags = eventInit(init);
      this[idl.brand] = idl.brand;
      this[state] = {
        __proto__: null,
        type,
        bubbles: flags.bubbles,
        cancelable: flags.cancelable,
        composed: flags.composed,
        target: null,
        current: null,
        stopped: false,
        immediate: false,
        canceled: false,
        passive: false,
        trusted: false,
        time: dd.frozenPerfNow?.() ?? 0,
      };
    }
    get type() {
      return this[state].type;
    }
    get bubbles() {
      return this[state].bubbles;
    }
    get cancelable() {
      return this[state].cancelable;
    }
    get composed() {
      return this[state].composed;
    }
    get target() {
      return this[state].target;
    }
    get srcElement() {
      return this[state].target;
    }
    get currentTarget() {
      return this[state].current;
    }
    get eventPhase() {
      return this[state].current === null ? 0 : 2;
    }
    get isTrusted() {
      return this[state].trusted;
    }
    get timeStamp() {
      return this[state].time;
    }
    get initialized() {
      return true;
    }
    get defaultPrevented() {
      return this[state].canceled;
    }
    get cancelBubble() {
      return this[state].stopped;
    }
    set cancelBubble(flag) {
      if (flag) this[state].stopped = true;
    }
    get returnValue() {
      return !this[state].canceled;
    }
    set returnValue(flag) {
      if (!flag) cancel(this[state]);
    }
    preventDefault() {
      cancel(this[state]);
    }
    stopPropagation() {
      this[state].stopped = true;
    }
    stopImmediatePropagation() {
      this[state].immediate = this[state].stopped = true;
    }
    composedPath() {
      const target = this[state].current;
      return target === null ? [] : [target];
    }
    initEvent(type, bubbles = false, cancelable = false) {
      required(arguments.length, 1, "Event.initEvent");
      type = c.DOMString(type);
      const e = this[state];
      if (e.current !== null) return;
      e.type = type;
      e.target = null;
      e.trusted = e.canceled = e.stopped = e.immediate = false;
      e.bubbles = !!bubbles;
      e.cancelable = !!cancelable;
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(Event.prototype, this),
          keys: [
            "type",
            "bubbles",
            "cancelable",
            "composed",
            "defaultPrevented",
            "eventPhase",
            "target",
            "currentTarget",
            "isTrusted",
            "timeStamp",
          ],
        }),
        options,
      );
    }
  }
  function cancel(e) {
    if (e.cancelable && !e.passive) e.canceled = true;
  }
  idl.configureInterface(Event);
  const phases = ["NONE", "CAPTURING_PHASE", "AT_TARGET", "BUBBLING_PHASE"];
  for (let i = 0; i < phases.length; i++) {
    const descriptor = { __proto__: null, value: i, enumerable: true };
    p.ObjectDefineProperty(Event, phases[i], descriptor);
    p.ObjectDefineProperty(Event.prototype, phases[i], descriptor);
  }
  function listenerCount(target, type) {
    return target[listeners]?.[type]?.length ?? 0;
  }
  function drop(list, record) {
    const i = p.ArrayPrototypeIndexOf(list, record);
    if (i < 0) return;
    p.ArrayPrototypeSplice(list, i, 1);
    record.removed = true;
    if (record.signal) record.signal[record.remove](record.abort);
  }
  function invoke(target, event, list, capture) {
    const e = event[state];
    // Each of the two AT_TARGET phases takes its own snapshot. Removals
    // during callbacks apply immediately, including abort and once.
    const records = p.ArrayPrototypeSlice(list);
    for (let i = 0; i < records.length && !e.immediate; i++) {
      const r = records[i];
      if (r.removed || r.capture !== capture) continue;
      if (r.once) drop(list, r);
      e.passive = r.passive;
      try {
        if (typeof r.callback === "function") p.ReflectApply(r.callback, target, [event]);
        else p.ReflectApply(r.callback.handleEvent, r.callback, [event]);
      } catch (error) {
        core.reportUnhandledException(error);
      } finally {
        e.passive = false;
      }
    }
  }
  class EventTarget {
    constructor() {
      this[idl.brand] = idl.brand;
      this[listeners] = null;
    }
    addEventListener(type, callback, options = undefined) {
      idl.assertBranded(this, EventTarget.prototype);
      required(arguments.length, 2, "EventTarget.addEventListener");
      type = c.DOMString(type);
      if (callback != null && idl.type(callback) !== "Object")
        throw new p.TypeError("Expected an event listener");
      const opts =
        idl.type(options) === "Object" ? options : { __proto__: null, capture: !!options };
      const capture = !!opts.capture;
      const once = !!opts.once;
      const passive = !!opts.passive;
      const raw = opts.signal;
      const signal = raw === undefined ? null : c.AbortSignal(raw);
      if (callback == null || signal?.aborted) return;
      const map = (this[listeners] ??= { __proto__: null });
      const list = (map[type] ??= []);
      if (p.ArrayPrototypeSome(list, (r) => r.callback === callback && r.capture === capture))
        return;
      const record = { __proto__: null, callback, once, capture, passive, signal, removed: false };
      if (signal) {
        const api = core.loadExtScript("ext:web/abort.js");
        record.remove = api.remove;
        record.abort = () => drop(list, record);
        signal[api.add](record.abort);
      }
      p.ArrayPrototypePush(list, record);
    }
    removeEventListener(type, callback, options = undefined) {
      idl.assertBranded(this, EventTarget.prototype);
      required(arguments.length, 2, "EventTarget.removeEventListener");
      type = c.DOMString(type);
      if (callback != null && idl.type(callback) !== "Object")
        throw new p.TypeError("Expected an event listener");
      const capture = idl.type(options) === "Object" ? !!options.capture : !!options;
      const list = this[listeners]?.[type];
      if (!list) return;
      const record = p.ArrayPrototypeFind(
        list,
        (r) => r.callback === callback && r.capture === capture,
      );
      if (record) drop(list, record);
    }
    dispatchEvent(event) {
      idl.assertBranded(this, EventTarget.prototype);
      required(arguments.length, 1, "EventTarget.dispatchEvent");
      idl.assertBranded(event, Event.prototype);
      const e = event[state];
      if (e.current !== null)
        throw new DOMException("Event is already being dispatched", "InvalidStateError");
      e.target = e.current = this;
      try {
        const list = this[listeners]?.[e.type];
        if (list && !e.stopped) {
          invoke(this, event, list, true);
          if (!e.stopped) invoke(this, event, list, false);
        }
      } finally {
        e.current = null;
        e.stopped = e.immediate = false;
      }
      return !e.canceled;
    }
    getParent() {
      return null;
    }
    [privateCustomInspect](inspect, options) {
      return this.constructor.name + " " + inspect({}, options);
    }
  }
  idl.configureInterface(EventTarget);
  function defineEventHandler(proto, name) {
    const handler = p.Symbol("on" + name);
    p.ObjectDefineProperty(proto, "on" + name, {
      __proto__: null,
      configurable: true,
      enumerable: true,
      get() {
        return this[handler]?.callback ?? null;
      },
      set(callback) {
        const old = this[handler];
        if (idl.type(callback) !== "Object") {
          if (old) {
            this.removeEventListener(name, old.listener);
            this[handler] = null;
          }
        } else if (old) old.callback = callback;
        else {
          const cell = {
            callback,
            listener: (event) => {
              if (
                typeof cell.callback === "function" &&
                p.ReflectApply(cell.callback, this, [event]) === false
              )
                cancel(event[state]);
            },
          };
          this[handler] = cell;
          this.addEventListener(name, cell.listener);
        }
      },
    });
  }
  function eventClass(name, fields) {
    const convert = idl.createDictionaryConverter(name + "Init", fields);
    const Type = {
      [name]: class extends Event {
        constructor(type, options = undefined) {
          required(arguments.length, 1, name);
          super(type, options);
          this[attributes] = convert(options);
        }
      },
    }[name];
    for (let i = 0; i < fields.length; i++) {
      const key = fields[i].key;
      p.ObjectDefineProperty(Type.prototype, key, {
        __proto__: null,
        configurable: true,
        enumerable: true,
        get() {
          idl.assertBranded(this, Type.prototype);
          return this[attributes][key];
        },
      });
    }
    idl.configureInterface(Type);
    return Type;
  }
  const field = (key, converter, defaultValue) => ({ key, converter, defaultValue });
  const CustomEvent = eventClass("CustomEvent", [field("detail", c.any, null)]);
  const CloseEvent = eventClass("CloseEvent", [
    field("code", c["unsigned short"], 0),
    field("reason", c.USVString, ""),
    field("wasClean", c.boolean, false),
  ]);
  const ErrorEvent = eventClass("ErrorEvent", [
    field("message", c.DOMString, ""),
    field("filename", c.USVString, ""),
    field("lineno", c["unsigned long"], 0),
    field("colno", c["unsigned long"], 0),
    field("error", c.any, null),
  ]);
  const ProgressEvent = eventClass("ProgressEvent", [
    field("lengthComputable", c.boolean, false),
    field("loaded", c.double, 0),
    field("total", c.double, 0),
  ]);
  const PromiseRejectionEvent = eventClass("PromiseRejectionEvent", [
    { key: "promise", converter: c.object, required: true },
    field("reason", c.any, undefined),
  ]);
  class MessageEvent extends Event {
    constructor(type, options = undefined) {
      required(arguments.length, 1, "MessageEvent");
      super(type, options);
      options = dictionary(options);
      this.data = options.data === undefined ? null : options.data;
      this.origin = options.origin === undefined ? "" : c.USVString(options.origin);
      this.lastEventId = options.lastEventId === undefined ? "" : c.DOMString(options.lastEventId);
      const source = options.source ?? null;
      if (
        source !== null &&
        (idl.type(source) !== "Object" || p.ObjectGetPrototypeOf(source) === p.ObjectPrototype)
      ) {
        throw new p.TypeError("MessageEvent source must be an instance of MessagePort");
      }
      this.source = source;
      if (options.ports !== undefined) {
        if (
          idl.type(options.ports) !== "Object" ||
          typeof options.ports[p.SymbolIterator] !== "function"
        )
          throw new p.TypeError("MessageEvent ports must be iterable");
        for (const port of options.ports)
          throw new p.TypeError("Expected a MessagePort, received " + typeof port);
      }
      this.ports = p.ObjectFreeze([]);
    }
  }
  idl.configureInterface(MessageEvent);
  function reportError(error) {
    required(arguments.length, 1, "reportError");
    if (this != null && this !== p.globalThis) throw new p.TypeError("Illegal invocation");
    core.reportUnhandledException(error);
  }
  return {
    Event,
    EventTarget,
    CloseEvent,
    ErrorEvent,
    CustomEvent,
    MessageEvent,
    ProgressEvent,
    PromiseRejectionEvent,
    defineEventHandler,
    listenerCount,
    reportError,
    setIsTrusted(event, flag) {
      event[state].trusted = flag;
    },
  };
})();
