// The kernel's graph serializer owns cycles, shared backing stores, and
// registered platform objects. A single fixed buffer can be copied directly.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const resizable = p.ObjectGetOwnPropertyDescriptor(p.ArrayBuffer.prototype, "resizable")?.get;
  const detached = p.ObjectGetOwnPropertyDescriptor(p.ArrayBuffer.prototype, "detached")?.get;
  const transferBuffer = p.ArrayBuffer.prototype.transfer;

  function collectTransferList(options) {
    if (options === undefined || options === null) return null;
    if (typeof options !== "object" && typeof options !== "function") {
      throw new p.TypeError("structuredClone options must be an object");
    }
    const raw = options.transfer;
    if (raw === undefined) return null;
    if (raw === null || (typeof raw !== "object" && typeof raw !== "function")) {
      throw new p.TypeError("structuredClone transfer list must be iterable");
    }
    const iterMethod = raw[p.SymbolIterator];
    if (typeof iterMethod !== "function") {
      throw new p.TypeError("structuredClone transfer list must be iterable");
    }
    const iterator = p.ReflectApply(iterMethod, raw, []);
    if (iterator === null || (typeof iterator !== "object" && typeof iterator !== "function")) {
      throw new p.TypeError("structuredClone transfer iterator must be an object");
    }
    const list = [];
    const seen = new p.SafeSet();
    while (true) {
      const step = iterator.next();
      if (step.done) break;
      const item = step.value;
      if (seen.has(item)) {
        throw new DOMException("Duplicate transferable object in transfer list", "DataCloneError");
      }
      seen.add(item);
      if (!core.isArrayBuffer(item)) {
        throw new DOMException("Value in transfer list is not transferable", "DataCloneError");
      }
      if (detached && p.ReflectApply(detached, item, [])) {
        throw new DOMException("Cannot transfer a detached ArrayBuffer", "DataCloneError");
      }
      p.ArrayPrototypePush(list, item);
    }
    return list.length > 0 ? list : null;
  }

  function structuredClone(value, options = undefined) {
    if (!arguments.length) throw new p.TypeError("structuredClone requires a value");
    const transfer = collectTransferList(options);
    let result;
    try {
      if (
        transfer === null
        && core.isArrayBuffer(value)
        && !(resizable && p.ReflectApply(resizable, value, []))
        && !(detached && p.ReflectApply(detached, value, []))
      ) {
        const copy = new p.Uint8Array(p.ArrayBufferPrototypeGetByteLength(value));
        p.TypedArrayPrototypeSet(copy, new p.Uint8Array(value));
        return p.TypedArrayPrototypeGetBuffer(copy);
      }
      result = core.structuredClone(value);
    } catch (error) {
      if (p.ObjectPrototypeIsPrototypeOf(p.TypeErrorPrototype, error)) {
        throw new DOMException(error.message, "DataCloneError");
      }
      throw error;
    }
    if (transfer !== null) {
      for (let i = 0; i < transfer.length; i++) {
        try {
          p.ReflectApply(transferBuffer, transfer[i], []);
        } catch (error) {
          if (p.ObjectPrototypeIsPrototypeOf(p.TypeErrorPrototype, error)) {
            throw new DOMException(error.message, "DataCloneError");
          }
          throw error;
        }
      }
    }
    return result;
  }
  return { structuredClone };
})();
