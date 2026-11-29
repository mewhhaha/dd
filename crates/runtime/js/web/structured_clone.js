// The kernel's graph serializer owns cycles, shared backing stores, and
// registered platform objects. A single fixed buffer can be copied directly.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const resizable = p.ObjectGetOwnPropertyDescriptor(p.ArrayBuffer.prototype, "resizable")?.get;
  function structuredClone(value) {
    if (!arguments.length) throw new p.TypeError("structuredClone requires a value");
    try {
      if (core.isArrayBuffer(value) && !(resizable && p.ReflectApply(resizable, value, []))) {
        const copy = new p.Uint8Array(p.ArrayBufferPrototypeGetByteLength(value));
        p.TypedArrayPrototypeSet(copy, new p.Uint8Array(value));
        return p.TypedArrayPrototypeGetBuffer(copy);
      }
      return core.structuredClone(value);
    } catch (error) {
      if (p.ObjectPrototypeIsPrototypeOf(p.TypeErrorPrototype, error)) {
        throw new DOMException(error.message, "DataCloneError");
      }
      throw error;
    }
  }
  return { structuredClone };
})();
