// Legacy numeric codes are part of the Web IDL interface even for names
// which the platform no longer throws.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const legacy = [
    ["INDEX_SIZE", "IndexSize"],
    ["DOMSTRING_SIZE"],
    ["HIERARCHY_REQUEST", "HierarchyRequest"],
    ["WRONG_DOCUMENT", "WrongDocument"],
    ["INVALID_CHARACTER", "InvalidCharacter"],
    ["NO_DATA_ALLOWED"],
    ["NO_MODIFICATION_ALLOWED", "NoModificationAllowed"],
    ["NOT_FOUND", "NotFound"],
    ["NOT_SUPPORTED", "NotSupported"],
    ["INUSE_ATTRIBUTE", "InUseAttribute"],
    ["INVALID_STATE", "InvalidState"],
    ["SYNTAX", "Syntax"],
    ["INVALID_MODIFICATION", "InvalidModification"],
    ["NAMESPACE", "Namespace"],
    ["INVALID_ACCESS", "InvalidAccess"],
    ["VALIDATION"],
    ["TYPE_MISMATCH", "TypeMismatch"],
    ["SECURITY", "Security"],
    ["NETWORK", "Network"],
    ["ABORT", "Abort"],
    ["URL_MISMATCH", "URLMismatch"],
    ["QUOTA_EXCEEDED", "QuotaExceeded"],
    ["TIMEOUT", "Timeout"],
    ["INVALID_NODE_TYPE", "InvalidNodeType"],
    ["DATA_CLONE", "DataClone"],
  ];
  const codes = { __proto__: null };
  const slot = p.Symbol("DOM exception");
  class DOMException extends p.Error {
    constructor(message = "", name = "Error") {
      message = idl.converters.DOMString(message);
      super();
      if (name !== null && typeof name === "object") {
        const options = name;
        name = idl.converters.DOMString(options.name);
        if (p.ReflectHas(options, "cause"))
          p.ObjectDefineProperty(this, "cause", {
            __proto__: null,
            configurable: true,
            writable: true,
            value: options.cause,
          });
      } else name = idl.converters.DOMString(name);
      this[slot] = { name, message };
      this[idl.brand] = idl.brand;
      core.markCloneableResource(this, DOMException.prototype);
    }
    get message() {
      idl.assertBranded(this, DOMException.prototype);
      return this[slot].message;
    }
    get name() {
      idl.assertBranded(this, DOMException.prototype);
      return this[slot].name;
    }
    get code() {
      idl.assertBranded(this, DOMException.prototype);
      return codes[this[slot].name] ?? 0;
    }
    [privateCustomInspect]() {
      return this.stack ?? this[slot].name + ": " + this[slot].message;
    }
  }
  idl.configureInterface(DOMException);
  function describe() {
    return {
      type: "DOMException",
      name: this[slot].name,
      message: this[slot].message,
      stack: this.stack,
    };
  }
  for (let i = 0; i < legacy.length; i++) {
    const item = legacy[i];
    const key = item[0] + "_ERR";
    const desc = { __proto__: null, enumerable: true, value: i + 1 };
    p.ObjectDefineProperty(DOMException, key, desc);
    p.ObjectDefineProperty(DOMException.prototype, key, desc);
    if (item.length === 2) codes[item[1] + "Error"] = i + 1;
  }
  core.registerCloneableResource("DOMException", DOMException.prototype, describe, (record) => {
    const error = new DOMException(record.message, record.name);
    if (record.stack !== undefined)
      p.ObjectDefineProperty(error, "stack", {
        __proto__: null,
        configurable: true,
        writable: true,
        value: record.stack,
      });
    return error;
  });
  return { DOMException };
})();
