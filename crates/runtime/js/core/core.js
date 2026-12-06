// The runtime's `core` object: the op functions plus the helpers the web
// bindings and dd's request machinery use. Runs
// once while the bootstrap snapshot is built, as the body of a function
// whose parameter `ops` holds every op function by name, and returns the
// bootstrap object every later runtime script receives as `__bootstrap`.
// Nothing here is global: worker code reaches no op.
"use strict";

const { primordials } = globalThis.__bootstrap;
delete globalThis.__bootstrap;
const {
  Error,
  MapPrototypeGet,
  MapPrototypeHas,
  MapPrototypeSet,
  PromiseReject,
  SafeMap,
  SymbolFor,
} = primordials;

const {
  op_decode,
  op_deserialize,
  op_encode,
  op_get_async_context,
  op_is_any_array_buffer,
  op_is_array_buffer,
  op_is_boxed_primitive,
  op_is_data_view,
  op_is_date,
  op_is_map,
  op_is_native_error,
  op_is_promise,
  op_is_proxy,
  op_is_reg_exp,
  op_is_set,
  op_is_shared_array_buffer,
  op_is_string_object,
  op_is_typed_array,
  op_load_ext_script,
  op_print,
  op_queue_microtask,
  op_serialize,
  op_set_async_context,
  op_structured_clone,
  op_timer_sleep,
} = ops;

// The web layer schedules tee and pipe chunk steps through
// primordials.queueMicrotask. V8's global queueMicrotask does not exist while
// the snapshot is built (and worker code may replace it later), so it goes
// through the op.
primordials.setQueueMicrotask((callback) => op_queue_microtask(callback));

const extScripts = new SafeMap();

/** Runs a web layer script once and returns what it exports. */
function loadExtScript(specifier) {
  if (MapPrototypeHas(extScripts, specifier)) {
    return MapPrototypeGet(extScripts, specifier);
  }
  const exports = op_load_ext_script(specifier, bootstrap);
  MapPrototypeSet(extScripts, specifier, exports);
  return exports;
}

/** Returns already-loaded exports for `specifier`, or `undefined` without loading it. */
function getLoadedExtScript(specifier) {
  return MapPrototypeGet(extScripts, specifier);
}

const hostObjectBrand = SymbolFor("dd.hostObject");
const cloneableSerializers = new SafeMap();
const resourceInstances = new primordials.SafeWeakMap();
const cloneableDeserializers = { __proto__: null };

function serializerFor(object) {
  return primordials.WeakMapPrototypeGet(resourceInstances, object)?.serialize;
}

function registerCloneableResource(name, prototype, serialize, deserialize, clone) {
  if (cloneableDeserializers[name]) {
    throw new Error(`${name} is already registered`);
  }
  primordials.ObjectDefineProperty(prototype, hostObjectBrand, { __proto__: null, value: name });
  MapPrototypeSet(cloneableSerializers, prototype, { serialize, clone });
  cloneableDeserializers[name] = deserialize;
}

// A stored key or blob can be the first use of WebCrypto or FileAPI in a fresh isolate.
const portableDeserializers = primordials.ObjectCreate(cloneableDeserializers);
portableDeserializers.CryptoKey = (record) => {
  loadExtScript("ext:web/crypto.js");
  return cloneableDeserializers.CryptoKey(record);
};
portableDeserializers.Blob = (record) => {
  loadExtScript("ext:web/blob.js");
  return cloneableDeserializers.Blob(record);
};
portableDeserializers.File = (record) => {
  loadExtScript("ext:web/blob.js");
  return cloneableDeserializers.File(record);
};

let nextTimerId = 1;

/** Runs `callback` once, after `timeout` milliseconds. */
function createSystemTimer(callback, timeout) {
  const id = nextTimerId++;
  (async () => {
    if (await op_timer_sleep(id, timeout)) {
      callback();
    }
  })();
}

const core = {
  ops,
  loadExtScript,
  getLoadedExtScript,
  hostObjectBrand,
  registerCloneableResource,
  markCloneableResource(object, prototype) {
    primordials.WeakMapPrototypeSet(resourceInstances, object, MapPrototypeGet(cloneableSerializers, prototype));
  },
  encode: (text) => op_encode(text),
  decode: (buffer) => op_decode(buffer),
  // The runtime lists no host objects and transfers no buffers when it
  // serializes; `forStorage` words the errors for values bound for storage.
  serialize: (value, options) =>
    op_serialize(value, undefined, undefined, options?.forStorage ?? false, undefined, serializerFor),
  deserialize: (buffer, options) =>
    op_deserialize(buffer, undefined, undefined, portableDeserializers, options?.forStorage ?? false),
  structuredClone(value) {
    const local = [];
    const deserializers = primordials.ObjectCreate(cloneableDeserializers);
    deserializers.LocalResource = ({ index }) => {
      const { object, clone } = local[index];
      return primordials.ReflectApply(clone, object, []);
    };
    return op_structured_clone(value, deserializers, (object) => {
      const resource = primordials.WeakMapPrototypeGet(resourceInstances, object);
      if (!resource?.clone) return resource?.serialize;
      return () => {
        const index = local.length;
        primordials.ArrayPrototypePush(local, { object, clone: resource.clone });
        return { __proto__: null, type: "LocalResource", index };
      };
    });
  },
  isAnyArrayBuffer: (value) => op_is_any_array_buffer(value),
  isArrayBuffer: (value) => op_is_array_buffer(value),
  isBoxedPrimitive: (value) => op_is_boxed_primitive(value),
  isDataView: (value) => op_is_data_view(value),
  isDate: (value) => op_is_date(value),
  isMap: (value) => op_is_map(value),
  isNativeError: (value) => op_is_native_error(value),
  isPromise: (value) => op_is_promise(value),
  isProxy: (value) => op_is_proxy(value),
  isRegExp: (value) => op_is_reg_exp(value),
  isSet: (value) => op_is_set(value),
  isSharedArrayBuffer: (value) => op_is_shared_array_buffer(value),
  isStringObject: (value) => op_is_string_object(value),
  isTypedArray: (value) => op_is_typed_array(value),
  asyncContextAccessor: primordials.ObjectHasOwn(ops, "__asyncContextAccessor")
    ? ops.__asyncContextAccessor : null,
  getAsyncContext: () => op_get_async_context(),
  setAsyncContext: (context) => op_set_async_context(context),
  createSystemTimer,
  // An exception nothing handled ends the event loop, as an unhandled
  // rejection does.
  reportUnhandledException: (error) => {
    PromiseReject(error);
  },
  print: (message, isErr = false) => op_print(message, isErr),
};

// `dd` holds the state dd's own runtime scripts share, and is what the host
// keeps as the runtime's internals.
const bootstrap = { core, primordials, dd: {} };
return bootstrap;
