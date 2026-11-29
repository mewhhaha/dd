// Immutable guest views reference byte ranges in the isolate's Rust blob store.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const ops = core.ops;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { URL } = core.loadExtScript("ext:web/url.js");
  const { inspectFields, privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const c = idl.converters;
  const registry = new p.SafeFinalizationRegistry((id) => ops.op_blob_remove_part(id));
  const data = new p.SafeWeakMap();
  const fileName = p.Symbol("file name");
  const modified = p.Symbol("last modified");
  const prepared = p.Symbol("converted blob parts");
  const dictionaries = [
    {
      key: "endings",
      converter: idl.createEnumConverter("EndingType", ["transparent", "native"]),
      defaultValue: "transparent",
    },
    { key: "type", converter: c.DOMString, defaultValue: "" },
  ];
  const blobOptions = idl.createDictionaryConverter("BlobPropertyBag", dictionaries);
  const fileOptions = idl.createDictionaryConverter("FilePropertyBag", dictionaries, [
    { key: "lastModified", converter: c["long long"] },
  ]);
  const convertParts = idl.createSequenceConverter((part) => {
    if (p.ObjectPrototypeIsPrototypeOf(Blob.prototype, part)) return c.Blob(part);
    if (core.isAnyArrayBuffer(part)) return c.ArrayBuffer(part);
    if (p.ArrayBufferIsView(part)) return c.ArrayBufferView(part);
    return c.USVString(part);
  });
  function asBytes(value) {
    if (core.isArrayBuffer(value)) return new p.Uint8Array(value);
    const view = core.isDataView(value);
    return new p.Uint8Array(
      view ? p.DataViewPrototypeGetBuffer(value) : p.TypedArrayPrototypeGetBuffer(value),
      view ? p.DataViewPrototypeGetByteOffset(value) : p.TypedArrayPrototypeGetByteOffset(value),
      view ? p.DataViewPrototypeGetByteLength(value) : p.TypedArrayPrototypeGetByteLength(value),
    );
  }
  function contents(parts, options) {
    const ids = [];
    const temporary = [];
    try {
      for (let i = 0; i < parts.length; i++) {
        const value = parts[i];
        let ref = data.get(value);
        if (!ref) {
          const bytes =
            typeof value === "string"
              ? core.encode(
                  options.endings === "native"
                    ? p.StringPrototypeReplace(value, /\r\n?/g, "\n")
                    : value,
                )
              : asBytes(value);
          ref = ops.op_blob_create_part(bytes);
          p.ArrayPrototypePush(temporary, ref.id);
        }
        p.ArrayPrototypePush(ids, ref.id);
      }
      return ops.op_blob_compose(ids);
    } finally {
      for (let i = 0; i < temporary.length; i++) ops.op_blob_remove_part(temporary[i]);
    }
  }
  function attach(blob, ref) {
    data.set(blob, ref);
    registry.register(ref, ref.id);
  }
  function normalizeType(raw) {
    return p.RegExpPrototypeTest(/[^\x20-\x7e]/, raw) ? "" : p.StringPrototypeToLowerCase(raw);
  }
  const mime = new p.SafeWeakMap();
  class Blob {
    constructor(parts = [], options = undefined) {
      if (parts === prepared) attach(this, options.ref ?? contents(options.parts, options.bag));
      else {
        const list = convertParts(parts, "Blob", "parts");
        options = { bag: blobOptions(options) };
        attach(this, contents(list, options.bag));
      }
      mime.set(this, normalizeType(options.bag.type));
      this[idl.brand] = idl.brand;
      core.markCloneableResource(this, Blob.prototype);
    }
    get size() {
      idl.assertBranded(this, Blob.prototype);
      return data.get(this).size;
    }
    get type() {
      idl.assertBranded(this, Blob.prototype);
      return mime.get(this);
    }
    slice(start = 0, end = undefined, type = "") {
      idl.assertBranded(this, Blob.prototype);
      const root = data.get(this);
      const n = root.size;
      const clamp = (value) => (value < 0 ? p.MathMax(0, n + value) : p.MathMin(n, value));
      const lo = clamp(c["long long"](start, "Blob.slice", "start", { clamp: true }));
      const hi =
        end === undefined ? n : clamp(c["long long"](end, "Blob.slice", "end", { clamp: true }));
      const bag = { type: c.DOMString(type) };
      return new Blob(prepared, {
        bag,
        ref: ops.op_blob_slice({ id: root.id, start: lo, len: p.MathMax(0, hi - lo) }),
      });
    }
    async #read() {
      const ref = data.get(this);
      return ops.op_blob_read_range({ id: ref.id, start: 0, len: ref.size });
    }
    async bytes() {
      return this.#read();
    }
    async arrayBuffer() {
      return p.TypedArrayPrototypeGetBuffer(await this.#read());
    }
    async text() {
      return core.decode(await this.#read());
    }
    stream() {
      idl.assertBranded(this, Blob.prototype);
      const ref = data.get(this);
      const { ReadableStream, nativeStream } = core.loadExtScript("ext:web/streams.js");
      return nativeStream({ __proto__: null, blob: ref.id }, () => {
        let start = 0;
        return new ReadableStream({
          type: "bytes",
          pull(controller) {
            if (start === ref.size) {
              controller.close();
              controller.byobRequest?.respond(0);
              return;
            }
            const len = p.MathMin(65536, ref.size - start);
            const bytes = ops.op_blob_read_range({ id: ref.id, start, len });
            start += len;
            controller.enqueue(bytes);
          },
        });
      });
    }
    textStream() {
      idl.assertBranded(this, Blob.prototype);
      const { TextDecoderStream } = core.loadExtScript("ext:web/encoding.js");
      return this.stream().pipeThrough(new TextDecoderStream());
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(Blob.prototype, this),
          keys: p.ObjectPrototypeIsPrototypeOf(File.prototype, this)
            ? ["name", "size", "type"]
            : ["size", "type"],
        }),
        options,
      );
    }
  }
  class File extends Blob {
    constructor(parts, name, options = undefined) {
      idl.requiredArguments(arguments.length, 2, "File");
      const ref = parts === prepared ? options.ref : undefined;
      parts = parts === prepared ? [] : convertParts(parts, "File", "parts");
      name = c.USVString(name);
      const bag = fileOptions(options);
      super(prepared, { parts, bag, ref });
      core.markCloneableResource(this, File.prototype);
      this[fileName] = name;
      this[modified] = bag.lastModified ?? p.DatePrototypeGetTime(new p.Date());
    }
    get name() {
      idl.assertBranded(this, File.prototype);
      return this[fileName];
    }
    get lastModified() {
      idl.assertBranded(this, File.prototype);
      return this[modified];
    }
  }
  for (const ctor of [Blob, File]) {
    idl.configureInterface(ctor);
    c[ctor.name] = idl.createInterfaceConverter(ctor.name, ctor.prototype);
    core.registerCloneableResource(
      ctor.name,
      ctor.prototype,
      function () {
        const ref = data.get(this);
        return {
          type: ctor.name,
          mimeType: mime.get(this),
          bytes: ops.op_blob_read_range({ id: ref.id, start: 0, len: ref.size }),
          name: this[fileName],
          lastModified: this[modified],
        };
      },
      (value) => {
        const options = { type: value.mimeType, lastModified: value.lastModified };
        const ref = value.bytes
          ? ops.op_blob_create_part(value.bytes)
          : ops.op_blob_compose(p.ArrayPrototypeMap(value.parts, (part) => part.uuid));
        return ctor === Blob
          ? new Blob(prepared, { bag: options, ref })
          : new File(prepared, value.name, { ...options, ref });
      },
      function () {
        const ref = data.get(this);
        const bag = { type: mime.get(this), lastModified: this[modified] };
        const copy = ops.op_blob_slice({ id: ref.id, start: 0, len: ref.size });
        return ctor === Blob
          ? new Blob(prepared, { bag, ref: copy })
          : new File(prepared, this[fileName], { ...bag, ref: copy });
      },
    );
  }
  URL.createObjectURL = function createObjectURL(blob) {
    idl.requiredArguments(arguments.length, 1, "URL.createObjectURL");
    if (!data.has(blob)) {
      const error = new p.TypeError('The "blob" argument must be an instance of Blob');
      error.code = "ERR_INVALID_ARG_TYPE";
      throw error;
    }
    return ops.op_blob_create_object_url(data.get(blob).id, mime.get(blob));
  };
  URL.revokeObjectURL = function revokeObjectURL(url) {
    idl.requiredArguments(arguments.length, 1, "URL.revokeObjectURL");
    ops.op_blob_revoke_object_url(c.USVString(url));
  };
  const references = new p.SafeFinalizationRegistry((id) => ops.op_blob_remove_part(id));
  function resolveObjectURL(url) {
    const ref = ops.op_blob_resolve_object_url(url);
    if (ref) references.register(ref, ref.id);
    return ref;
  }
  return {
    resolveObjectURL,
    blobRef: (blob) => data.get(blob),
    fromBlobRef: (ref, type) => new Blob(prepared, { bag: { type }, ref }),
    fromFileRef: (ref, name, type) => new File(prepared, name, { type, ref }),
    Blob,
    File,
    BlobPrototype: Blob.prototype,
    FilePrototype: File.prototype,
  };
})();
