return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { privateCustomInspect } = core.loadExtScript("ext:web/console.js");
  const { blobRef, fromBlobRef, fromFileRef, BlobPrototype, File, FilePrototype } =
    core.loadExtScript("ext:web/blob.js");
  const entries = p.Symbol("form entries");
  const usv = idl.converters.USVString;
  function check(form, count, required) {
    idl.assertBranded(form, FormData.prototype);
    idl.requiredArguments(count, required, "FormData");
  }
  function entry(name, value, filename) {
    name = usv(name);
    if (!p.ObjectPrototypeIsPrototypeOf(BlobPrototype, value)) {
      if (filename !== undefined) throw new p.TypeError("Expected a Blob with a filename");
      return { name, value: usv(value) };
    }
    value = idl.converters.Blob(value);
    const file = p.ObjectPrototypeIsPrototypeOf(FilePrototype, value);
    if (!file || filename !== undefined) {
      value = new File([value], filename === undefined ? "blob" : usv(filename), {
        type: value.type,
        lastModified: file ? value.lastModified : undefined,
      });
    }
    return { name, value };
  }
  function remove(list, name, replacement) {
    let len = 0;
    for (let i = 0; i < list.length; i++) {
      if (list[i].name !== name) list[len++] = list[i];
      else if (replacement !== null) {
        list[len++] = replacement;
        replacement = null;
      }
    }
    list.length = len;
    if (replacement !== null) p.ArrayPrototypePush(list, replacement);
  }
  class FormData {
    constructor(form = undefined) {
      if (form !== undefined) idl.illegalConstructor();
      this[idl.brand] = idl.brand;
      this[entries] = [];
    }
    append(name, value, filename = undefined) {
      check(this, arguments.length, 2);
      p.ArrayPrototypePush(this[entries], entry(name, value, filename));
    }
    set(name, value, filename = undefined) {
      check(this, arguments.length, 2);
      const e = entry(name, value, filename);
      remove(this[entries], e.name, e);
    }
    delete(name) {
      check(this, arguments.length, 1);
      remove(this[entries], usv(name), null);
    }
    get(name) {
      check(this, arguments.length, 1);
      name = usv(name);
      const found = p.ArrayPrototypeFind(this[entries], (e) => e.name === name);
      return found === undefined ? null : found.value;
    }
    has(name) {
      check(this, arguments.length, 1);
      name = usv(name);
      return p.ArrayPrototypeSome(this[entries], (e) => e.name === name);
    }
    getAll(name) {
      check(this, arguments.length, 1);
      name = usv(name);
      return p.ArrayPrototypeMap(
        p.ArrayPrototypeFilter(this[entries], (e) => e.name === name),
        (e) => e.value,
      );
    }
    [privateCustomInspect](inspect, options) {
      return (
        this.constructor.name +
        " " +
        inspect(
          p.ObjectPrototypeIsPrototypeOf(FormData.prototype, this) ? p.ObjectFromEntries(this) : {},
          options,
        )
      );
    }
  }
  idl.mixinPairIterable("FormData", FormData, entries, "name", "value");
  idl.configureInterface(FormData);
  idl.converters.FormData = idl.createInterfaceConverter("FormData", FormData.prototype);

  function formDataFromEntries(list) {
    const form = new FormData();
    form[entries] = list;
    return form;
  }
  function parseFormData(body, boundary) {
    const parts = core.ops.op_multipart_parse(body, boundary);
    return formDataFromEntries(
      p.ArrayPrototypeMap(parts, (part) => {
        const value = part.file ? fromFileRef(part.file, part.filename, part.mime) : part.text;
        return { name: part.name, value };
      }),
    );
  }
  function formDataToBlob(form) {
    const list = form[entries];
    const metadata = p.ArrayPrototypeMap(list, (e) =>
      typeof e.value === "string"
        ? { name: e.name, text: e.value }
        : { name: e.name, filename: e.value.name, mime: e.value.type, file: blobRef(e.value).id },
    );
    const { boundary, blob } = core.ops.op_multipart_encode(metadata);
    return fromBlobRef(blob, "multipart/form-data; boundary=" + boundary);
  }
  return {
    FormData,
    FormDataPrototype: FormData.prototype,
    formDataFromEntries,
    formDataToBlob,
    parseFormData,
  };
})();
