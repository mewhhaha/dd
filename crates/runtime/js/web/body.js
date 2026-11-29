// Request and Response share one consumption state. Byte framing, MIME
// extraction and multipart parsing use the host's native operations.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const S = core.loadExtScript("ext:web/streams.js");
  const { Blob, BlobPrototype } = core.loadExtScript("ext:web/blob.js");
  const F = core.loadExtScript("ext:web/form_data.js");
  const U = core.loadExtScript("ext:web/url.js");
  const { TextDecoderStream } = core.loadExtScript("ext:web/encoding.js");
  const c = idl.converters;
  const bytes = (value) => (typeof value === "string" ? core.encode(value) : value);
  const isStream = (value) => p.ObjectPrototypeIsPrototypeOf(S.ReadableStreamPrototype, value);
  const origins = new p.SafeWeakMap();
  const noop = () => {};
  const done = async () => {};
  const staticData = (body, consumed = false) => ({ body, consumed });
  function copyBytes(value) {
    let view;
    if (core.isArrayBuffer(value)) view = new p.Uint8Array(value);
    else if (core.isDataView(value))
      view = new p.Uint8Array(
        p.DataViewPrototypeGetBuffer(value),
        p.DataViewPrototypeGetByteOffset(value),
        p.DataViewPrototypeGetByteLength(value),
      );
    else
      view = new p.Uint8Array(
        p.TypedArrayPrototypeGetBuffer(value),
        p.TypedArrayPrototypeGetByteOffset(value),
        p.TypedArrayPrototypeGetByteLength(value),
      );
    const result = new p.Uint8Array(p.TypedArrayPrototypeGetByteLength(view));
    p.TypedArrayPrototypeSet(result, view);
    return result;
  }

  class InnerBody {
    constructor(value = undefined) {
      this.streamOrStatic = value ?? staticData(new p.Uint8Array());
      this.length = null;
      this.source = null;
    }
    get stream() {
      const value = this.streamOrStatic;
      if (isStream(value)) return value;
      let stream;
      if (value.consumed) {
        stream = new S.ReadableStream();
        stream.getReader();
        S.readableStreamDisturb(stream);
        S.readableStreamClose(stream);
      } else {
        stream = S.createReadableStream(
          noop,
          (controller) => {
            controller.enqueue(bytes(value.body));
            controller.close();
          },
          done,
          0,
        );
        p.WeakMapPrototypeSet(origins, stream, { source: value.body, length: this.length });
      }
      this.streamOrStatic = stream;
      return stream;
    }
    consumed() {
      const value = this.streamOrStatic;
      return isStream(value) ? S.isReadableStreamDisturbed(value) : value.consumed;
    }
    unusable() {
      const value = this.streamOrStatic;
      return isStream(value) ? value.locked || S.isReadableStreamDisturbed(value) : value.consumed;
    }
    takeStatic() {
      const value = this.streamOrStatic;
      if (isStream(value) || value.consumed) return undefined;
      value.consumed = true;
      return value.body;
    }
    consume() {
      if (this.unusable()) throw new p.TypeError("Body already consumed");
      const value = this.streamOrStatic;
      if (isStream(value)) {
        S.readableStreamThrowIfErrored(value);
        return S.readableStreamCollectIntoUint8Array(value);
      }
      value.consumed = true;
      return value.body;
    }
    error(reason) {
      const value = this.streamOrStatic;
      if (isStream(value)) S.errorReadableStream(value, reason);
      else value.consumed = true;
    }
    cancel(reason) {
      const value = this.streamOrStatic;
      if (isStream(value)) return value.cancel(reason);
      value.consumed = true;
    }
    #branch(proxy) {
      const value = this.streamOrStatic;
      let other;
      if (isStream(value)) {
        if (proxy) {
          const claim = S.claimNativeStream(value, () => true);
          other = claim ? claim.proxy() : S.createProxy(value);
        } else {
          const branches = S.readableStreamTee(value, true);
          this.streamOrStatic = branches[0];
          other = branches[1];
        }
      } else {
        const source = value.body;
        other = staticData(
          proxy || typeof source === "string" ? source : copyBytes(source),
          value.consumed,
        );
        if (proxy) value.consumed = true;
      }
      const result = new InnerBody(other);
      result.source = this.source;
      result.length = this.length;
      return result;
    }
    clone() {
      return this.#branch(false);
    }
    createProxy() {
      return this.#branch(true);
    }
  }

  function fromSequence(sequence) {
    const input = sequence.value;
    const iter = sequence.open();
    const state = input?._readableState;
    if (!state || state.objectMode || state.encoding) return S.ReadableStream.from(iter);
    return new S.ReadableStream({
      type: "bytes",
      async pull(controller) {
        const result = await iter.next();
        if (result.done) {
          controller.close();
          controller.byobRequest?.respond(0);
        } else controller.enqueue(result.value);
      },
      async cancel(reason) {
        if (iter.return !== undefined) await iter.return(reason);
      },
    });
  }
  function extractBody(value) {
    let source = value;
    let length = null;
    let contentType = null;
    let stream;
    if (typeof value === "string") contentType = "text/plain;charset=UTF-8";
    else if (core.isArrayBuffer(value) || p.ArrayBufferIsView(value)) source = copyBytes(value);
    else if (isStream(value)) {
      if (value.locked || S.isReadableStreamDisturbed(value))
        throw new p.TypeError("ReadableStream is locked or disturbed");
      const origin = p.WeakMapPrototypeGet(origins, value);
      if (origin && (typeof origin.source === "string" || origin.length !== null))
        source = origin.source;
      else {
        source = null;
        stream = value;
      }
    } else if (p.ObjectPrototypeIsPrototypeOf(U.URLSearchParamsPrototype, value)) {
      source = value.toString();
      contentType = "application/x-www-form-urlencoded;charset=UTF-8";
    } else if (value[idl.AsyncSequence] === idl.AsyncSequence) {
      source = null;
      stream = fromSequence(value);
    } else {
      const blob = p.ObjectPrototypeIsPrototypeOf(BlobPrototype, value)
        ? value
        : F.formDataToBlob(value);
      source = blob;
      length = blob.size;
      contentType = blob.type || null;
      stream = blob.stream();
    }
    if (stream === undefined) {
      stream = staticData(source);
      if (typeof source !== "string") length = p.TypedArrayPrototypeGetByteLength(source);
    }
    const body = new InnerBody(stream);
    body.source = source;
    body.length = length;
    return { body, contentType };
  }

  function mixinBody(proto, bodyKey, mimeKey) {
    const get = (obj) => {
      idl.assertBranded(obj, proto);
      return obj[bodyKey];
    };
    const methods = {
      get body() {
        return get(this)?.stream ?? null;
      },
      get bodyUsed() {
        idl.assertBranded(this, proto);
        try {
          return this[bodyKey]?.consumed() ?? false;
        } catch {
          return true;
        }
      },
      textStream() {
        const inner = get(this);
        if (inner?.unusable()) throw new p.TypeError("Body already consumed");
        if (inner) return inner.stream.pipeThrough(new TextDecoderStream());
        const empty = new S.ReadableStream();
        S.readableStreamClose(empty);
        return empty;
      },
    };
    for (const kind of ["text", "json", "bytes", "arrayBuffer", "blob", "formData"]) {
      methods[kind] = {
        [kind]: async function () {
          const inner = get(this);
          const value = inner ? await inner.consume() : new p.Uint8Array();
          if (kind === "text" || kind === "json") {
            const decoded =
              typeof value === "string"
                ? c.USVString(value[0] === "\ufeff" ? p.StringPrototypeSlice(value, 1) : value)
                : core.ops.op_encoding_decode_utf8(value, false);
            return kind === "json" ? p.JSONParse(decoded) : decoded;
          }
          if (kind === "bytes") return bytes(value);
          if (kind === "arrayBuffer") return p.TypedArrayPrototypeGetBuffer(bytes(value));
          const mime = this[mimeKey];
          if (kind === "blob") return new Blob([value], { type: mime?.serialized ?? "" });
          if (mime?.essence === "multipart/form-data" && mime.boundary !== null)
            return F.parseFormData(bytes(value), mime.boundary);
          if (mime?.essence === "application/x-www-form-urlencoded")
            return F.formDataFromEntries(
              p.ArrayPrototypeMap(U.parseUrlEncoded(bytes(value)), (pair) => ({
                name: pair[0],
                value: pair[1],
              })),
            );
          throw new p.TypeError("Cannot decode body as form data");
        },
      }[kind];
    }
    p.ObjectDefineProperties(proto, p.ObjectGetOwnPropertyDescriptors(methods));
  }
  const sequence = idl.createAsyncSequenceConverter(c.Uint8Array);
  const interfaces = [
    [S.ReadableStreamPrototype, "ReadableStream"],
    [BlobPrototype, "Blob"],
    [F.FormDataPrototype, "FormData"],
    [U.URLSearchParamsPrototype, "URLSearchParams"],
  ];
  c.BodyInit_DOMString = (value, prefix, context, options) => {
    if (typeof value === "string") return value;
    for (let i = 0; i < interfaces.length; i++) {
      const pair = interfaces[i];
      if (p.ObjectPrototypeIsPrototypeOf(pair[0], value))
        return c[pair[1]](value, prefix, context, options);
    }
    if (core.isAnyArrayBuffer(value)) return c.ArrayBuffer(value, prefix, context, options);
    if (p.ArrayBufferIsView(value)) return c.ArrayBufferView(value, prefix, context, options);
    if (idl.isAsyncSequence(value) && !core.isStringObject(value))
      return sequence(value, prefix, context, options);
    return c.DOMString(value, prefix, context, options);
  };
  c["BodyInit_DOMString?"] = idl.createNullableConverter(c.BodyInit_DOMString);
  return { InnerBody, mixinBody, extractBody };
})();
