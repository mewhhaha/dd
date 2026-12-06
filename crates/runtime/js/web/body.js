// Request and Response share one consumption state. Byte framing, MIME
// extraction and multipart parsing use the host's native operations.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const U = core.loadExtScript("ext:web/url.js");
  const c = idl.converters;
  const loadStreams = () => core.loadExtScript("ext:web/streams.js");
  const loadBlob = () => core.loadExtScript("ext:web/blob.js");
  const loadFormData = () => core.loadExtScript("ext:web/form_data.js");
  const bytes = (value) => (typeof value === "string" ? core.encode(value) : value);
  const isStream = (value) => {
    const S = core.getLoadedExtScript("ext:web/streams.js");
    return S !== undefined && p.ObjectPrototypeIsPrototypeOf(S.ReadableStreamPrototype, value);
  };
  const isBlob = (value) => {
    const B = core.getLoadedExtScript("ext:web/blob.js");
    return B !== undefined && p.ObjectPrototypeIsPrototypeOf(B.BlobPrototype, value);
  };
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
        const S = loadStreams();
        stream = new S.ReadableStream();
        stream.getReader();
        S.readableStreamDisturb(stream);
        S.readableStreamClose(stream);
      } else if (value.prepared || value.hostFetch) {
        stream = value.makeStream();
      } else {
        const S = loadStreams();
        stream = S.createReadableStream(
          noop,
          (controller) => {
            controller.enqueue(bytes(value.body));
            controller.close();
          },
          done,
          0,
        );
      }
      this.streamOrStatic = stream;
      return stream;
    }
    consumed() {
      const value = this.streamOrStatic;
      return isStream(value) ? loadStreams().isReadableStreamDisturbed(value) : value.consumed;
    }
    unusable() {
      const value = this.streamOrStatic;
      return isStream(value)
        ? value.locked || loadStreams().isReadableStreamDisturbed(value)
        : value.consumed;
    }
    takeStatic() {
      const value = this.streamOrStatic;
      if (isStream(value) || value.consumed || value.prepared || value.hostFetch) return undefined;
      value.consumed = true;
      return value.body;
    }
    consume() {
      if (this.unusable()) throw new p.TypeError("Body already consumed");
      const value = this.streamOrStatic;
      if (isStream(value)) {
        const S = loadStreams();
        S.readableStreamThrowIfErrored(value);
        let preparedBytes;
        if (
          S.tryTakePreparedNativeStream(value, (source) => {
            const id = source.take();
            preparedBytes = id > 0 ? core.ops.op_http_body_take(id) : new p.Uint8Array();
            return true;
          })
        ) {
          return preparedBytes;
        }
        return S.readableStreamCollectIntoUint8Array(value);
      }
      value.consumed = true;
      if (value.prepared) {
        const id = value.source.take();
        return id > 0 ? core.ops.op_http_body_take(id) : new p.Uint8Array();
      }
      if (value.hostFetch) {
        const src = value.source;
        return (async () => {
          try {
            if (src.signal) src.throwIfAborted();
            const raw = await core.ops.op_http_response_take_bytes(src.response);
            if (src.signal) src.throwIfAborted();
            return raw;
          } catch (error) {
            if (src.signal) src.throwIfAborted();
            throw error;
          } finally {
            src.finish();
          }
        })();
      }
      return value.body;
    }
    consumeText() {
      if (this.unusable()) throw new p.TypeError("Body already consumed");
      const value = this.streamOrStatic;
      if (isStream(value)) {
        const S = loadStreams();
        S.readableStreamThrowIfErrored(value);
        let preparedText;
        if (
          S.tryTakePreparedNativeStream(value, (source) => {
            const id = source.take();
            preparedText = id > 0 ? core.ops.op_http_body_take_text(id) : "";
            return true;
          })
        ) {
          return preparedText;
        }
        return (async () =>
          core.ops.op_encoding_decode_utf8(
            await S.readableStreamCollectIntoUint8Array(value),
            false,
          ))();
      }
      value.consumed = true;
      if (value.prepared) {
        const id = value.source.take();
        return id > 0 ? core.ops.op_http_body_take_text(id) : "";
      }
      if (value.hostFetch) {
        const src = value.source;
        return (async () => {
          try {
            if (src.signal) src.throwIfAborted();
            const text = await core.ops.op_http_response_take_text(src.response);
            if (src.signal) src.throwIfAborted();
            return text;
          } catch (error) {
            if (src.signal) src.throwIfAborted();
            throw error;
          } finally {
            src.finish();
          }
        })();
      }
      const raw = value.body;
      if (value.cleanUtf8) return raw;
      return typeof raw === "string"
        ? c.USVString(raw[0] === "\ufeff" ? p.StringPrototypeSlice(raw, 1) : raw)
        : core.ops.op_encoding_decode_utf8(raw, false);
    }
    error(reason) {
      const value = this.streamOrStatic;
      if (isStream(value)) loadStreams().errorReadableStream(value, reason);
      else {
        value.consumed = true;
        if (value.prepared || value.hostFetch) value.source.finish();
      }
    }
    cancel(reason) {
      const value = this.streamOrStatic;
      if (isStream(value)) return value.cancel(reason);
      value.consumed = true;
      if (value.prepared || value.hostFetch) value.source.finish();
    }
    #branch(proxy) {
      const value = this.streamOrStatic;
      if (!isStream(value) && (value.prepared || value.hostFetch)) {
        this.stream;
        return this.#branch(proxy);
      }
      let other;
      if (isStream(value)) {
        const S = loadStreams();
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
        other = value.cleanUtf8
          ? { body: source, consumed: value.consumed, cleanUtf8: true }
          : staticData(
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
    const S = loadStreams();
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
      if (value.locked || loadStreams().isReadableStreamDisturbed(value))
        throw new p.TypeError("ReadableStream is locked or disturbed");
      source = null;
      stream = value;
    } else if (p.ObjectPrototypeIsPrototypeOf(U.URLSearchParamsPrototype, value)) {
      source = value.toString();
      contentType = "application/x-www-form-urlencoded;charset=UTF-8";
    } else if (value[idl.AsyncSequence] === idl.AsyncSequence) {
      source = null;
      stream = fromSequence(value);
    } else {
      const blob = isBlob(value) ? value : loadFormData().formDataToBlob(value);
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
        if (inner) {
          const { TextDecoderStream } = core.loadExtScript("ext:web/encoding.js");
          return inner.stream.pipeThrough(new TextDecoderStream());
        }
        const S = loadStreams();
        const empty = new S.ReadableStream();
        S.readableStreamClose(empty);
        return empty;
      },
      text() {
        try {
          const inner = get(this);
          if (!inner) return p.PromiseResolve("");
          const result = inner.consumeText();
          return typeof result === "string"
            ? p.PromiseResolve(result)
            : p.PromiseResolve(result);
        } catch (error) {
          return p.PromiseReject(error);
        }
      },
      json() {
        try {
          const inner = get(this);
          if (!inner) return p.PromiseReject(new p.SyntaxError("Unexpected end of JSON input"));
          const result = inner.consumeText();
          return typeof result === "string"
            ? p.PromiseResolve(p.JSONParse(result))
            : p.PromisePrototypeThen(p.PromiseResolve(result), (decoded) => p.JSONParse(decoded));
        } catch (error) {
          return p.PromiseReject(error);
        }
      },
    };
    for (const kind of ["bytes", "arrayBuffer", "blob", "formData"]) {
      methods[kind] = {
        [kind]: async function () {
          const inner = get(this);
          const value = inner ? await inner.consume() : new p.Uint8Array();
          if (kind === "bytes") return bytes(value);
          if (kind === "arrayBuffer") return p.TypedArrayPrototypeGetBuffer(bytes(value));
          const mime = this[mimeKey];
          if (kind === "blob") return new (loadBlob().Blob)([value], { type: mime?.serialized ?? "" });
          const F = loadFormData();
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
  c.BodyInit_DOMString = (value, prefix, context, options) => {
    if (typeof value === "string") return value;
    const S = core.getLoadedExtScript("ext:web/streams.js");
    if (S !== undefined && p.ObjectPrototypeIsPrototypeOf(S.ReadableStreamPrototype, value))
      return c.ReadableStream(value, prefix, context, options);
    const B = core.getLoadedExtScript("ext:web/blob.js");
    if (B !== undefined && p.ObjectPrototypeIsPrototypeOf(B.BlobPrototype, value))
      return c.Blob(value, prefix, context, options);
    const F = core.getLoadedExtScript("ext:web/form_data.js");
    if (F !== undefined && p.ObjectPrototypeIsPrototypeOf(F.FormDataPrototype, value))
      return c.FormData(value, prefix, context, options);
    if (p.ObjectPrototypeIsPrototypeOf(U.URLSearchParamsPrototype, value))
      return c.URLSearchParams(value, prefix, context, options);
    if (core.isAnyArrayBuffer(value)) return c.ArrayBuffer(value, prefix, context, options);
    if (p.ArrayBufferIsView(value)) return c.ArrayBufferView(value, prefix, context, options);
    if (idl.isAsyncSequence(value) && !core.isStringObject(value))
      return sequence(value, prefix, context, options);
    return c.DOMString(value, prefix, context, options);
  };
  c["BodyInit_DOMString?"] = idl.createNullableConverter(c.BodyInit_DOMString);
  function fromOwnedBytes(value) {
    const body = new InnerBody(staticData(value));
    body.source = value;
    body.length = p.TypedArrayPrototypeGetByteLength(value);
    return body;
  }
  function fromString(value) {
    const body = new InnerBody(staticData(value));
    body.source = value;
    return body;
  }
  function fromUtf8String(value) {
    const body = new InnerBody({ body: value, consumed: false, cleanUtf8: true });
    body.source = value;
    return body;
  }
  return { InnerBody, mixinBody, extractBody, fromOwnedBytes, fromString, fromUtf8String };
})();
