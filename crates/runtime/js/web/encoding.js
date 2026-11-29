// Web IDL bindings to the worker's native encoding operations.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const ops = core.ops;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { TransformStream } = core.loadExtScript("ext:web/streams.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const shared = { __proto__: null, allowShared: true };
  const empty = new p.Uint8Array(0);
  const booleanMember = (key) => ({ key, converter: idl.converters.boolean, defaultValue: false });
  const decoderOptions = idl.createDictionaryConverter("TextDecoderOptions", [
    booleanMember("fatal"),
    booleanMember("ignoreBOM"),
  ]);
  const decodeOptions = idl.createDictionaryConverter("TextDecodeOptions", [
    booleanMember("stream"),
  ]);
  const abandoned = new p.SafeFinalizationRegistry((id) => ops.op_encoding_drop_decoder(id));

  function bytes(input) {
    if (
      p.TypedArrayPrototypeGetSymbolToStringTag(input) === "Uint8Array" &&
      !core.isSharedArrayBuffer(p.TypedArrayPrototypeGetBuffer(input))
    )
      return input;
    input = idl.converters.BufferSource(input, "TextDecoder.decode", "input", shared);
    let view;
    if (core.isDataView(input)) {
      view = new p.Uint8Array(
        p.DataViewPrototypeGetBuffer(input),
        p.DataViewPrototypeGetByteOffset(input),
        p.DataViewPrototypeGetByteLength(input),
      );
    } else if (core.isTypedArray(input)) {
      view = new p.Uint8Array(
        p.TypedArrayPrototypeGetBuffer(input),
        p.TypedArrayPrototypeGetByteOffset(input),
        p.TypedArrayPrototypeGetByteLength(input),
      );
    } else {
      view = new p.Uint8Array(input);
    }
    return core.isSharedArrayBuffer(p.TypedArrayPrototypeGetBuffer(view))
      ? new p.Uint8Array(view)
      : view;
  }

  class TextDecoder {
    #encoding;
    #options;
    #handle = null;
    constructor(label = "utf-8", options = undefined) {
      label = idl.converters.DOMString(label);
      this.#options = decoderOptions(options);
      try {
        this.#encoding = label === "utf-8" ? label : ops.op_encoding_normalize_label(label);
      } catch (error) {
        error.code = "ERR_ENCODING_NOT_SUPPORTED";
        throw error;
      }
      this[idl.brand] = idl.brand;
    }
    get encoding() {
      return this.#encoding;
    }
    get fatal() {
      return this.#options.fatal;
    }
    get ignoreBOM() {
      return this.#options.ignoreBOM;
    }
    decode(input = empty, options = undefined) {
      const { fatal, ignoreBOM } = this.#options;
      const data = bytes(input);
      const stream = options !== undefined && decodeOptions(options).stream;
      if (this.#handle === null) {
        if (!stream) {
          return this.#encoding === "utf-8" && !fatal
            ? ops.op_encoding_decode_utf8(data, ignoreBOM)
            : ops.op_encoding_decode_single(data, this.#encoding, fatal, ignoreBOM);
        }
        this.#handle = ops.op_encoding_new_decoder(this.#encoding, fatal, ignoreBOM);
        abandoned.register(this, this.#handle, this);
      }
      try {
        return ops.op_encoding_decode(data, this.#handle, stream);
      } catch (error) {
        // Argument admission can fail before Rust has consumed the handle.
        ops.op_encoding_drop_decoder(this.#handle);
        this.#handle = null;
        throw error;
      } finally {
        if (!stream || this.#handle === null) {
          abandoned.unregister(this);
          this.#handle = null;
        }
      }
    }
  }

  class TextEncoder {
    constructor() {
      this[idl.brand] = idl.brand;
    }
    get encoding() {
      idl.assertBranded(this, TextEncoder.prototype);
      return "utf-8";
    }
    encode(source = "") {
      idl.assertBranded(this, TextEncoder.prototype);
      return core.encode(typeof source === "string" ? source : idl.converters.DOMString(source));
    }
    encodeInto(source, destination) {
      idl.assertBranded(this, TextEncoder.prototype);
      idl.requiredArguments(arguments.length, 2, "TextEncoder.encodeInto");
      source = idl.converters.DOMString(source);
      destination = idl.converters.Uint8Array(
        destination,
        "TextEncoder.encodeInto",
        "destination",
        shared,
      );
      const counts = ops.op_encoding_encode_into(source, destination);
      return { read: counts[0], written: counts[1] };
    }
  }

  const decode = p.uncurryThis(TextDecoder.prototype.decode);
  class TextDecoderStream {
    #decoder;
    #transform;
    constructor(label = "utf-8", options = undefined) {
      const decoder = (this.#decoder = new TextDecoder(label, options));
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          const output = decode(decoder, bytes(chunk), { stream: true });
          if (output.length) controller.enqueue(output);
        },
        flush(controller) {
          const output = decode(decoder);
          if (output.length) controller.enqueue(output);
        },
        cancel() {
          decode(decoder);
        },
      });
      this[idl.brand] = idl.brand;
    }
    get encoding() {
      return this.#decoder.encoding;
    }
    get fatal() {
      return this.#decoder.fatal;
    }
    get ignoreBOM() {
      return this.#decoder.ignoreBOM;
    }
    get readable() {
      return this.#transform.readable;
    }
    get writable() {
      return this.#transform.writable;
    }
  }

  class TextEncoderStream {
    #transform;
    constructor() {
      let pending = "";
      this.#transform = new TransformStream({
        transform(chunk, controller) {
          let text = pending + idl.converters.DOMString(chunk);
          const last = p.StringPrototypeCharCodeAt(text, text.length - 1);
          pending = "";
          if (last >= 0xd800 && last <= 0xdbff) {
            pending = p.StringPrototypeSlice(text, -1);
            text = p.StringPrototypeSlice(text, 0, -1);
          }
          if (text.length) controller.enqueue(core.encode(text));
        },
        flush(controller) {
          if (pending.length) controller.enqueue(core.encode(pending));
        },
      });
      this[idl.brand] = idl.brand;
    }
    get encoding() {
      idl.assertBranded(this, TextEncoderStream.prototype);
      return "utf-8";
    }
    get readable() {
      return this.#transform.readable;
    }
    get writable() {
      return this.#transform.writable;
    }
  }

  function install(type, keys) {
    p.ObjectDefineProperty(type.prototype, privateCustomInspect, {
      __proto__: null,
      configurable: true,
      writable: true,
      value(inspect, options) {
        return inspect(
          inspectFields({
            object: this,
            keys,
            evaluate: p.ObjectPrototypeIsPrototypeOf(type.prototype, this),
          }),
          options,
        );
      },
    });
    idl.configureInterface(type);
  }
  install(TextEncoder, ["encoding"]);
  install(TextDecoder, ["encoding", "fatal", "ignoreBOM"]);
  install(TextEncoderStream, ["encoding", "readable", "writable"]);
  install(TextDecoderStream, ["encoding", "fatal", "ignoreBOM", "readable", "writable"]);
  return { TextEncoder, TextDecoder, TextEncoderStream, TextDecoderStream };
})();
