// WebIDL conversion and public key metadata. Rust owns key bytes and policy.
return (() => {
  const { core, primordials: p } = __bootstrap;
  const ops = core.ops;
  const idl = core.loadExtScript("ext:web/idl.js");
  const c = idl.converters;
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const fail = (name, reason) => {
    throw new DOMException(reason, name);
  };
  const includes = p.ArrayPrototypeIncludes;
  const keyFormat = idl.createEnumConverter("KeyFormat", ["raw", "raw-public", "pkcs8", "spki", "jwk"]);
  const usages = idl.createSequenceConverter(
    idl.createEnumConverter("KeyUsage", [
      "decrypt",
      "deriveBits",
      "deriveKey",
      "encrypt",
      "sign",
      "unwrapKey",
      "verify",
      "wrapKey",
    ]),
  );
  const buffer = p.TypedArrayPrototypeGetBuffer;
  function view(value) {
    if (core.isArrayBuffer(value)) return new p.Uint8Array(value);
    if (core.isDataView(value))
      return new p.Uint8Array(
        p.DataViewPrototypeGetBuffer(value),
        p.DataViewPrototypeGetByteOffset(value),
        p.DataViewPrototypeGetByteLength(value),
      );
    return new p.Uint8Array(
      buffer(value),
      p.TypedArrayPrototypeGetByteOffset(value),
      p.TypedArrayPrototypeGetByteLength(value),
    );
  }
  const copy = (value) => p.TypedArrayPrototypeSlice(view(c.BufferSource(value)));
  const keys = new p.SafeWeakMap();
  function slots(value) {
    const key = p.WeakMapPrototypeGet(keys, value);
    if (!key) throw new p.TypeError("Expected a CryptoKey");
    return key;
  }
  class CryptoKey {
    constructor() {
      idl.illegalConstructor();
    }
    get type() {
      return slots(this).keyType;
    }
    get extractable() {
      return slots(this).extractable;
    }
    get usages() {
      const k = slots(this);
      return (k.visibleUsages ??= p.ObjectFreeze(p.ArrayPrototypeSlice(k.usages)));
    }
    get algorithm() {
      const k = slots(this);
      return (k.visibleAlgorithm ??= core.structuredClone(k.algorithm));
    }
  }
  const retained = new p.SafeFinalizationRegistry((handle) => ops.op_key_drop(handle));
  function makeKey(d, ref = undefined) {
    if (!ref) {
      ref = { __proto__: null, handle: d.handle };
      retained.register(ref, ref.handle);
    }
    const key = idl.createBranded(CryptoKey);
    core.markCloneableResource(key, CryptoKey.prototype);
    p.WeakMapPrototypeSet(keys, key, {
      __proto__: null,
      keyType: d.keyType,
      algorithm: d.algorithm,
      usages: d.usages,
      extractable: d.extractable,
      ref,
    });
    return key;
  }
  core.registerCloneableResource(
    "CryptoKey",
    CryptoKey.prototype,
    function () {
      const k = slots(this);
      return { __proto__: null, type: "CryptoKey", stored: ops.op_key_serialize(k.ref.handle) };
    },
    (d) =>
      makeKey(
        ops.op_key_restore(
          d.stored ?? {
            keyType: d.keyType,
            algorithm: d.algorithm,
            usages: d.usages,
            extractable: d.extractable,
            bytes: d.keyData?.data ?? d.keyData,
          },
        ),
      ),
    function () {
      const k = slots(this);
      return makeKey(k, k.ref);
    },
  );
  const sha = ["SHA-1", "SHA-256", "SHA-384", "SHA-512", "SHA3-256", "SHA3-384", "SHA3-512"];
  const rsa = ["RSA-OAEP", "RSA-PSS", "RSASSA-PKCS1-v1_5"];
  const ec = ["ECDSA", "ECDH"];
  const okp = ["Ed25519", "X25519", "X448"];
  const aes = ["AES-KW", "AES-CTR", "AES-CBC", "AES-GCM", "AES-OCB"];
  const known = p.ObjectCreate(null);
  const names = p.ArrayPrototypeConcat(sha, rsa, ec, okp, aes, [
    "ML-DSA-44",
    "PBKDF2",
    "HKDF",
    "HMAC",
    "ChaCha20-Poly1305",
  ]);
  for (let i = 0; i < names.length; i++) known[p.StringPrototypeToUpperCase(names[i])] = names[i];
  const definitions = p.ObjectCreate(null);
  const integer = (type) => (v) => c[type](v, undefined, undefined, { enforceRange: true });
  const fieldTypes = {
    __proto__: null,
    iv: copy,
    additionalData: copy,
    counter: copy,
    context: copy,
    info: copy,
    salt: copy,
    label: copy,
    iterations: integer("unsigned long"),
    saltLength: integer("unsigned long"),
    modulusLength: integer("unsigned long"),
    tagLength: integer("octet"),
    hash: (v) => algorithm(v, "digest"),
    public: (v) => {
      slots(v);
      return v;
    },
    namedCurve: c.DOMString,
    publicExponent: (v) => copy(c.Uint8Array(v)),
  };
  function register(op, names, fields = [], lengthType = "unsigned long") {
    const entries = p.ArrayPrototypeMap(fields, (field) => {
      const optional = field[0] === "?";
      const key = optional ? p.StringPrototypeSlice(field, 1) : field;
      return {
        key,
        required: !optional,
        converter: key === "length" ? integer(lengthType) : fieldTypes[key],
      };
    });
    const dict = idl.createDictionaryConverter(op, entries);
    const byName = (definitions[op] ??= p.ObjectCreate(null));
    for (let i = 0; i < names.length; i++) byName[names[i]] = dict;
  }
  register("digest", sha);
  register("generateKey", rsa, ["hash", "publicExponent", "modulusLength"]);
  register("generateKey", ec, ["namedCurve"]);
  register("generateKey", okp);
  register("generateKey", aes, ["length"], "unsigned short");
  register("generateKey", ["HMAC"], ["hash", "?length"]);
  register("importKey", rsa, ["hash"]);
  register("importKey", ec, ["namedCurve"]);
  register("importKey", ["ML-DSA-44"]);
  register("importKey", ["HMAC"], ["hash", "?length"]);
  register("importKey", p.ArrayPrototypeConcat(aes, okp, ["PBKDF2", "HKDF", "ChaCha20-Poly1305"]));
  register("deriveBits", ["PBKDF2"], ["hash", "salt", "iterations"]);
  register("deriveBits", ["HKDF"], ["hash", "salt", "info"]);
  register("deriveBits", ["ECDH", "X25519", "X448"], ["public"]);
  register("cipher", ["AES-GCM", "AES-OCB"], ["iv", "?additionalData", "?tagLength"]);
  register("cipher", ["AES-CBC"], ["iv"]);
  register("cipher", ["AES-CTR"], ["counter", "length"], "octet");
  register("cipher", ["RSA-OAEP"], ["?label"]);
  register("signature", ["RSA-PSS"], ["saltLength"]);
  register("signature", ["ECDSA"], ["hash"]);
  register("signature", ["ML-DSA-44"], ["?context"]);
  register("signature", ["RSASSA-PKCS1-v1_5", "Ed25519", "HMAC"]);
  register("wrap", ["AES-KW"]);
  function algorithm(input, op) {
    const obj = idl.type(input) === "Object" ? input : { name: c.DOMString(input) };
    const nameValue = obj.name;
    if (nameValue === undefined) throw new p.TypeError("Algorithm requires a name");
    const name = known[p.StringPrototypeToUpperCase(c.DOMString(nameValue))];
    const dict = definitions[op][name] ?? (op === "wrap" ? definitions.cipher[name] : undefined);
    if (!dict) fail("NotSupportedError", "Unsupported algorithm");
    const out = dict(obj);
    out.name = name;
    if (out.namedCurve !== undefined && !includes(["P-256", "P-384", "P-521"], out.namedCurve))
      fail("NotSupportedError", "Unsupported named curve");
    return out;
  }
  const jwkFields = [
    "alg",
    "crv",
    "d",
    "dp",
    "dq",
    "e",
    "ext",
    "k",
    "key_ops",
    "kty",
    "n",
    "oth",
    "p",
    "q",
    "qi",
    "priv",
    "pub",
    "use",
    "x",
    "y",
  ];
  const jwkDict = idl.createDictionaryConverter(
    "JsonWebKey",
    p.ArrayPrototypeMap(jwkFields, (key) => ({
      key,
      converter:
        key === "key_ops"
          ? c["sequence<DOMString>"]
          : key === "oth"
            ? idl.createSequenceConverter(c.object)
            : key === "ext"
              ? c.boolean
              : c.DOMString,
    })),
  );
  function keyLength(a) {
    if (includes(aes, a.name)) {
      if (!includes([128, 192, 256], a.length)) fail("OperationError", "Invalid AES key length");
      return a.length;
    }
    if (a.name === "HMAC") {
      if (a.length === 0) fail("OperationError", "Invalid HMAC length");
      return a.length ?? (includes(["SHA-1", "SHA-256", "SHA3-256"], a.hash.name) ? 512 : 1024);
    }
    return null;
  }
  function keyRequest(format, algorithm, extractable, usages, jwk = null) {
    return { __proto__: null, format, algorithm, extractable, usages, jwk };
  }
  function params(a, length = undefined) {
    const out = { __proto__: null, algorithm: a.name };
    if (a.hash) out.hash = a.hash.name;
    if (length !== undefined) out.length = length;
    if (a.public) out.peer = slots(a.public).ref.handle;
    if (a.info) out.info = a.info;
    if (a.iterations !== undefined) out.iterations = a.iterations;
    if (a.saltLength !== undefined) out.saltLength = a.saltLength;
    if (a.iv) out.iv = a.iv;
    if (a.counter) { out.counter = a.counter; out.ctrLength = a.length; }
    if (a.additionalData) out.additionalData = a.additionalData;
    if (a.name === "RSA-OAEP") out.label = a.label ?? new p.Uint8Array();
    if (a.name === "AES-GCM" || a.name === "AES-OCB") out.tagLength = a.tagLength ?? 128;
    return out;
  }
  function enter(self, args, min) {
    idl.assertBranded(self, SubtleCrypto.prototype);
    idl.requiredArguments(args, min, "SubtleCrypto");
  }
  class SubtleCrypto {
    constructor() {
      idl.illegalConstructor();
    }
    async digest(input, data) {
      enter(this, arguments.length, 2);
      return buffer(await ops.op_crypto_subtle_digest(algorithm(input, "digest").name, copy(data)));
    }
    async importKey(format, data, input, extractable, keyUsages) {
      enter(this, arguments.length, 5);
      format = keyFormat(format);
      if (format === "jwk" && (p.ArrayBufferIsView(data) || core.isArrayBuffer(data)))
        throw new p.TypeError("Expected a JsonWebKey");
      const jwk = format === "jwk" ? jwkDict(data) : null;
      const raw = jwk === null ? copy(data) : null;
      const request = keyRequest(
        format,
        algorithm(input, "importKey"),
        !!extractable,
        usages(keyUsages),
        jwk,
      );
      return makeKey(ops.op_key_import(request, raw));
    }
    async exportKey(format, key) {
      enter(this, arguments.length, 2);
      format = keyFormat(format);
      const result = ops.op_key_export(slots(key).ref.handle, format);
      return format === "jwk" ? result : buffer(result);
    }
    async generateKey(input, extractable, keyUsages) {
      enter(this, arguments.length, 3);
      const a = algorithm(input, "generateKey");
      keyLength(a);
      const result = await ops.op_key_generate(
        keyRequest("raw", a, !!extractable, usages(keyUsages)),
      );
      return result.publicKey
        ? { publicKey: makeKey(result.publicKey), privateKey: makeKey(result.privateKey) }
        : makeKey(result);
    }
    async encrypt(input, key, data) {
      enter(this, arguments.length, 3);
      const k = slots(key),
        bytes = copy(data);
      return buffer(
        await ops.op_key_run(k.ref.handle, "encrypt", params(algorithm(input, "cipher")), bytes),
      );
    }
    async decrypt(input, key, data) {
      enter(this, arguments.length, 3);
      const k = slots(key),
        bytes = copy(data);
      return buffer(
        await ops.op_key_run(k.ref.handle, "decrypt", params(algorithm(input, "cipher")), bytes),
      );
    }
    async sign(input, key, data) {
      enter(this, arguments.length, 3);
      const k = slots(key),
        bytes = copy(data);
      return buffer(
        await ops.op_key_run(k.ref.handle, "sign", params(algorithm(input, "signature")), bytes),
      );
    }
    async verify(input, key, sig, data) {
      enter(this, arguments.length, 4);
      const k = slots(key),
        signature = copy(sig),
        bytes = copy(data);
      const a = algorithm(input, "signature");
      if (a.name === "ML-DSA-44" && a.context?.byteLength)
        fail("NotSupportedError", "ML-DSA-44 verification requires an empty context");
      const opt = params(a);
      opt.signature = signature;
      return ops.op_key_run(k.ref.handle, "verify", opt, bytes);
    }
    async deriveBits(input, key, length = null) {
      enter(this, arguments.length, 2);
      const k = slots(key),
        a = algorithm(input, "deriveBits");
      return buffer(
        await ops.op_key_run(
          k.ref.handle,
          "deriveBits",
          params(a, length == null ? null : c["unsigned long"](length)),
          a.salt ?? new p.Uint8Array(),
        ),
      );
    }
    async deriveKey(input, key, target, extractable, keyUsages) {
      enter(this, arguments.length, 5);
      const k = slots(key),
        a = algorithm(input, "deriveBits"),
        requested = usages(keyUsages);
      const dest = algorithm(target, "importKey");
      const length = keyLength(includes(aes, dest.name) ? algorithm(target, "generateKey") : dest);
      return makeKey(
        await ops.op_key_derive(
          k.ref.handle,
          params(a, length),
          a.salt ?? new p.Uint8Array(),
          keyRequest("raw", dest, !!extractable, requested),
        ),
      );
    }
    async wrapKey(format, key, wrappingKey, input) {
      enter(this, arguments.length, 4);
      format = keyFormat(format);
      const k = slots(wrappingKey),
        a = algorithm(input, "wrap");
      return buffer(await ops.op_key_wrap(k.ref.handle, params(a), slots(key).ref.handle, format));
    }
    async unwrapKey(format, wrapped, unwrappingKey, input, target, extractable, keyUsages) {
      enter(this, arguments.length, 7);
      format = keyFormat(format);
      const bytes = copy(wrapped),
        k = slots(unwrappingKey),
        a = algorithm(input, "wrap");
      const request = keyRequest(
        format,
        algorithm(target, "importKey"),
        !!extractable,
        usages(keyUsages),
      );
      return makeKey(await ops.op_key_unwrap(k.ref.handle, params(a), bytes, request));
    }
  }
  const subtle = idl.createBranded(SubtleCrypto);
  class Crypto {
    constructor() {
      idl.illegalConstructor();
    }
    get subtle() {
      idl.assertBranded(this, Crypto.prototype);
      return subtle;
    }
    randomUUID() {
      idl.assertBranded(this, Crypto.prototype);
      return ops.op_crypto_random_uuid();
    }
    getRandomValues(array) {
      idl.assertBranded(this, Crypto.prototype);
      idl.requiredArguments(arguments.length, 1, "Crypto.getRandomValues");
      c.ArrayBufferView(array);
      if (
        !includes(
          [
            "Uint8Array",
            "Uint8ClampedArray",
            "Int8Array",
            "Uint16Array",
            "Int16Array",
            "Uint32Array",
            "Int32Array",
            "BigInt64Array",
            "BigUint64Array",
          ],
          p.TypedArrayPrototypeGetSymbolToStringTag(array),
        )
      )
        fail("TypeMismatchError", "Expected an integer typed array");
      ops.op_crypto_get_random_values(view(array));
      return array;
    }
  }
  idl.configureInterface(Crypto);
  idl.configureInterface(CryptoKey);
  idl.configureInterface(SubtleCrypto);
  return { Crypto, CryptoKey, SubtleCrypto, crypto: idl.createBranded(Crypto) };
})();
