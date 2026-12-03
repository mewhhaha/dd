//! Per-isolate WebCrypto keys. Only explicit exports and portable structured
//! clones encode material. Normal operations resolve the handle and its policy.
use super::*;
use crate::ops::HandleTable;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dd_v8::serde_v8::{from_wire, to_wire};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_bytes::ByteBuf;
use serde_json::Value;
use shared::{RustRawKeyData, data_error};

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Hash {
    name: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Meta {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    hash: Option<Hash>,
    #[serde(skip_serializing_if = "Option::is_none")]
    length: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    named_curve: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    modulus_length: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    public_exponent: Option<ByteBuf>,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Secret,
    Private,
    Public,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Policy {
    key_type: Kind,
    algorithm: Meta,
    usages: Vec<String>,
    extractable: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct StoredKey {
    #[serde(flatten)]
    policy: Policy,
    #[serde(with = "serde_bytes")]
    bytes: Vec<u8>,
}

pub(crate) type CryptoKeys = Rc<RefCell<HandleTable<Rc<StoredKey>>>>;

fn keys(state: &mut OpState) -> CryptoKeys {
    if !state.has::<CryptoKeys>() {
        state.put(CryptoKeys::default());
    }
    state.borrow::<CryptoKeys>().clone()
}

#[derive(Serialize)]
pub(super) struct Descriptor {
    #[serde(flatten)]
    policy: Policy,
    handle: u32,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct KeyRequest {
    algorithm: Meta,
    usages: Vec<String>,
    extractable: bool,
    format: String,
    jwk: Option<Value>,
}

impl KeyRequest {
    fn policy(self, key_type: Kind) -> Policy {
        Policy {
            algorithm: self.algorithm,
            key_type,
            usages: self.usages,
            extractable: self.extractable,
        }
    }
}

fn syntax() -> OpError {
    OpError::custom("DOMExceptionSyntaxError", "Invalid key usage")
}
fn denied() -> OpError {
    OpError::custom(
        "DOMExceptionInvalidAccessError",
        "Key does not permit this operation",
    )
}

fn allowed(name: &str, kind: Kind) -> &'static [&'static str] {
    use Kind::*;
    match (name, kind) {
        ("HMAC", Secret) => &["sign", "verify"],
        ("HKDF" | "PBKDF2", Secret) | ("ECDH" | "X25519" | "X448", Private) => {
            &["deriveBits", "deriveKey"]
        }
        ("AES-KW", Secret) => &["wrapKey", "unwrapKey"],
        ("AES-CBC" | "AES-CTR" | "AES-GCM" | "AES-OCB" | "ChaCha20-Poly1305", Secret) => {
            &["encrypt", "decrypt", "wrapKey", "unwrapKey"]
        }
        ("RSA-OAEP", Private) => &["decrypt", "unwrapKey"],
        ("RSA-OAEP", Public) => &["encrypt", "wrapKey"],
        ("ECDSA" | "RSA-PSS" | "RSASSA-PKCS1-v1_5" | "Ed25519", Private) => &["sign"],
        ("ECDSA" | "RSA-PSS" | "RSASSA-PKCS1-v1_5" | "Ed25519" | "ML-DSA-44", Public) => {
            &["verify"]
        }
        _ => &[],
    }
}

fn save(table: &CryptoKeys, policy: Policy, bytes: Vec<u8>) -> Result<Descriptor, OpError> {
    let allowed = allowed(&policy.algorithm.name, policy.key_type);
    if (policy.key_type != Kind::Public && policy.usages.is_empty())
        || policy.usages.iter().any(|u| !allowed.contains(&u.as_str()))
    {
        return Err(syntax());
    }
    let handle = table.borrow_mut().insert(Rc::new(StoredKey {
        policy: policy.clone(),
        bytes,
    }));
    Ok(Descriptor { policy, handle })
}
fn get(table: &CryptoKeys, handle: u32) -> Result<Rc<StoredKey>, OpError> {
    table.borrow().get(handle).cloned().ok_or_else(denied)
}

impl StoredKey {
    fn permit(&self, algorithm: &str, usage: &str) -> Result<(), OpError> {
        if self.policy.algorithm.name == algorithm && self.policy.usages.iter().any(|u| u == usage)
        {
            Ok(())
        } else {
            Err(denied())
        }
    }
    fn raw(&self) -> V8RawKeyData {
        let bytes = self.bytes.clone().into();
        match self.policy.key_type {
            Kind::Secret => V8RawKeyData::Secret(bytes),
            Kind::Public => V8RawKeyData::Public(bytes),
            Kind::Private => V8RawKeyData::Private(bytes),
        }
    }
}

fn convert<T: DeserializeOwned>(value: &impl Serialize) -> Result<T, OpError> {
    Ok(from_wire(&to_wire(value)?)?)
}

fn asymmetric(name: &str) -> bool {
    matches!(
        name,
        "ECDSA" | "ECDH" | "RSASSA-PKCS1-v1_5" | "RSA-PSS" | "RSA-OAEP"
    )
}
fn octet_pair(name: &str) -> bool {
    matches!(name, "Ed25519" | "X25519" | "X448")
}

#[derive(Serialize)]
struct CurveRequest<'a> {
    #[serde(flatten)]
    request: &'a KeyRequest,
    curve: &'a str,
    private: bool,
}

fn import_ml_dsa_public(request: &KeyRequest, raw: Option<JsBuffer>) -> Result<Vec<u8>, OpError> {
    let invalid = || data_error("Invalid ML-DSA-44 public key");
    let bytes = match request.format.as_str() {
        "raw-public" => raw.ok_or_else(invalid)?.to_vec(),
        "jwk" => {
            let jwk = request
                .jwk
                .as_ref()
                .and_then(Value::as_object)
                .ok_or_else(invalid)?;
            if jwk.get("kty").and_then(Value::as_str) != Some("AKP")
                || jwk
                    .get("alg")
                    .is_some_and(|alg| alg.as_str() != Some("ML-DSA-44"))
                || jwk.contains_key("priv")
                || jwk.contains_key("d")
                || (request.extractable && jwk.get("ext").and_then(Value::as_bool) == Some(false))
                || (!request.usages.is_empty()
                    && jwk
                        .get("use")
                        .is_some_and(|value| value.as_str() != Some("sig")))
            {
                return Err(invalid());
            }
            if let Some(ops) = jwk.get("key_ops") {
                let ops = ops.as_array().ok_or_else(invalid)?;
                if ops.len() > 1
                    || ops.iter().any(|op| op.as_str() != Some("verify"))
                    || (!request.usages.is_empty() && ops.is_empty())
                {
                    return Err(invalid());
                }
            }
            URL_SAFE_NO_PAD
                .decode(jwk.get("pub").and_then(Value::as_str).ok_or_else(invalid)?)
                .map_err(|_| invalid())?
        }
        _ => return Err(not_supported()),
    };
    if bytes.len() != 1312 {
        return Err(invalid());
    }
    Ok(bytes)
}

fn import(
    state: &mut OpState,
    table: &CryptoKeys,
    mut request: KeyRequest,
    raw: Option<JsBuffer>,
) -> Result<Descriptor, OpError> {
    let name = &request.algorithm.name;
    if name == "ML-DSA-44" {
        let bytes = import_ml_dsa_public(&request, raw)?;
        return save(table, request.policy(Kind::Public), bytes);
    }
    let (kind, bytes) = if octet_pair(name) {
        let opts = convert(&CurveRequest {
            request: &request,
            curve: name,
            private: false,
        })?;
        let key = op_crypto_import_okp(state, opts, raw)?;
        (
            if key.private {
                Kind::Private
            } else {
                Kind::Public
            },
            key.data,
        )
    } else if asymmetric(name) {
        let result = op_crypto_import_asymmetric(state, convert(&request)?, raw)?;
        let raw = match result {
            import_key::ImportKeyResult::Rsa {
                raw_data,
                modulus_length,
                public_exponent,
            } => {
                request.algorithm.modulus_length = Some(modulus_length);
                request.algorithm.public_exponent = Some(ByteBuf::from(public_exponent.to_vec()));
                raw_data
            }
            import_key::ImportKeyResult::Ec { raw_data } => raw_data,
        };
        match raw {
            RustRawKeyData::Private(b) => (Kind::Private, b),
            RustRawKeyData::Public(b) => (Kind::Public, b),
        }
    } else {
        let key = op_crypto_import_secret(state, convert(&request)?, raw)?;
        if name == "HMAC" || name.starts_with("AES-") {
            request.algorithm.length = Some(key.length);
        }
        (Kind::Secret, key.data)
    };
    save(table, request.policy(kind), bytes.to_vec())
}

pub(super) fn op_key_import(
    state: &mut OpState,
    request: KeyRequest,
    raw: Option<JsBuffer>,
) -> Result<Descriptor, OpError> {
    let table = keys(state);
    import(state, &table, request, raw)
}

#[derive(Serialize)]
#[serde(untagged, rename_all = "camelCase")]
pub(super) enum Generated {
    Single(Descriptor),
    #[serde(rename_all = "camelCase")]
    Pair {
        public_key: Descriptor,
        private_key: Descriptor,
    },
}

pub(super) async fn op_key_generate(
    state: Rc<RefCell<OpState>>,
    mut request: KeyRequest,
) -> Result<Generated, OpError> {
    use generate_key::GenerateKeyOptions as Gen;
    let table = keys(&mut state.borrow_mut());
    let meta = &request.algorithm;
    let name = meta.name.as_str();
    let pair = asymmetric(name) || octet_pair(name);
    let private_kind = if pair { Kind::Private } else { Kind::Secret };
    let private = allowed(name, private_kind);
    let public = allowed(name, Kind::Public);
    if !request.usages.iter().any(|s| private.contains(&s.as_str()))
        || request
            .usages
            .iter()
            .any(|s| !private.contains(&s.as_str()) && !public.contains(&s.as_str()))
    {
        return Err(syntax());
    }
    let (material, pub_material) = if octet_pair(name) {
        let mut state = state.borrow_mut();
        let (priv_key, pub_key) = match name {
            "Ed25519" => op_crypto_generate_ed25519_keypair(&mut state)
                .ok_or_else(|| operation_error("Key generation failed"))?,
            "X25519" => op_crypto_generate_x25519_keypair(&mut state),
            _ => op_crypto_generate_x448_keypair(&mut state),
        };
        (priv_key, Some(pub_key))
    } else {
        let missing = || data_error("Missing key generation parameter");
        let opt = match name {
            "HMAC" => Gen::Hmac {
                hash: convert(&meta.hash.as_ref().ok_or_else(missing)?.name)?,
                length: meta.length,
            },
            "ECDSA" | "ECDH" => Gen::Ec {
                named_curve: convert(meta.named_curve.as_ref().ok_or_else(missing)?)?,
            },
            _ if asymmetric(name) => Gen::Rsa {
                modulus_length: meta
                    .modulus_length
                    .ok_or_else(missing)?
                    .try_into()
                    .map_err(|_| missing())?,
                public_exponent: meta.public_exponent.as_ref().ok_or_else(missing)?.to_vec(),
            },
            _ => Gen::Aes {
                length: meta.length.ok_or_else(missing)?,
            },
        };
        let material = op_crypto_generate_key(state.clone(), opt).await?;
        if !pair {
            request.algorithm.length = Some(material.len() * 8);
            return Ok(Generated::Single(save(
                &table,
                request.policy(private_kind),
                material.to_vec(),
            )?));
        }
        (material, None)
    };
    let mut public_request = request.clone();
    public_request.format = "spki".into();
    public_request.extractable = true;
    public_request
        .usages
        .retain(|s| public.contains(&s.as_str()));
    request.usages.retain(|s| private.contains(&s.as_str()));
    let public_key = if let Some(bytes) = pub_material {
        save(&table, public_request.policy(Kind::Public), bytes.to_vec())?
    } else {
        let mut state = state.borrow_mut();
        let spki = op_crypto_export_asymmetric(
            &mut state,
            convert(&public_request)?,
            V8RawKeyData::Private(material.to_vec().into()),
            false,
        )?;
        let asymmetric::Encoded::Bytes(export_key::ExportKeyResult::Spki(bytes)) = spki else {
            return Err(data_error("Expected public SPKI"));
        };
        import(
            &mut state,
            &table,
            public_request,
            Some(bytes.to_vec().into()),
        )?
    };
    Ok(Generated::Pair {
        public_key,
        private_key: save(&table, request.policy(Kind::Private), material.to_vec())?,
    })
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Exported {
    Bytes(ToJsBuffer),
    Jwk(Value),
}

fn export(state: &mut OpState, key: &StoredKey, format: String) -> Result<Exported, OpError> {
    if !key.policy.extractable {
        return Err(denied());
    }
    let request = KeyRequest {
        format,
        extractable: true,
        usages: key.policy.usages.clone(),
        algorithm: key.policy.algorithm.clone(),
        jwk: None,
    };
    let name = &request.algorithm.name;
    if name == "ML-DSA-44" {
        return match request.format.as_str() {
            "raw-public" => Ok(Exported::Bytes(key.bytes.clone().into())),
            "jwk" => Ok(Exported::Jwk(serde_json::json!({
                "kty": "AKP",
                "alg": "ML-DSA-44",
                "pub": URL_SAFE_NO_PAD.encode(&key.bytes),
                "ext": true,
                "key_ops": key.policy.usages,
            }))),
            _ => Err(not_supported()),
        };
    }
    let private = key.policy.key_type == Kind::Private;
    if octet_pair(name) {
        let out = op_crypto_export_okp(
            state,
            convert(&CurveRequest {
                request: &request,
                curve: name,
                private,
            })?,
            key.bytes.clone().into(),
        )?;
        return Ok(match out {
            okp::Exported::Bytes(b) => Exported::Bytes(b),
            okp::Exported::Jwk(j) => {
                Exported::Jwk(serde_json::to_value(j).map_err(|e| data_error(e.to_string()))?)
            }
        });
    }
    if asymmetric(name) {
        return Ok(
            match op_crypto_export_asymmetric(state, convert(&request)?, key.raw(), private)? {
                asymmetric::Encoded::Bytes(
                    export_key::ExportKeyResult::Spki(b)
                    | export_key::ExportKeyResult::Raw(b)
                    | export_key::ExportKeyResult::Pkcs8(b),
                ) => Exported::Bytes(b),
                asymmetric::Encoded::Jwk(j) => Exported::Jwk(j),
                _ => return Err(data_error("Unexpected key encoding")),
            },
        );
    }
    match request.format.as_str() {
        "raw" => Ok(Exported::Bytes(key.bytes.clone().into())),
        "jwk" => {
            let j = op_crypto_export_secret_jwk(
                state,
                convert(&request.algorithm)?,
                request.usages,
                key.bytes.clone().into(),
            )?;
            Ok(Exported::Jwk(
                serde_json::to_value(j).map_err(|e| data_error(e.to_string()))?,
            ))
        }
        _ => Err(not_supported()),
    }
}

pub(super) fn op_key_export(
    state: &mut OpState,
    id: u32,
    format: String,
) -> Result<Exported, OpError> {
    let key = get(&keys(state), id)?;
    export(state, &key, format)
}

pub(super) fn op_key_drop(state: &mut OpState, id: u32) {
    keys(state).borrow_mut().remove(id);
}
pub(super) fn op_key_serialize(state: &mut OpState, id: u32) -> Result<StoredKey, OpError> {
    let key = get(&keys(state), id)?;
    Ok(StoredKey {
        policy: key.policy.clone(),
        bytes: key.bytes.clone(),
    })
}
pub(super) fn op_key_restore(state: &mut OpState, key: StoredKey) -> Result<Descriptor, OpError> {
    save(&keys(state), key.policy, key.bytes)
}

#[derive(Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct Parameters {
    algorithm: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    length: Option<usize>,
    iv: Option<ByteBuf>,
    additional_data: Option<ByteBuf>,
    counter: Option<ByteBuf>,
    label: Option<ByteBuf>,
    tag_length: Option<u8>,
    ctr_length: Option<u8>,
    key_length: Option<usize>,
    salt_length: Option<u32>,
    named_curve: Option<String>,
    iterations: Option<u32>,
    info: Option<ByteBuf>,
    signature: Option<ByteBuf>,
    peer: Option<u32>,
}

#[derive(Serialize)]
struct Raw<'a> {
    #[serde(rename = "type")]
    kind: Kind,
    #[serde(with = "serde_bytes")]
    data: &'a [u8],
}
impl StoredKey {
    fn view(&self) -> Raw<'_> {
        Raw {
            kind: self.policy.key_type,
            data: &self.bytes,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Inputs<'a> {
    #[serde(flatten)]
    params: &'a Parameters,
    key: Raw<'a>,
    public_key: Option<Raw<'a>>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Output {
    Bytes(ToJsBuffer),
    Verified(bool),
}
impl Output {
    fn bytes(self) -> Result<ToJsBuffer, OpError> {
        match self {
            Self::Bytes(b) => Ok(b),
            _ => Err(operation_error("Expected key operation bytes")),
        }
    }
}

async fn run(
    state: Rc<RefCell<OpState>>,
    id: u32,
    usage: &str,
    mut params: Parameters,
    data: JsBuffer,
) -> Result<Output, OpError> {
    let table = keys(&mut state.borrow_mut());
    let key = get(&table, id)?;
    let meta = &key.policy.algorithm;
    key.permit(&params.algorithm, usage)?;
    match meta.name.as_str() {
        "AES-CTR"
            if !matches!(params.ctr_length, Some(1..=128))
                || params.counter.as_ref().is_none_or(|b| b.len() != 16) =>
        {
            return Err(operation_error("Invalid AES counter"));
        }
        "AES-GCM" | "AES-OCB"
            if !matches!(
                params.tag_length,
                Some(32 | 64 | 96 | 104 | 112 | 120 | 128)
            ) || (matches!(usage, "decrypt" | "unwrapKey")
                && data.len() < usize::from(params.tag_length.unwrap()) / 8) =>
        {
            return Err(operation_error("Invalid authentication tag"));
        }
        "PBKDF2" | "HKDF"
            if params.length.is_none_or(|n| n == 0 || !n.is_multiple_of(8))
                || params.iterations == Some(0) =>
        {
            return Err(operation_error(
                "Invalid derivation length or iteration count",
            ));
        }
        _ => {}
    }
    let peer = params.peer.map(|id| get(&table, id)).transpose()?;
    if let Some(peer) = &peer
        && (key.policy.key_type != Kind::Private
            || peer.policy.key_type != Kind::Public
            || peer.policy.algorithm.name != meta.name
            || peer.policy.algorithm.named_curve != meta.named_curve)
    {
        return Err(denied());
    }
    if let Some(hash) = &meta.hash {
        params.hash = Some(hash.name.clone());
    }
    params.named_curve = meta.named_curve.clone();
    if usage == "encrypt" || usage == "decrypt" || usage == "wrapKey" || usage == "unwrapKey" {
        params.length = meta.length;
        params.key_length = meta.length;
    }
    let bits = params.length;
    if matches!(usage, "deriveBits" | "deriveKey") && bits.is_none() {
        params.length = Some(0);
    }
    let input = Inputs {
        params: &params,
        key: key.view(),
        public_key: peer.as_deref().map(StoredKey::view),
    };
    let name = meta.name.as_str();
    let result = match usage {
        "verify" if name == "ML-DSA-44" => {
            let signature = params.signature.as_deref().ok_or_else(denied)?;
            let valid = aws_lc_rs::signature::UnparsedPublicKey::new(
                &aws_lc_rs::signature::ML_DSA_44,
                &key.bytes,
            )
            .verify(&data, signature)
            .is_ok();
            return Ok(Output::Verified(valid));
        }
        "verify" if name == "Ed25519" => {
            return Ok(Output::Verified(op_crypto_verify_ed25519(
                &mut state.borrow_mut(),
                key.bytes.clone().into(),
                data,
                params.signature.ok_or_else(denied)?.into_vec().into(),
            )));
        }
        "sign" if name == "Ed25519" => {
            op_crypto_sign_ed25519(&mut state.borrow_mut(), key.bytes.clone().into(), data)
                .ok_or_else(|| operation_error("Signing failed"))?
        }
        "verify" => {
            return Ok(Output::Verified(
                op_crypto_verify_key(state, convert(&input)?, data).await?,
            ));
        }
        "sign" => op_crypto_sign_key(state, convert(&input)?, data).await?,
        "wrapKey" if name == "AES-KW" => {
            op_crypto_wrap_key(&mut state.borrow_mut(), convert(&input)?, data)?
        }
        "unwrapKey" if name == "AES-KW" => {
            op_crypto_unwrap_key(&mut state.borrow_mut(), convert(&input)?, data)?
        }
        "encrypt" | "wrapKey" => op_crypto_encrypt(state, convert(&input)?, data).await?,
        "decrypt" | "unwrapKey" => op_crypto_decrypt(state, convert(&input)?, data).await?,
        "deriveKey" | "deriveBits" => {
            let out = if matches!(name, "X25519" | "X448") {
                let peer = peer.as_ref().ok_or_else(denied)?;
                let derive = if name == "X448" {
                    op_crypto_derive_bits_x448
                } else {
                    op_crypto_derive_bits_x25519
                };
                derive(
                    &mut state.borrow_mut(),
                    key.bytes.clone().into(),
                    peer.bytes.clone().into(),
                )
                .ok_or_else(|| operation_error("Invalid derived secret"))?
            } else {
                op_crypto_derive_bits(state, convert(&input)?, Some(data)).await?
            };
            if let Some(bits) = bits {
                if bits > out.len() * 8 {
                    return Err(operation_error("Invalid derived secret length"));
                }
                if bits != out.len() * 8 {
                    let mut bytes = out[..bits.div_ceil(8)].to_vec();
                    if !bits.is_multiple_of(8) {
                        *bytes.last_mut().unwrap() &= 255 << (8 - bits % 8);
                    }
                    return Ok(Output::Bytes(bytes.into()));
                }
            }
            out
        }
        _ => return Err(denied()),
    };
    Ok(Output::Bytes(result))
}

pub(super) async fn op_key_run(
    state: Rc<RefCell<OpState>>,
    id: u32,
    usage: String,
    params: Parameters,
    data: JsBuffer,
) -> Result<Output, OpError> {
    if !matches!(
        usage.as_str(),
        "sign" | "verify" | "encrypt" | "decrypt" | "deriveBits"
    ) {
        return Err(denied());
    }
    run(state, id, &usage, params, data).await
}

pub(super) async fn op_key_derive(
    state: Rc<RefCell<OpState>>,
    id: u32,
    params: Parameters,
    salt: JsBuffer,
    target: KeyRequest,
) -> Result<Descriptor, OpError> {
    let table = keys(&mut state.borrow_mut());
    let bits = run(state.clone(), id, "deriveKey", params, salt)
        .await?
        .bytes()?;
    import(
        &mut state.borrow_mut(),
        &table,
        target,
        Some(bits.to_vec().into()),
    )
}

pub(super) async fn op_key_wrap(
    state: Rc<RefCell<OpState>>,
    id: u32,
    params: Parameters,
    other: u32,
    format: String,
) -> Result<ToJsBuffer, OpError> {
    let table = keys(&mut state.borrow_mut());
    let key = get(&table, other)?;
    get(&table, id)?.permit(&params.algorithm, "wrapKey")?;
    let data = match export(&mut state.borrow_mut(), &key, format)? {
        Exported::Bytes(b) => b.to_vec(),
        Exported::Jwk(j) => serde_json::to_vec(&j).map_err(|e| data_error(e.to_string()))?,
    };
    run(state, id, "wrapKey", params, data.into())
        .await?
        .bytes()
}

pub(super) async fn op_key_unwrap(
    state: Rc<RefCell<OpState>>,
    id: u32,
    params: Parameters,
    data: JsBuffer,
    mut target: KeyRequest,
) -> Result<Descriptor, OpError> {
    let table = keys(&mut state.borrow_mut());
    let plain = run(state.clone(), id, "unwrapKey", params, data)
        .await?
        .bytes()?;
    let raw = if target.format == "jwk" {
        target.jwk =
            Some(serde_json::from_slice(&plain).map_err(|_| data_error("Invalid wrapped JWK"))?);
        None
    } else {
        Some(plain.to_vec().into())
    };
    import(&mut state.borrow_mut(), &table, target, raw)
}
