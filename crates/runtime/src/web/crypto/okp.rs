//! RFC 8410 binary containers and RFC 8037 octet key pairs for WebCrypto.

use super::shared::{data_error, not_supported_error, operation_error};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use dd_v8::{JsBuffer, OpError, OpState, ToJsBuffer};
use elliptic_curve::pkcs8::PrivateKeyInfoRef;
use serde::{Deserialize, Serialize};
use spki::der::{
    Decode, Encode,
    asn1::{BitString, OctetStringRef},
};

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
pub(super) enum Curve {
    Ed25519,
    X25519,
    X448,
}

impl Curve {
    fn oid(self) -> const_oid::ObjectIdentifier {
        match self {
            Self::Ed25519 => super::ed25519::ED25519_OID,
            Self::X25519 => super::x25519::X25519_OID,
            Self::X448 => super::x448::X448_OID,
        }
    }

    fn length(self) -> usize {
        if self == Self::X448 { 56 } else { 32 }
    }

    fn public(self, private: &[u8]) -> Result<Vec<u8>, OpError> {
        match self {
            Self::Ed25519 => Ed25519KeyPair::from_seed_unchecked(private)
                .map(|pair| pair.public_key().as_ref().to_vec())
                .map_err(|_| data_error("Invalid Ed25519 private key")),
            Self::X25519 => {
                let seed = private
                    .try_into()
                    .map_err(|_| data_error("Invalid X25519 private key"))?;
                Ok(x25519_dalek::x25519(seed, x25519_dalek::X25519_BASEPOINT_BYTES).to_vec())
            }
            Self::X448 => {
                let seed: &[u8; 56] = private
                    .try_into()
                    .map_err(|_| data_error("Invalid X448 private key"))?;
                Ok(super::x448::public_key(seed).to_vec())
            }
        }
    }
}

#[derive(Deserialize)]
pub(super) struct OkpImport {
    curve: Curve,
    format: String,
    usages: Vec<String>,
    extractable: bool,
    jwk: Option<serde_json::Value>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Jwk {
    kty: String,
    crv: Curve,
    x: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    d: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    r#use: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    alg: Option<String>,
    key_ops: Option<Vec<String>>,
    ext: Option<bool>,
}

#[derive(Serialize)]
pub(super) struct Imported {
    pub(super) private: bool,
    pub(super) data: ToJsBuffer,
}

fn decode_der(curve: Curve, data: &[u8], private: bool) -> Option<Vec<u8>> {
    let (id, bytes) = if private {
        let info = PrivateKeyInfoRef::from_der(data).ok()?;
        let inner = <&OctetStringRef>::from_der(info.private_key.as_bytes()).ok()?;
        (info.algorithm, inner.as_bytes())
    } else {
        let info = spki::SubjectPublicKeyInfoRef::try_from(data).ok()?;
        (info.algorithm, info.subject_public_key.as_bytes()?)
    };
    (id.oid == curve.oid() && id.parameters.is_none() && bytes.len() == curve.length())
        .then(|| bytes.to_vec())
}

fn invalid_key() -> OpError {
    data_error("Invalid octet key pair")
}

pub(super) fn op_crypto_import_okp(
    _state: &mut OpState,
    opts: OkpImport,
    raw: Option<JsBuffer>,
) -> Result<Imported, OpError> {
    let jwk = opts
        .jwk
        .map(serde_json::from_value::<Jwk>)
        .transpose()
        .map_err(|_| invalid_key())?;
    let private = opts.format == "pkcs8" || jwk.as_ref().is_some_and(|j| j.d.is_some());
    let allowed: &[&str] = match (opts.curve, private) {
        (Curve::Ed25519, true) => &["sign"],
        (Curve::Ed25519, false) => &["verify"],
        (_, true) => &["deriveKey", "deriveBits"],
        (_, false) => &[],
    };
    if opts.usages.iter().any(|u| !allowed.contains(&u.as_str())) {
        return Err(OpError::custom(
            "DOMExceptionSyntaxError",
            "Invalid key usage",
        ));
    }
    let data = match opts.format.as_str() {
        "raw" => raw.ok_or_else(invalid_key)?.into_vec(),
        "spki" | "pkcs8" => decode_der(opts.curve, &raw.ok_or_else(invalid_key)?, private)
            .ok_or_else(invalid_key)?,
        "jwk" => {
            let j = jwk.ok_or_else(invalid_key)?;
            let use_ = if opts.curve == Curve::Ed25519 {
                "sig"
            } else {
                "enc"
            };
            if j.kty != "OKP"
                || j.crv != opts.curve
                || opts.extractable && j.ext == Some(false)
                || !opts.usages.is_empty() && j.r#use.as_deref().is_some_and(|u| u != use_)
                || j.key_ops
                    .as_ref()
                    .is_some_and(|ops| opts.usages.iter().any(|u| !ops.contains(u)))
                || opts.curve == Curve::Ed25519
                    && j.alg
                        .as_deref()
                        .is_some_and(|alg| !matches!(alg, "EdDSA" | "Ed25519"))
            {
                return Err(invalid_key());
            }
            let public = URL_SAFE_NO_PAD.decode(j.x).map_err(|_| invalid_key())?;
            if let Some(d) = j.d {
                let secret = URL_SAFE_NO_PAD.decode(d).map_err(|_| invalid_key())?;
                if opts.curve.public(&secret)? != public {
                    return Err(invalid_key());
                }
                secret
            } else {
                public
            }
        }
        _ => return Err(not_supported_error("Unsupported octet key format")),
    };
    if data.len() != opts.curve.length() {
        return Err(invalid_key());
    }
    Ok(Imported {
        private,
        data: data.into(),
    })
}

#[derive(Deserialize)]
pub(super) struct OkpExport {
    curve: Curve,
    format: String,
    private: bool,
    usages: Vec<String>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Exported {
    Bytes(ToJsBuffer),
    Jwk(Jwk),
}

pub(super) fn op_crypto_export_okp(
    _state: &mut OpState,
    opts: OkpExport,
    key: JsBuffer,
) -> Result<Exported, OpError> {
    let curve = opts.curve;
    if key.len() != curve.length() {
        return Err(invalid_key());
    }
    let id = spki::AlgorithmIdentifierRef {
        oid: curve.oid(),
        parameters: None,
    };
    let der_error = |e: spki::der::Error| operation_error(e.to_string());
    let bytes = match opts.format.as_str() {
        "raw" if !opts.private => key.into_vec(),
        "spki" if !opts.private => spki::SubjectPublicKeyInfo {
            algorithm: id,
            subject_public_key: BitString::from_bytes(&key).map_err(der_error)?,
        }
        .to_der()
        .map_err(der_error)?,
        "pkcs8" if opts.private => {
            let inner = OctetStringRef::new(&key)
                .map_err(der_error)?
                .to_der()
                .map_err(der_error)?;
            PrivateKeyInfoRef::new(id, OctetStringRef::new(&inner).map_err(der_error)?)
                .to_der()
                .map_err(der_error)?
        }
        "jwk" => {
            let public = if opts.private {
                curve.public(&key)?
            } else {
                key.to_vec()
            };
            return Ok(Exported::Jwk(Jwk {
                kty: "OKP".into(),
                crv: curve,
                x: URL_SAFE_NO_PAD.encode(public),
                d: opts.private.then(|| URL_SAFE_NO_PAD.encode(&key)),
                r#use: None,
                alg: None,
                ext: Some(true),
                key_ops: Some(opts.usages),
            }));
        }
        "raw" | "spki" | "pkcs8" => {
            return Err(OpError::custom(
                "DOMExceptionInvalidAccessError",
                "Key type does not match export format",
            ));
        }
        _ => return Err(not_supported_error("Unsupported octet key format")),
    };
    Ok(Exported::Bytes(bytes.into()))
}
