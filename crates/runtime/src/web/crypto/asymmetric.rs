//! WebCrypto usage checks and format selection for RSA and NIST-curve keys.

use super::export_key::{
    ExportKeyAlgorithm as ExportAlg, ExportKeyFormat, ExportKeyOptions, ExportKeyResult,
    op_crypto_export_key,
};
use super::import_key::{
    ImportKeyOptions as ImportAlg, ImportKeyResult, KeyData, op_crypto_import_key,
};
use super::shared::{EcNamedCurve, V8RawKeyData, data_error, not_supported_error};
use dd_v8::{JsBuffer, OpError, OpState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Deserialize, Clone, Copy, PartialEq)]
enum Family {
    #[serde(rename = "RSASSA-PKCS1-v1_5")]
    RsaSign,
    #[serde(rename = "RSA-PSS")]
    RsaPss,
    #[serde(rename = "RSA-OAEP")]
    RsaOaep,
    #[serde(rename = "ECDSA")]
    Ecdsa,
    #[serde(rename = "ECDH")]
    Ecdh,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Meta {
    name: Family,
    hash: Option<Hash>,
    named_curve: Option<EcNamedCurve>,
}

#[derive(Deserialize)]
struct Hash {
    name: String,
}

impl Meta {
    fn ec(&self) -> bool {
        matches!(self.name, Family::Ecdsa | Family::Ecdh)
    }
    fn curve(&self) -> Result<EcNamedCurve, OpError> {
        self.named_curve
            .ok_or_else(|| data_error("Missing namedCurve"))
    }
    fn import_alg(&self) -> Result<ImportAlg, OpError> {
        Ok(match self.name {
            Family::RsaSign => ImportAlg::RsassaPkcs1v15 {},
            Family::RsaPss => ImportAlg::RsaPss {},
            Family::RsaOaep => ImportAlg::RsaOaep {},
            Family::Ecdsa => ImportAlg::Ecdsa {
                named_curve: self.curve()?,
            },
            Family::Ecdh => ImportAlg::Ecdh {
                named_curve: self.curve()?,
            },
        })
    }
    fn export_alg(&self) -> Result<ExportAlg, OpError> {
        Ok(match self.name {
            Family::RsaSign => ExportAlg::RsassaPkcs1v15 {},
            Family::RsaPss => ExportAlg::RsaPss {},
            Family::RsaOaep => ExportAlg::RsaOaep {},
            Family::Ecdsa => ExportAlg::Ecdsa {
                named_curve: self.curve()?,
            },
            Family::Ecdh => ExportAlg::Ecdh {
                named_curve: self.curve()?,
            },
        })
    }
    fn jose(&self) -> Result<Option<String>, OpError> {
        if self.ec() {
            if self.name == Family::Ecdh {
                return Ok(None);
            }
            return Ok(Some(
                match self.curve()? {
                    EcNamedCurve::P256 => "ES256",
                    EcNamedCurve::P384 => "ES384",
                    EcNamedCurve::P521 => "ES512",
                }
                .into(),
            ));
        }
        let h = self
            .hash
            .as_ref()
            .and_then(|h| h.name.strip_prefix("SHA"))
            .ok_or_else(|| data_error("Missing RSA hash"))?;
        let bits = h.trim_start_matches('-');
        Ok(Some(match self.name {
            Family::RsaSign => format!("RS{bits}"),
            Family::RsaPss => format!("PS{bits}"),
            _ if bits == "1" => "RSA-OAEP".into(),
            _ if h.starts_with("3-") => format!("RSA-OAEP{h}"),
            _ => format!("RSA-OAEP-{bits}"),
        }))
    }
    fn permits(&self, private: bool, usage: &str) -> bool {
        match (self.name, private) {
            (Family::Ecdh, true) => matches!(usage, "deriveBits" | "deriveKey"),
            (Family::Ecdh, false) => false,
            (Family::RsaOaep, true) => matches!(usage, "decrypt" | "unwrapKey"),
            (Family::RsaOaep, false) => matches!(usage, "encrypt" | "wrapKey"),
            (_, true) => usage == "sign",
            (_, false) => usage == "verify",
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Request {
    algorithm: Meta,
    format: String,
    usages: Vec<String>,
    extractable: bool,
    jwk: Option<Value>,
}

fn get(jwk: &Value, member: &str) -> Result<String, OpError> {
    jwk[member]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| data_error(format!("Missing JWK member {member}")))
}

fn jwk_data(r: &Request, jwk: &Value, private: bool) -> Result<KeyData, OpError> {
    let a = &r.algorithm;
    let use_ = if matches!(a.name, Family::Ecdh | Family::RsaOaep) {
        "enc"
    } else {
        "sig"
    };
    if get(jwk, "kty")? != if a.ec() { "EC" } else { "RSA" }
        || r.extractable && jwk["ext"] == false
        || !r.usages.is_empty() && jwk["use"].as_str().is_some_and(|u| u != use_)
        || jwk["key_ops"].as_array().is_some_and(|ops| {
            r.usages
                .iter()
                .any(|u| !ops.iter().any(|v| v.as_str() == Some(u)))
        })
        || (jwk["alg"].is_string()
            && a.name != Family::Ecdh
            && a.jose()?.as_deref() != jwk["alg"].as_str())
    {
        return Err(data_error(
            "JWK does not match the requested algorithm or usages",
        ));
    }
    if a.ec() {
        if serde_json::from_value::<EcNamedCurve>(jwk["crv"].clone()).ok() != Some(a.curve()?) {
            return Err(data_error("JWK curve does not match namedCurve"));
        }
        let x = get(jwk, "x")?;
        let y = get(jwk, "y")?;
        if private {
            Ok(KeyData::JwkPrivateEc {
                x,
                y,
                d: get(jwk, "d")?,
            })
        } else {
            Ok(KeyData::JwkPublicEc { x, y })
        }
    } else {
        let n = get(jwk, "n")?;
        let e = get(jwk, "e")?;
        if private {
            if !jwk["oth"].is_null() {
                return Err(not_supported_error("Multi-prime RSA keys are unsupported"));
            }
            Ok(KeyData::JwkPrivateRsa {
                n,
                e,
                d: get(jwk, "d")?,
                p: get(jwk, "p")?,
                q: get(jwk, "q")?,
                dp: get(jwk, "dp")?,
                dq: get(jwk, "dq")?,
                qi: get(jwk, "qi")?,
            })
        } else {
            Ok(KeyData::JwkPublicRsa { n, e })
        }
    }
}

pub(super) fn op_crypto_import_asymmetric(
    state: &mut OpState,
    r: Request,
    raw: Option<JsBuffer>,
) -> Result<ImportKeyResult, OpError> {
    let private = r.format == "pkcs8" || r.jwk.as_ref().is_some_and(|j| j["d"].is_string());
    if r.usages.iter().any(|u| !r.algorithm.permits(private, u)) {
        return Err(OpError::custom(
            "DOMExceptionSyntaxError",
            "Invalid key usage",
        ));
    }
    let required = || data_error("Missing key data");
    let data = match r.format.as_str() {
        "spki" => KeyData::Spki(raw.ok_or_else(required)?),
        "pkcs8" => KeyData::Pkcs8(raw.ok_or_else(required)?),
        "raw" if r.algorithm.ec() => KeyData::Raw(raw.ok_or_else(required)?),
        "jwk" => jwk_data(&r, r.jwk.as_ref().ok_or_else(required)?, private)?,
        _ => return Err(not_supported_error("Unsupported key format")),
    };
    Ok(op_crypto_import_key(
        state,
        r.algorithm.import_alg()?,
        data,
    )?)
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Encoded {
    Bytes(ExportKeyResult),
    Jwk(Value),
}

pub(super) fn op_crypto_export_asymmetric(
    state: &mut OpState,
    r: Request,
    key: V8RawKeyData,
    private: bool,
) -> Result<Encoded, OpError> {
    let format = match r.format.as_str() {
        "raw" if !private && r.algorithm.ec() => ExportKeyFormat::Raw,
        "spki" if !private => ExportKeyFormat::Spki,
        "pkcs8" if private => ExportKeyFormat::Pkcs8,
        "jwk" if private => ExportKeyFormat::JwkPrivate,
        "jwk" => ExportKeyFormat::JwkPublic,
        "raw" if !r.algorithm.ec() => {
            return Err(not_supported_error("Unsupported RSA key format"));
        }
        _ => {
            return Err(OpError::custom(
                "DOMExceptionInvalidAccessError",
                "Key type does not match export format",
            ));
        }
    };
    let result = op_crypto_export_key(
        state,
        ExportKeyOptions {
            format,
            algorithm: r.algorithm.export_alg()?,
        },
        key,
    )?;
    if r.format != "jwk" {
        return Ok(Encoded::Bytes(result));
    }
    let mut jwk = serde_json::to_value(result).map_err(|e| data_error(e.to_string()))?;
    jwk["ext"] = r.extractable.into();
    jwk["key_ops"] = r.usages.into();
    jwk["kty"] = if r.algorithm.ec() { "EC" } else { "RSA" }.into();
    if r.algorithm.ec() {
        jwk["crv"] =
            serde_json::to_value(r.algorithm.curve()?).map_err(|e| data_error(e.to_string()))?;
    }
    if let Some(alg) = r.algorithm.jose()? {
        jwk["alg"] = alg.into();
    }
    Ok(Encoded::Jwk(jwk))
}
