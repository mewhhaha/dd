//! WebCrypto admission and JWK encoding for symmetric and derivation keys.

use super::shared::{data_error, not_supported_error};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use dd_v8::{JsBuffer, OpError, OpState, ToJsBuffer};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub(super) struct SecretAlgorithm {
    name: String,
    length: Option<usize>,
    hash: Option<HashName>,
}

#[derive(Deserialize)]
struct HashName {
    name: String,
}

#[derive(Deserialize)]
pub(super) struct SecretJwk {
    kty: Option<String>,
    k: Option<String>,
    alg: Option<String>,
    r#use: Option<String>,
    key_ops: Option<Vec<String>>,
    ext: Option<bool>,
}

#[derive(Deserialize)]
pub(super) struct ImportSecret {
    algorithm: SecretAlgorithm,
    usages: Vec<String>,
    extractable: bool,
    format: String,
    jwk: Option<SecretJwk>,
}

#[derive(Serialize)]
pub(super) struct Secret {
    pub(super) length: usize,
    pub(super) data: ToJsBuffer,
}

fn syntax_error(message: &str) -> OpError {
    OpError::custom("DOMExceptionSyntaxError", message)
}

fn usage_allowed(name: &str, usage: &str) -> bool {
    match name {
        "HMAC" => matches!(usage, "sign" | "verify"),
        "HKDF" | "PBKDF2" => matches!(usage, "deriveBits" | "deriveKey"),
        "AES-KW" => matches!(usage, "wrapKey" | "unwrapKey"),
        "AES-CTR" | "AES-CBC" | "AES-GCM" | "AES-OCB" | "ChaCha20-Poly1305" => {
            matches!(usage, "encrypt" | "decrypt" | "wrapKey" | "unwrapKey")
        }
        _ => false,
    }
}

impl SecretAlgorithm {
    fn jwk_algorithm(&self, length: usize) -> Result<String, OpError> {
        if let Some(mode) = self.name.strip_prefix("AES-") {
            return Ok(format!("A{length}{mode}"));
        }
        if self.name == "HMAC" {
            let hash = self.hash.as_ref().and_then(|h| h.name.strip_prefix("SHA"));
            if let Some(suffix) = hash {
                return Ok(format!("HS{}", suffix.trim_start_matches('-')));
            }
        }
        Err(not_supported_error("Unsupported JWK algorithm"))
    }

    fn validate_length(&self, bits: usize) -> Result<usize, OpError> {
        match self.name.as_str() {
            "HMAC" => {
                let length = self.length.unwrap_or(bits);
                if length == 0 || length > bits || bits - length >= 8 {
                    return Err(data_error("Invalid HMAC key length"));
                }
                Ok(length)
            }
            "AES-CTR" | "AES-CBC" | "AES-GCM" | "AES-KW" | "AES-OCB"
                if !matches!(bits, 128 | 192 | 256) =>
            {
                Err(data_error("Invalid AES key length"))
            }
            "ChaCha20-Poly1305" if bits != 256 => {
                Err(data_error("ChaCha20-Poly1305 requires a 256-bit key"))
            }
            _ => Ok(bits),
        }
    }
}

pub(super) fn op_crypto_import_secret(
    _state: &mut OpState,
    opts: ImportSecret,
    raw: Option<JsBuffer>,
) -> Result<Secret, OpError> {
    let name = &opts.algorithm.name;
    if opts.usages.iter().any(|u| !usage_allowed(name, u)) {
        return Err(syntax_error("Invalid key usage"));
    }
    if opts.extractable && matches!(name.as_str(), "HKDF" | "PBKDF2") {
        return Err(syntax_error("Key must not be extractable"));
    }
    let data = match opts.format.as_str() {
        "raw" => raw
            .ok_or_else(|| data_error("Missing key data"))?
            .into_vec(),
        "jwk" if name == "HMAC" || name.starts_with("AES-") => {
            let jwk = opts.jwk.as_ref().ok_or_else(|| data_error("Missing JWK"))?;
            if jwk.kty.as_deref() != Some("oct") || jwk.k.is_none() {
                return Err(data_error("Expected an octet-sequence JWK"));
            }
            let expected = if name == "HMAC" { "sig" } else { "enc" };
            if !opts.usages.is_empty() && jwk.r#use.as_deref().is_some_and(|u| u != expected)
                || opts.extractable && jwk.ext == Some(false)
            {
                return Err(data_error("JWK does not permit the requested use"));
            }
            if let Some(operations) = &jwk.key_ops
                && (operations.iter().any(|op| {
                    !matches!(
                        op.as_str(),
                        "encrypt"
                            | "decrypt"
                            | "sign"
                            | "verify"
                            | "deriveBits"
                            | "deriveKey"
                            | "wrapKey"
                            | "unwrapKey"
                    )
                }) || opts.usages.iter().any(|u| !operations.contains(u)))
            {
                return Err(data_error("Invalid JWK key_ops"));
            }
            super::import_key::BASE64_URL_SAFE_FORGIVING
                .decode(jwk.k.as_deref().unwrap_or_default())
                .map_err(|_| data_error("Invalid JWK key data"))?
        }
        _ => return Err(not_supported_error("Unsupported secret key format")),
    };
    let length = opts.algorithm.validate_length(data.len() * 8)?;
    if let Some(alg) = opts.jwk.and_then(|jwk| jwk.alg)
        && opts.algorithm.jwk_algorithm(length)? != alg
    {
        return Err(data_error("JWK algorithm does not match key"));
    }
    Ok(Secret {
        length,
        data: data.into(),
    })
}

#[derive(Serialize)]
pub(super) struct ExportJwk {
    kty: &'static str,
    k: String,
    alg: String,
    key_ops: Vec<String>,
    ext: bool,
}

pub(super) fn op_crypto_export_secret_jwk(
    _state: &mut OpState,
    algorithm: SecretAlgorithm,
    usages: Vec<String>,
    data: JsBuffer,
) -> Result<ExportJwk, OpError> {
    Ok(ExportJwk {
        kty: "oct",
        k: URL_SAFE_NO_PAD.encode(&data),
        alg: algorithm.jwk_algorithm(data.len() * 8)?,
        key_ops: usages,
        ext: true,
    })
}
