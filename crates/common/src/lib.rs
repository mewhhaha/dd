use serde::{Deserialize, Serialize};
use std::fmt;

pub type Result<T> = std::result::Result<T, PlatformError>;

pub const DEFAULT_PUBLIC_BIND_ADDR: &str = "0.0.0.0:8080";
pub const DEFAULT_PRIVATE_BIND_ADDR: &str = "[::]:8081";
pub const DEFAULT_PRIVATE_SERVER_URL: &str = "http://127.0.0.1:8081";

pub fn first_non_empty_trimmed<I, S>(values: I) -> Option<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    values
        .into_iter()
        .map(|value| value.as_ref().trim().to_string())
        .find(|value| !value.is_empty())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Unauthorized,
    Forbidden,
    Conflict,
    BadRequest,
    NotFound,
    Overloaded,
    StorageUnavailable,
    Runtime,
    Internal,
}

#[derive(Debug, Clone)]
pub struct PlatformError {
    kind: ErrorKind,
    message: String,
}

impl PlatformError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::BadRequest, message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unauthorized, message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Forbidden, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Conflict, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, message)
    }

    pub fn overloaded(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Overloaded, message)
    }

    pub fn storage_unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::StorageUnavailable, message)
    }

    pub fn runtime(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Runtime, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn code(&self) -> &'static str {
        match self.kind {
            ErrorKind::Unauthorized => "unauthorized",
            ErrorKind::Forbidden => "forbidden",
            ErrorKind::Conflict => "conflict",
            ErrorKind::BadRequest => "invalid_request",
            ErrorKind::NotFound => "not_found",
            ErrorKind::Overloaded => "overloaded",
            ErrorKind::StorageUnavailable => "storage_unavailable",
            ErrorKind::Runtime => "worker_runtime",
            ErrorKind::Internal => "internal",
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(
            self.kind,
            ErrorKind::Overloaded | ErrorKind::StorageUnavailable | ErrorKind::Internal
        )
    }
}

impl fmt::Display for PlatformError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PlatformError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub ok: bool,
    pub error: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub retryable: bool,
}

impl ErrorBody {
    pub fn from_error(error: &PlatformError) -> Self {
        Self {
            ok: false,
            error: error.message.clone(),
            code: error.code().to_string(),
            trace_id: None,
            retryable: error.retryable(),
        }
    }

    pub fn with_trace_id(mut self, trace_id: Option<String>) -> Self {
        self.trace_id = trace_id;
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub name: String,
    pub source: String,
    #[serde(default)]
    pub config: DeployConfig,
    #[serde(default)]
    pub assets: Vec<DeployAsset>,
    #[serde(default)]
    pub server_modules: Vec<DeployServerModule>,
    #[serde(default)]
    pub asset_headers: Option<String>,
    #[serde(default)]
    pub temporary: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployAsset {
    pub path: String,
    pub content_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployServerModule {
    pub path: String,
    #[serde(rename = "type", alias = "kind")]
    pub kind: DeployServerModuleKind,
    pub content_base64: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeployServerModuleKind {
    #[serde(
        rename = "PrecompiledWorker",
        alias = "precompiled_worker",
        alias = "precompiledworker",
        alias = "precompiled"
    )]
    PrecompiledWorker,
    #[serde(
        rename = "ESModule",
        alias = "esmodule",
        alias = "esm",
        alias = "javascript",
        alias = "module"
    )]
    EsModule,
    #[serde(
        rename = "CompiledWasm",
        alias = "compiledwasm",
        alias = "wasm",
        alias = "wasm_module"
    )]
    CompiledWasm,
    #[serde(rename = "Text", alias = "text")]
    Text,
    #[serde(rename = "Data", alias = "data", alias = "bytes")]
    Data,
    #[serde(rename = "Json", alias = "JSON", alias = "json")]
    Json,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployConfig {
    #[serde(default)]
    pub egress_allow_hosts: Vec<String>,
    #[serde(default)]
    pub public: bool,
    #[serde(default)]
    pub cache: DeployCacheConfig,
    #[serde(default)]
    pub bindings: Vec<DeployBinding>,
    #[serde(default)]
    pub internal: DeployInternalConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployCacheConfig {
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployInternalConfig {
    #[serde(default)]
    pub trace: Option<DeployTraceDestination>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployTraceDestination {
    pub worker: String,
    #[serde(default = "default_trace_path")]
    pub path: String,
}

fn default_trace_path() -> String {
    "/ingest".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum DeployBinding {
    Kv {
        binding: String,
    },
    #[serde(rename = "memory")]
    Memory {
        binding: String,
    },
    Service {
        binding: String,
        service: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployResponse {
    pub ok: bool,
    pub worker: String,
    pub deployment_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeploymentSummary {
    pub worker: String,
    pub deployment_id: String,
    pub created_at_ms: i64,
    pub active: bool,
    pub temporary: bool,
    pub expires_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentDetails {
    #[serde(flatten)]
    pub summary: DeploymentSummary,
    pub source: String,
    pub config: DeployConfig,
    pub assets: Vec<DeployAsset>,
    pub server_modules: Vec<DeployServerModule>,
    pub asset_headers: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentListResponse {
    pub ok: bool,
    pub deployments: Vec<DeploymentSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentInspectResponse {
    pub ok: bool,
    pub deployment: DeploymentDetails,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UndeployResponse {
    pub ok: bool,
    pub worker: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackResponse {
    pub ok: bool,
    pub worker: String,
    pub deployment_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerNameRequest {
    pub worker: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub worker: String,
    pub deployment_id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployTokenCapabilities {
    #[serde(default)]
    pub workers: Vec<String>,
    #[serde(default)]
    pub allow_any_worker: bool,
    #[serde(default)]
    pub allow_public: bool,
    #[serde(default)]
    pub allow_private: bool,
    #[serde(default)]
    pub bindings: Vec<DeployBinding>,
    #[serde(default)]
    pub allow_any_bindings: bool,
    #[serde(default)]
    pub allow_internal_trace: bool,
    #[serde(default)]
    pub max_source_bytes: Option<u64>,
    #[serde(default)]
    pub max_assets: Option<u64>,
    #[serde(default)]
    pub max_asset_bytes: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployTokenMintRequest {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub expires_in_seconds: Option<u64>,
    #[serde(default)]
    pub expires_at_unix: Option<u64>,
    #[serde(default)]
    pub max_uses: Option<u64>,
    #[serde(default)]
    pub capabilities: DeployTokenCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployTokenMintResponse {
    pub ok: bool,
    pub id: String,
    pub name: Option<String>,
    pub token: String,
    pub expires_at_unix: Option<u64>,
    pub max_uses: Option<u64>,
    pub capabilities: DeployTokenCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployTokenMetadata {
    pub id: String,
    pub name: Option<String>,
    pub created_at_unix: u64,
    pub expires_at_unix: Option<u64>,
    pub max_uses: Option<u64>,
    pub uses: u64,
    pub last_used_at_unix: Option<u64>,
    pub capabilities: DeployTokenCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployTokenListResponse {
    pub ok: bool,
    pub tokens: Vec<DeployTokenMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployTokenGetResponse {
    pub ok: bool,
    pub token: DeployTokenMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployTokenDeleteResponse {
    pub ok: bool,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerInvocation {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub request_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerOutput {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::{DeployConfig, DeployRequest, ErrorBody, PlatformError, first_non_empty_trimmed};

    #[test]
    fn deploy_binding_rejects_retired_memory_binding_type() {
        let result = serde_json::from_str::<DeployRequest>(
            r#"{
                "name": "worker",
                "source": "export default {}",
                "config": {
                    "bindings": [
                        { "type": "actor", "binding": "ROOMS" }
                    ]
                }
            }"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn first_non_empty_trimmed_skips_missing_or_blank_values() {
        assert_eq!(
            first_non_empty_trimmed(["", "  ", " fallback "]).as_deref(),
            Some("fallback")
        );
        assert!(first_non_empty_trimmed(["", "  "]).is_none());
    }

    #[test]
    fn deployment_configuration_matches_shared_contract() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../../../fixtures/config/deploy-config.json"))
                .expect("config fixtures must parse");
        for case in cases.as_array().expect("fixtures must be an array") {
            let name = case["name"].as_str().expect("fixture name");
            let Some(input) = case.get("input") else {
                // Mixed deployment fields are resolved by CLI/Vite packaging,
                // outside the normalized runtime configuration contract.
                assert!(
                    case.get("deployment").is_some(),
                    "{name} has no config input"
                );
                continue;
            };
            let parsed = serde_json::from_value::<DeployConfig>(input.clone());
            if case["reject"] == true {
                assert!(parsed.is_err(), "{name} must be rejected");
                continue;
            }
            let config = parsed.unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(
                serde_json::to_value(config).expect("config serialization"),
                case["expected"],
                "{name}"
            );
        }
    }

    #[test]
    fn deploy_config_rejects_unknown_fields() {
        let error = serde_json::from_str::<DeployConfig>(r#"{"public":true,"publik":true}"#)
            .expect_err("unknown fields must be rejected");
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn error_body_keeps_message_and_adds_machine_fields() {
        let error = PlatformError::overloaded("queue is full");
        let body = ErrorBody::from_error(&error).with_trace_id(Some("abc123".to_string()));
        assert_eq!(body.error, "queue is full");
        assert_eq!(body.code, "overloaded");
        assert_eq!(body.trace_id.as_deref(), Some("abc123"));
        assert!(body.retryable);

        let storage = PlatformError::storage_unavailable("database remained busy");
        let storage_body = ErrorBody::from_error(&storage);
        assert_eq!(storage_body.code, "storage_unavailable");
        assert!(storage_body.retryable);
    }
}

/// Path and source conventions shared by deploy packagers and worker loaders.
pub mod server_modules {
    /// Kind tags used when deriving the module graph identity.
    pub fn graph_kind_tag(kind: super::DeployServerModuleKind) -> Option<u8> {
        use super::DeployServerModuleKind::*;
        match kind {
            EsModule => Some(0),
            CompiledWasm => Some(1),
            Json => Some(2),
            Text => Some(3),
            Data => Some(4),
            PrecompiledWorker => None,
        }
    }

    pub fn normalize_module_path(value: &str) -> std::result::Result<String, String> {
        normalize_module_parts(value.replace('\\', "/").split('/').map(ToOwned::to_owned))
    }

    pub fn resolve_module_path(
        referrer_path: &str,
        specifier: &str,
    ) -> std::result::Result<String, String> {
        let specifier = specifier.trim();
        if specifier.is_empty() {
            return Err("module specifier must not be empty".to_string());
        }
        if specifier.starts_with('/') {
            return normalize_module_path(specifier.trim_start_matches('/'));
        }
        if has_url_scheme(specifier) {
            return Err(format!("module URL imports are unsupported: {specifier}"));
        }
        if !specifier.starts_with("./") && !specifier.starts_with("../") {
            return Err(format!("module bare imports are unsupported: {specifier}"));
        }
        let mut base = referrer_path
            .split('/')
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let _ = base.pop();
        base.extend(specifier.split('/').map(ToOwned::to_owned));
        normalize_module_parts(base)
    }

    fn normalize_module_parts(
        parts: impl IntoIterator<Item = String>,
    ) -> std::result::Result<String, String> {
        let mut out = Vec::new();
        for part in parts {
            let part = part.trim();
            if part.is_empty() || part == "." {
                continue;
            }
            if part == ".." {
                if out.pop().is_none() {
                    return Err("module path must not escape graph root".to_string());
                }
                continue;
            }
            out.push(part.to_string());
        }
        if out.is_empty() {
            return Err("module path must not be empty".to_string());
        }
        Ok(out.join("/"))
    }

    pub fn has_url_scheme(value: &str) -> bool {
        let mut chars = value.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        if !first.is_ascii_alphabetic() {
            return false;
        }
        for ch in chars {
            if ch == ':' {
                return true;
            }
            if !(ch.is_ascii_alphanumeric() || ch == '+' || ch == '-' || ch == '.') {
                return false;
            }
        }
        false
    }

    pub fn percent_encode_path_segment(value: &str) -> String {
        let mut out = String::with_capacity(value.len());
        for byte in value.as_bytes() {
            match *byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(*byte as char)
                }
                other => {
                    use std::fmt::Write as _;
                    let _ = write!(&mut out, "%{other:02X}");
                }
            }
        }
        out
    }

    pub fn percent_decode(value: &str) -> std::result::Result<Vec<u8>, String> {
        let bytes = value.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut idx = 0;
        while idx < bytes.len() {
            match bytes[idx] {
                b'%' => {
                    if idx + 2 >= bytes.len() {
                        return Err("truncated percent-escape in module URL".to_string());
                    }
                    let hi = decode_hex_digit(bytes[idx + 1])?;
                    let lo = decode_hex_digit(bytes[idx + 2])?;
                    out.push((hi << 4) | lo);
                    idx += 3;
                }
                b => {
                    out.push(b);
                    idx += 1;
                }
            }
        }
        Ok(out)
    }

    pub fn decode_hex_digit(value: u8) -> std::result::Result<u8, String> {
        match value {
            b'0'..=b'9' => Ok(value - b'0'),
            b'a'..=b'f' => Ok(value - b'a' + 10),
            b'A'..=b'F' => Ok(value - b'A' + 10),
            _ => Err(format!(
                "invalid hex digit in module URL escape: {}",
                value as char
            )),
        }
    }
    pub fn compiled_wasm_module_source(encoded: &str) -> String {
        format!(
            r#"
const encoded = {encoded:?};
const binary = atob(encoded);
const bytes = new Uint8Array(binary.length);
for (let index = 0; index < binary.length; index += 1) {{
  bytes[index] = binary.charCodeAt(index);
}}
export default new WebAssembly.Module(bytes);
"#
        )
    }
}
