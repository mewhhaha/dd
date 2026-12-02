//! Deploy requests, built from flags or a deploy config file, and sending them.
use crate::args::{DeployCmd, DeployConfigFileCmd};
use crate::client::{api_url, decode_json, with_bearer_auth};
use crate::config::{CONFIG_SCHEMA_VERSION, DeployFileConfig, validate_config_document};
use crate::package::{
    package_assets_dir, package_assets_dir_with_excludes, package_deploy_file_server_modules,
    package_server_module_specs, path_to_string, push_asset_exclude_if_within,
    resolve_config_file_path,
};
use crate::{parse_json_bytes, to_json_string};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use common::server_modules::{
    compiled_wasm_module_source, graph_kind_tag, has_url_scheme, normalize_module_path,
    percent_decode, percent_encode_path_segment, resolve_module_path,
};
use common::{
    DeployBinding, DeployCacheConfig, DeployConfig, DeployInternalConfig, DeployRequest,
    DeployResponse, DeployServerModule, DeployServerModuleKind, DeployTraceDestination,
};
use dd_v8::{ModuleCode, ModuleLoader, ModuleSource, ModuleType};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub async fn deploy(
    client: &reqwest::Client,
    server: &str,
    private_bearer_token: Option<&str>,
    command: DeployCmd,
) -> Result<(), String> {
    let request = build_deploy_request(command).await?;
    let response = with_bearer_auth(
        client.post(api_url(server, "/v1/deploy")),
        private_bearer_token,
    )
    .json(&request)
    .send()
    .await
    .map_err(|error| error.to_string())?;

    let deployment: DeployResponse = decode_json(response).await?;
    println!("{}", to_json_string(&deployment)?);
    Ok(())
}

pub async fn deploy_config_file(
    client: &reqwest::Client,
    server: &str,
    private_bearer_token: Option<&str>,
    command: DeployConfigFileCmd,
) -> Result<(), String> {
    let request = build_deploy_request_from_config_file(command).await?;
    let response = with_bearer_auth(
        client.post(api_url(server, "/v1/deploy")),
        private_bearer_token,
    )
    .json(&request)
    .send()
    .await
    .map_err(|error| error.to_string())?;

    let deployment: DeployResponse = decode_json(response).await?;
    println!("{}", to_json_string(&deployment)?);
    Ok(())
}

async fn read_entrypoint(
    path: &Path,
    modules: &mut Vec<DeployServerModule>,
    raw_source: bool,
) -> Result<String, String> {
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    if path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("wasm"))
    {
        if !modules.is_empty() {
            return Err(
                "a pure Wasm worker accepts a single entrypoint and no additional server modules"
                    .into(),
            );
        }
        modules.push(DeployServerModule {
            path: "worker.wasm".into(),
            kind: DeployServerModuleKind::CompiledWasm,
            content_base64: STANDARD.encode(bytes),
        });
        Ok(String::new())
    } else {
        let source = String::from_utf8(bytes)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        if raw_source || source.trim().is_empty() {
            return Ok(source);
        }
        let bundle = compile_worker(&source, modules)?;
        *modules = vec![DeployServerModule {
            path: "worker.ddpw".into(),
            kind: DeployServerModuleKind::PrecompiledWorker,
            content_base64: STANDARD.encode(bundle),
        }];
        Ok(String::new())
    }
}

// Use the runtime's packaged module URL layout and path rules.
const NODE_ASYNC_HOOKS: &str = "node:async_hooks";
const NODE_ASYNC_HOOKS_SOURCE: &str =
    include_str!("../../../packages/dd-vite/src/shims/node_async_hooks.js");

fn graph_specifier(graph_prefix: &str, path: &str) -> String {
    let encoded = path
        .split('/')
        .map(percent_encode_path_segment)
        .collect::<Vec<_>>()
        .join("/");
    format!("{graph_prefix}{encoded}")
}

struct DeployModuleLoader {
    graph_prefix: String,
    modules: HashMap<String, (ModuleType, Arc<[u8]>)>,
}

impl ModuleLoader for DeployModuleLoader {
    fn resolve(&self, specifier: &str, referrer: &str) -> Result<String, String> {
        if specifier.starts_with("//")
            || has_url_scheme(specifier)
            || !referrer.starts_with(&self.graph_prefix)
        {
            return match reqwest::Url::parse(specifier) {
                Ok(url) => Ok(url.into()),
                Err(_)
                    if specifier.starts_with('/')
                        || specifier.starts_with("./")
                        || specifier.starts_with("../") =>
                {
                    reqwest::Url::parse(referrer)
                        .and_then(|base| base.join(specifier))
                        .map(String::from)
                        .map_err(|error| error.to_string())
                }
                Err(error) => Err(format!(
                    "invalid import {specifier:?} from {referrer}: {error}"
                )),
            };
        }
        let encoded = referrer
            .strip_prefix(&self.graph_prefix)
            .expect("checked graph URL prefix");
        let referrer_path =
            String::from_utf8(percent_decode(encoded)?).map_err(|error| error.to_string())?;
        resolve_module_path(&referrer_path, specifier)
            .map(|path| graph_specifier(&self.graph_prefix, &path))
    }

    fn load(&self, name: &str, requested_type: ModuleType) -> Result<ModuleSource, String> {
        if name == NODE_ASYNC_HOOKS {
            return Ok(ModuleSource::new(
                ModuleType::JavaScript,
                ModuleCode::String(NODE_ASYNC_HOOKS_SOURCE.to_string()),
            ));
        }
        let not_found = || format!("deployment does not contain module: {name}");
        let url = reqwest::Url::parse(name).map_err(|error| error.to_string())?;
        let path = url
            .path()
            .splitn(3, '/')
            .nth(2)
            .filter(|_| name.starts_with(&self.graph_prefix))
            .ok_or_else(not_found)?;
        let decoded =
            String::from_utf8(percent_decode(path)?).map_err(|error| error.to_string())?;
        let normalized = normalize_module_path(&decoded)?;
        let (kind, bytes) = self.modules.get(&normalized).ok_or_else(not_found)?;
        if *kind != requested_type {
            return Err(format!(
                "requested module type {requested_type} does not match {kind} module: {name}"
            ));
        }
        Ok(ModuleSource::new(
            *kind,
            ModuleCode::Bytes(Arc::clone(bytes)),
        ))
    }
}

fn compile_worker(source: &str, modules: &[DeployServerModule]) -> Result<Vec<u8>, String> {
    if modules.len() >= 512 {
        return Err("server module graph exceeds 512 modules".into());
    }
    let mut decoded = HashMap::new();
    let mut total_bytes = source.len() + "worker.js".len();
    for module in modules {
        let path = normalize_module_path(&module.path)?;
        let tag = graph_kind_tag(module.kind)
            .ok_or("a precompiled worker bundle cannot be imported as a server module")?;
        let bytes = STANDARD
            .decode(&module.content_base64)
            .map_err(|error| format!("invalid server module base64 for {path}: {error}"))?;
        total_bytes += bytes.len() + path.len();
        if total_bytes > 16 * 1024 * 1024 {
            return Err("server module graph exceeds 16777216 bytes".into());
        }
        if path == "worker.js" || decoded.insert(path.clone(), (module, tag, bytes)).is_some() {
            return Err(format!(
                "server module graph contains duplicate normalized path: {path}"
            ));
        }
    }
    let id = dd_v8::server_module_graph_id(
        decoded
            .iter()
            .map(|(path, (_, tag, bytes))| (path.as_str(), *tag, bytes.as_slice()))
            .chain([("worker.js", 0, source.as_bytes())]),
    );
    let graph_prefix = format!("dd-module://graph/{id}/");
    let entrypoint = if decoded.is_empty() {
        "file:///dd/worker.js".to_string()
    } else {
        graph_specifier(&graph_prefix, "worker.js")
    };

    let mut packaged: Vec<_> = decoded.into_iter().collect();
    packaged.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    let mut extra = vec![(NODE_ASYNC_HOOKS.to_string(), ModuleType::JavaScript)];
    let mut packaged_modules = HashMap::new();
    for (path, (module, _, mut bytes)) in packaged {
        let kind = match module.kind {
            DeployServerModuleKind::EsModule => ModuleType::JavaScript,
            DeployServerModuleKind::Json => ModuleType::Json,
            DeployServerModuleKind::Text => ModuleType::Text,
            DeployServerModuleKind::Data => ModuleType::Bytes,
            DeployServerModuleKind::CompiledWasm => {
                bytes = compiled_wasm_module_source(&module.content_base64).into_bytes();
                ModuleType::JavaScript
            }
            DeployServerModuleKind::PrecompiledWorker => unreachable!("checked module kind"),
        };
        extra.push((graph_specifier(&graph_prefix, &path), kind));
        packaged_modules.insert(path, (kind, Arc::from(bytes)));
    }
    let loader = DeployModuleLoader {
        graph_prefix,
        modules: packaged_modules,
    };
    dd_v8::precompile_worker_bundle(&entrypoint, source, &loader, &extra)
        .map_err(|error| format!("precompile worker: {error}"))
}

pub async fn build_deploy_request(command: DeployCmd) -> Result<DeployRequest, String> {
    let (assets, asset_headers) = package_assets_dir(command.assets_dir.as_deref())?;
    let mut server_modules =
        package_server_module_specs(&command.server_modules, Path::new("."), true)?;
    let source = read_entrypoint(
        Path::new(&command.file),
        &mut server_modules,
        command.raw_source,
    )
    .await?;
    let mut bindings: Vec<DeployBinding> = command
        .kv_bindings
        .into_iter()
        .map(|binding| DeployBinding::Kv { binding })
        .collect();
    bindings.extend(
        command
            .memory_bindings
            .into_iter()
            .map(parse_memory_binding)
            .collect::<Result<Vec<_>, _>>()?,
    );
    bindings.extend(
        command
            .service_bindings
            .into_iter()
            .map(parse_service_binding)
            .collect::<Result<Vec<_>, _>>()?,
    );
    let config = DeployConfig {
        egress_allow_hosts: Vec::new(),
        public: command.public,
        cache: DeployCacheConfig {
            enabled: command.cache,
        },
        bindings,
        internal: DeployInternalConfig {
            trace: command.trace_worker.map(|worker| DeployTraceDestination {
                worker,
                path: command.trace_path,
            }),
        },
    };
    Ok(DeployRequest {
        name: command.name,
        source,
        config,
        assets,
        server_modules,
        asset_headers,
        temporary: command.temporary,
    })
}

pub async fn build_deploy_request_from_config_file(
    command: DeployConfigFileCmd,
) -> Result<DeployRequest, String> {
    let config_path = PathBuf::from(&command.config_file);
    let config_bytes = tokio::fs::read(&config_path)
        .await
        .map_err(|error| format!("failed to read {}: {error}", config_path.display()))?;
    validate_config_document(&config_bytes)?;
    let deploy_file = parse_json_bytes::<DeployFileConfig>(&config_bytes)?;
    if deploy_file.schema_version != CONFIG_SCHEMA_VERSION {
        return Err(format!(
            "unsupported deploy config schema_version {}; expected {CONFIG_SCHEMA_VERSION}",
            deploy_file.schema_version
        ));
    }
    if deploy_file.name.trim().is_empty() {
        return Err("deploy config name must not be empty".to_string());
    }
    if deploy_file.entrypoint.trim().is_empty() {
        return Err("deploy config entrypoint must not be empty".to_string());
    }

    let base_dir = config_path.parent().unwrap_or_else(|| Path::new("."));
    let entry_path = resolve_config_file_path(
        base_dir,
        &deploy_file.entrypoint,
        command.allow_outside_config_root,
        "entrypoint",
    )?;
    let mut asset_excludes = deploy_file.asset_excludes;
    let server_module_file_paths = deploy_file
        .server_modules
        .iter()
        .enumerate()
        .map(|(index, module)| {
            let file = module.file.as_deref().unwrap_or(&module.path);
            resolve_config_file_path(
                base_dir,
                file,
                command.allow_outside_config_root,
                &format!("server_modules[{index}].file"),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (assets, asset_headers) = if let Some(assets_dir) = deploy_file.assets_dir.as_deref() {
        let assets_path = resolve_config_file_path(
            base_dir,
            assets_dir,
            command.allow_outside_config_root,
            "assets_dir",
        )?;
        push_asset_exclude_if_within(&mut asset_excludes, &assets_path, &entry_path)?;
        push_asset_exclude_if_within(&mut asset_excludes, &assets_path, &config_path)?;
        for module_path in &server_module_file_paths {
            push_asset_exclude_if_within(&mut asset_excludes, &assets_path, module_path)?;
        }
        package_assets_dir_with_excludes(Some(&path_to_string(&assets_path)?), &asset_excludes)?
    } else {
        (Vec::new(), None)
    };
    let mut server_modules = package_deploy_file_server_modules(
        base_dir,
        deploy_file.server_modules,
        command.allow_outside_config_root,
    )?;
    let source = read_entrypoint(&entry_path, &mut server_modules, command.raw_source).await?;
    let mut config = deploy_file.config.unwrap_or_default();
    if let Some(hosts) = deploy_file.egress_allow_hosts {
        config.egress_allow_hosts = hosts;
    }
    if let Some(public) = deploy_file.public {
        config.public = public;
    }
    if let Some(cache) = deploy_file.cache {
        config.cache = cache;
    }
    if let Some(bindings) = deploy_file.bindings {
        config.bindings = bindings;
    }
    if let Some(internal) = deploy_file.internal {
        config.internal = internal;
    }

    Ok(DeployRequest {
        name: deploy_file.name,
        source,
        config,
        assets,
        server_modules,
        asset_headers,
        temporary: command.temporary || deploy_file.temporary,
    })
}

pub fn parse_memory_binding(value: String) -> Result<DeployBinding, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("memory binding must not be empty".to_string());
    }
    if trimmed.contains('=') {
        return Err(format!(
            "invalid memory binding {trimmed:?}, expected BINDING"
        ));
    }
    let binding = trimmed.trim();
    if binding.is_empty() {
        return Err(format!(
            "invalid memory binding {trimmed:?}, expected BINDING"
        ));
    }
    Ok(DeployBinding::Memory {
        binding: binding.to_string(),
    })
}

pub fn parse_service_binding(value: String) -> Result<DeployBinding, String> {
    let trimmed = value.trim();
    let Some((binding, service)) = trimmed.split_once('=') else {
        return Err(format!(
            "invalid service binding {trimmed:?}, expected BINDING=worker"
        ));
    };
    let binding = binding.trim();
    let service = service.trim();
    if binding.is_empty() || service.is_empty() {
        return Err(format!(
            "invalid service binding {trimmed:?}, expected BINDING=worker"
        ));
    }
    Ok(DeployBinding::Service {
        binding: binding.to_string(),
        service: service.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::build_deploy_request_from_config_file;
    use crate::args::DeployConfigFileCmd;
    use crate::temp_dir;
    use base64::Engine;
    use common::DeployServerModuleKind;
    use std::fs;

    #[tokio::test]
    async fn deploy_packages_js_by_default_and_accepts_raw_source_opt_out() {
        use crate::args::{Cli, Command};
        use clap::Parser;

        let root = temp_dir("precompiled-deploy");
        fs::create_dir_all(&root).expect("create worker directory");
        let entrypoint = root.join("worker.js");
        let source = "export default { fetch(request) { return new Response(request.url); } };";
        fs::write(&entrypoint, source).expect("write worker");
        let mut args = vec!["dd", "deploy", "worker", entrypoint.to_str().unwrap()];
        let Command::Deploy(command) = Cli::parse_from(&args).command else {
            panic!("expected deploy command");
        };
        let request = super::build_deploy_request(command)
            .await
            .expect("package worker");
        assert!(request.source.is_empty());
        assert_eq!(request.server_modules.len(), 1);
        let module = &request.server_modules[0];
        assert_eq!(module.kind, DeployServerModuleKind::PrecompiledWorker);
        assert_eq!(module.path, "worker.ddpw");
        let bytes = super::STANDARD
            .decode(&module.content_base64)
            .expect("decode worker");
        assert!(bytes.starts_with(dd_v8::PRECOMPILED_WORKER_MAGIC));

        args.push("--raw-source");
        let Command::Deploy(command) = Cli::parse_from(&args).command else {
            panic!("expected deploy command");
        };
        let request = super::build_deploy_request(command)
            .await
            .expect("package raw worker");
        assert_eq!(request.source, source);
        assert!(request.server_modules.is_empty());
        fs::remove_dir_all(root).expect("remove worker directory");
    }

    #[tokio::test]
    async fn deployment_config_file_matches_shared_runtime_contract() {
        let root = temp_dir("runtime-contract");
        fs::create_dir_all(&root).expect("create config root");
        fs::write(root.join("worker.js"), "export default { fetch() {} };").expect("write worker");
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../../fixtures/config/deploy-config.json"))
                .expect("shared runtime contract");
        for scenario in cases {
            let mut config = serde_json::json!({
                "schema_version": 1,
                "name": "runtime-contract",
                "entrypoint": "worker.js",
            });
            if let Some(deployment) = scenario.get("deployment") {
                config
                    .as_object_mut()
                    .expect("deployment object")
                    .extend(deployment.as_object().expect("mixed configuration").clone());
            } else {
                config["config"] = scenario["input"].clone();
            }
            fs::write(
                root.join("dd.deploy.json"),
                serde_json::to_vec(&config).expect("encode deployment config"),
            )
            .expect("write deployment config");
            let result = build_deploy_request_from_config_file(DeployConfigFileCmd {
                raw_source: true,
                config_file: root.join("dd.deploy.json").display().to_string(),
                temporary: false,
                allow_outside_config_root: false,
            })
            .await;
            if scenario["reject"] == true {
                assert!(result.is_err(), "{} must be rejected", scenario["name"]);
            } else {
                let request = result.expect("supported runtime config should package");
                assert_eq!(
                    serde_json::to_value(request.config).expect("normalized runtime config"),
                    scenario["expected"],
                    "{}",
                    scenario["name"],
                );
            }
        }
        fs::remove_dir_all(root).expect("remove config root");
    }

    #[tokio::test]
    async fn package_deploy_config_uses_bundled_entrypoint_and_excludes_artifacts() {
        let root = temp_dir("deploy-config");
        fs::create_dir_all(root.join("assets")).expect("create assets");
        fs::write(root.join("worker.js"), "export default { fetch() {} };").expect("write worker");
        fs::write(root.join("index.html"), "<div id=\"root\"></div>").expect("write html");
        fs::create_dir_all(root.join("data")).expect("create data");
        fs::write(root.join("data").join("config.json"), r#"{"answer":42}"#).expect("write config");
        fs::write(root.join("assets").join("app.js"), "console.log('asset');")
            .expect("write asset");
        fs::write(
            root.join("dd.deploy.json"),
            r#"{
              "schema_version": 1,
              "name": "built-worker",
              "entrypoint": "worker.js",
              "assets_dir": ".",
              "temporary": true,
              "asset_excludes": ["worker.js", "dd.deploy.json"],
              "server_modules": [
                { "type": "Json", "path": "./data/config.json", "file": "data/config.json" }
              ],
              "config": {
                "public": true,
                "egress_allow_hosts": ["api.example.com"],
                "bindings": [{ "type": "memory", "binding": "ROOM" }]
              }
            }"#,
        )
        .expect("write deploy config");

        let request = build_deploy_request_from_config_file(DeployConfigFileCmd {
            raw_source: true,
            config_file: root.join("dd.deploy.json").display().to_string(),
            temporary: false,
            allow_outside_config_root: false,
        })
        .await
        .expect("package generated deploy config");

        assert_eq!(request.name, "built-worker");
        assert!(request.source.contains("export default"));
        assert!(request.config.public);
        assert_eq!(request.config.egress_allow_hosts, vec!["api.example.com"]);
        assert!(request.temporary);
        assert_eq!(request.config.bindings.len(), 1);
        let asset_paths = request
            .assets
            .iter()
            .map(|asset| asset.path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(asset_paths, vec!["/assets/app.js", "/index.html"]);
        assert_eq!(request.server_modules.len(), 1);
        assert_eq!(request.server_modules[0].path, "data/config.json");
        assert_eq!(request.server_modules[0].kind, DeployServerModuleKind::Json);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(request.server_modules[0].content_base64.as_bytes())
            .expect("server module should decode");
        assert_eq!(decoded, br#"{"answer":42}"#);

        let precompiled = build_deploy_request_from_config_file(DeployConfigFileCmd {
            config_file: root.join("dd.deploy.json").display().to_string(),
            raw_source: false,
            temporary: false,
            allow_outside_config_root: false,
        })
        .await
        .expect("precompile worker from deploy config");
        assert!(precompiled.source.is_empty());
        assert_eq!(precompiled.server_modules.len(), 1);
        assert_eq!(
            precompiled.server_modules[0].kind,
            DeployServerModuleKind::PrecompiledWorker
        );

        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn deploy_config_rejects_parent_relative_entrypoint_escape() {
        let root = temp_dir("deploy-config-entry-escape");
        let app = root.join("app");
        fs::create_dir_all(&app).expect("create app");
        fs::write(root.join("worker.js"), "export default { fetch() {} };").expect("write worker");
        fs::write(
            app.join("dd.deploy.json"),
            r#"{
              "schema_version": 1,
              "name": "escaped-worker",
              "entrypoint": "../worker.js",
              "config": { "public": true, "bindings": [] }
            }"#,
        )
        .expect("write deploy config");

        let error = build_deploy_request_from_config_file(DeployConfigFileCmd {
            raw_source: true,
            config_file: app.join("dd.deploy.json").display().to_string(),
            temporary: false,
            allow_outside_config_root: false,
        })
        .await
        .expect_err("entrypoint escape should fail");

        assert!(error.contains("entrypoint must stay within the config directory"));
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn deploy_config_rejects_absolute_assets_dir_escape() {
        let root = temp_dir("deploy-config-assets-escape");
        let app = root.join("app");
        let assets = root.join("assets");
        fs::create_dir_all(&app).expect("create app");
        fs::create_dir_all(&assets).expect("create assets");
        fs::write(app.join("worker.js"), "export default { fetch() {} };").expect("write worker");
        fs::write(assets.join("app.js"), "console.log('asset');").expect("write asset");
        fs::write(
            app.join("dd.deploy.json"),
            format!(
                r#"{{
                  "schema_version": 1,
                  "name": "escaped-assets",
                  "entrypoint": "worker.js",
                  "assets_dir": "{}",
                  "config": {{ "public": true, "bindings": [] }}
                }}"#,
                assets.display()
            ),
        )
        .expect("write deploy config");

        let error = build_deploy_request_from_config_file(DeployConfigFileCmd {
            raw_source: true,
            config_file: app.join("dd.deploy.json").display().to_string(),
            temporary: false,
            allow_outside_config_root: false,
        })
        .await
        .expect_err("assets dir escape should fail");

        assert!(error.contains("assets_dir must stay within the config directory"));
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn deploy_config_allows_outside_paths_with_explicit_flag() {
        let root = temp_dir("deploy-config-allow-outside");
        let app = root.join("app");
        let assets = root.join("assets");
        fs::create_dir_all(&app).expect("create app");
        fs::create_dir_all(&assets).expect("create assets");
        fs::write(root.join("worker.js"), "export default { fetch() {} };").expect("write worker");
        fs::write(assets.join("app.js"), "console.log('asset');").expect("write asset");
        fs::write(
            app.join("dd.deploy.json"),
            format!(
                r#"{{
                  "schema_version": 1,
                  "name": "outside-worker",
                  "entrypoint": "../worker.js",
                  "assets_dir": "{}",
                  "config": {{ "public": true, "bindings": [] }}
                }}"#,
                assets.display()
            ),
        )
        .expect("write deploy config");

        let request = build_deploy_request_from_config_file(DeployConfigFileCmd {
            raw_source: true,
            config_file: app.join("dd.deploy.json").display().to_string(),
            temporary: false,
            allow_outside_config_root: true,
        })
        .await
        .expect("outside paths should be allowed with flag");

        assert_eq!(request.name, "outside-worker");
        assert!(request.source.contains("export default"));
        assert_eq!(request.assets.len(), 1);
        assert_eq!(request.assets[0].path, "/app.js");
        let _ = fs::remove_dir_all(root);
    }
}
