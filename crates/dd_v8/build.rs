use scriptw_engine::{
    CompileOptions, EmbeddedRuntime, Engine as ScriptwCompiler, NativeCompilationPolicy,
    RealmBuilder, configure_wasm_runtime,
};
#[path = "src/foreign.rs"]
mod foreign;
use std::env;
use std::fs;
use std::path::PathBuf;

/// Scriptw lowers statically named foreign calls, so emit a direct call for
/// each registered shape instead of dispatching through a JS function table.
fn kernel_source() -> String {
    use scriptw_ir::foreign::ForeignValueType;
    use std::fmt::Write;
    let imports = foreign::DIRECT_OPS
        .iter()
        .map(|(name, _)| *name)
        .chain(foreign::FAST_OPS.iter().map(|(name, _, _)| *name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut dispatch = String::new();
    for (prefix, function) in [
        ("call_sync_", "_trySyncArgs"),
        ("start_async_", "_tryAsyncArgs"),
    ] {
        writeln!(
            dispatch,
            "function {function}(id, args) {{\n  switch (args.length) {{"
        )
        .unwrap();
        for len in 0..=7 {
            let mut shapes = foreign::DIRECT_OPS
                .iter()
                .filter(|(name, types)| name.starts_with(prefix) && types.len() == len)
                .peekable();
            if shapes.peek().is_none() {
                continue;
            }
            writeln!(dispatch, "    case {len}: {{").unwrap();
            let mut arguments = String::from("id");
            for i in 0..len {
                writeln!(dispatch, "      const a{i} = args[{i}];").unwrap();
                write!(arguments, ", a{i}").unwrap();
            }
            for (name, types) in shapes {
                let checks = types
                    .iter()
                    .enumerate()
                    .map(|(i, ty)| match ty {
                        ForeignValueType::Number => format!("_isWireInteger(a{i})"),
                        ForeignValueType::StringUtf16 => {
                            format!("typeof a{i} === 'string' && a{i}.length <= _maxOpArgBytes")
                        }
                        ForeignValueType::Bytes => {
                            unreachable!("direct ops use numbers and strings")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" && ");
                if checks.is_empty() {
                    writeln!(dispatch, "      return {name}({arguments});").unwrap();
                } else {
                    writeln!(dispatch, "      if ({checks}) return {name}({arguments});").unwrap();
                }
            }
            writeln!(dispatch, "      break;\n    }}").unwrap();
        }
        writeln!(dispatch, "  }}\n}}").unwrap();
    }
    dispatch.push_str("\nfunction _makeFastSyncOp(id, shape) {\n  switch (shape) {\n");
    for (shape, &(name, types, result)) in foreign::FAST_OPS.iter().enumerate() {
        use foreign::FastResultType;
        let args = (0..types.len())
            .map(|i| format!("a{i}"))
            .collect::<Vec<_>>();
        let args_list = args.join(", ");
        let mut checks = String::new();
        for (arg, ty) in args.iter().zip(types) {
            match ty {
                ForeignValueType::Number => {
                    write!(checks, "typeof {arg} !== 'number' || ").unwrap()
                }
                ForeignValueType::StringUtf16 => {
                    write!(checks, "typeof {arg} !== 'string' || ").unwrap()
                }
                ForeignValueType::Bytes => unreachable!("borrowed ops use numbers and strings"),
            }
        }
        writeln!(dispatch, "    case {shape}: return ({args_list}) => {{").unwrap();
        let fallback = match result {
            FastResultType::Text => "false",
            FastResultType::Bool => "undefined",
            _ => "-1",
        };
        if !checks.is_empty() {
            writeln!(
                dispatch,
                "      if ({}) return {fallback};",
                checks.trim_end_matches(" || ")
            )
            .unwrap();
        }
        let suffix = if args.is_empty() {
            String::new()
        } else {
            format!(", {args_list}")
        };
        if result == FastResultType::Text {
            writeln!(dispatch, "      const result = {name}(id{suffix});").unwrap();
            dispatch.push_str(
                r#"      if (result === "\ud800") return false;
      if (result === "\ud801") return null;
      if (result === "\ud802") return undefined;
      return result;
"#,
            );
        } else if result == FastResultType::Bool {
            writeln!(dispatch, "      const result = {name}(id{suffix});").unwrap();
            dispatch.push_str("      return result < 0 ? undefined : result === 1;\n");
        } else {
            writeln!(dispatch, "      return {name}(id{suffix});").unwrap();
        }
        dispatch.push_str("    };\n");
    }
    dispatch.push_str("  }\n}\n");
    include_str!("src/kernel.mjs")
        .replace("/* direct op imports */", &format!("{imports},"))
        .replace("/* direct op dispatch */", &dispatch)
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/kernel.mjs");
    println!("cargo:rerun-if-changed=src/foreign.rs");
    println!("cargo:rerun-if-env-changed=DD_SKIP_PRECOMPILE_KERNEL");
    println!("cargo:rerun-if-env-changed=WTIME_TARGET_CPU");
    println!("cargo:rerun-if-env-changed=WTIME_MAX_BLOCKS_PER_FN");
    println!("cargo:rerun-if-env-changed=WTIME_MAX_IR_VALS_PER_FN");
    println!("cargo:rerun-if-env-changed=WTIME_MAX_VAL_POOL_PER_FN");

    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR must be set"));
    let kernel_src = kernel_source();
    fs::write(out_dir.join("kernel.mjs"), &kernel_src).expect("write kernel source");
    let out_path = out_dir.join("dd_v8_kernel.wtmn");

    let host = env::var("HOST").unwrap_or_default();
    let target = env::var("TARGET").unwrap_or_default();
    if host != target
        || env::var_os("DD_SKIP_PRECOMPILE_KERNEL").is_some()
        || env::var_os("CARGO_FEATURE_EMBED_KERNEL").is_none()
    {
        fs::write(&out_path, []).expect("write empty precompiled kernel placeholder");
        return;
    }

    let declarations = foreign::registry().expect("dd:host declarations");

    let mut config = wasmtime::Config::new();
    configure_wasm_runtime(
        &mut config,
        NativeCompilationPolicy::default(),
        scriptw_engine::CompilationJobs::current(),
    );
    config.cranelift_opt_level(wasmtime::OptLevel::Speed);
    let engine = wasmtime::Engine::new(&config).expect("wtime build engine init");

    let compiler = ScriptwCompiler::new(RealmBuilder::new().build());
    let artifact = compiler
        .compile_and_emit_module_native_host_cached(
            &kernel_src,
            CompileOptions {
                foreign_modules: declarations,
                ..CompileOptions::default()
            },
        )
        .expect("compile dd_v8 kernel.mjs for precompilation");
    let bytes = EmbeddedRuntime::precompile_native_host_program(&engine, &artifact)
        .expect("precompile dd_v8 kernel.mjs native program");
    fs::write(&out_path, bytes).expect("write precompiled dd_v8 kernel image");
}
