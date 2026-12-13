//! wtime-aot launcher and linker for trusted Goose applications.
mod goose;
mod native;
mod scriptw;
mod turso;
mod wake;

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;
use std::process::ExitCode;

use wtime_aot_host::{
    Cache, CacheConfig, Caller, Config, Engine, Error, Extern, ExternType, Func, Linker, Memory,
    Module, OptLevel, Store, StoreLimits, StoreLimitsBuilder, Val, ValType,
};

struct Options {
    wasm_path: PathBuf,
    cache_path: Option<PathBuf>,
    inc_cache: Option<PathBuf>,
    fast: bool,
    precompile_only: bool,
    program_args: Vec<Vec<u8>>,
}

struct HostState {
    memory: Option<Memory>,
    reserve_fn: Option<Func>,
    goose: goose::State,
    limits: StoreLimits,
    turso: Option<turso::Runtime>,
    http: native::Client,
    scriptw: Option<scriptw::Runtime>,
    wake: Option<wake::Wake>,
}

impl HostState {
    fn new(args: Vec<Vec<u8>>) -> Self {
        Self {
            memory: None,
            reserve_fn: None,
            goose: goose::State::new(args),
            limits: StoreLimitsBuilder::new().memory_size(16usize << 30).build(),
            turso: None,
            http: native::Client::default(),
            scriptw: None,
            wake: None,
        }
    }
}

fn host_err(msg: impl Into<String>) -> Error {
    Error::msg(msg.into())
}

fn arg_i64(vals: &[Val], idx: usize) -> Result<i64, Error> {
    match vals.get(idx) {
        Some(Val::I32(v)) => Ok(i64::from(*v)),
        Some(Val::I64(v)) => Ok(*v),
        _ => Err(host_err("expected integer argument")),
    }
}

fn arg_u64(vals: &[Val], idx: usize) -> Result<u64, Error> {
    match vals.get(idx) {
        Some(Val::I32(v)) => Ok(u64::from(*v as u32)),
        Some(Val::I64(v)) => Ok(*v as u64),
        _ => Err(host_err("expected unsigned integer argument")),
    }
}

fn read_slice_arg(vals: &[Val], idx: usize, wide: bool) -> Result<(u64, usize), Error> {
    if wide {
        let ptr = arg_u64(vals, idx)?;
        let len = arg_u64(vals, idx + 1)? as usize;
        Ok((ptr, len))
    } else {
        let packed = arg_u64(vals, idx)?;
        Ok((packed & 0xffff_ffff, (packed >> 32) as usize))
    }
}

fn get_mem(caller: &mut Caller<'_, HostState>) -> Result<Memory, Error> {
    if let Some(m) = caller.data().memory {
        return Ok(m);
    }
    match caller.get_export("memory") {
        Some(Extern::Memory(m)) => {
            caller.data_mut().memory = Some(m);
            Ok(m)
        }
        _ => Err(host_err("module does not export memory")),
    }
}

fn read_mem(caller: &mut Caller<'_, HostState>, ptr: u64, len: usize) -> Result<Vec<u8>, Error> {
    let mem = get_mem(caller)?;
    let mut buf = vec![0u8; len];
    if len > 0 {
        mem.read(&*caller, ptr as usize, &mut buf)?;
    }
    Ok(buf)
}

fn write_mem(caller: &mut Caller<'_, HostState>, ptr: u64, data: &[u8]) -> Result<(), Error> {
    if data.is_empty() {
        return Ok(());
    }
    let mem = get_mem(caller)?;
    mem.write(&mut *caller, ptr as usize, data)
}

fn reserve_and_append(
    caller: &mut Caller<'_, HostState>,
    header: u64,
    bytes: &[u8],
    wide: bool,
) -> Result<(), Error> {
    if bytes.is_empty() {
        return Ok(());
    }
    let reserve = match caller.data().reserve_fn {
        Some(f) => f,
        None => match caller.get_export("goose.reserve") {
            Some(Extern::Func(f)) => {
                caller.data_mut().reserve_fn = Some(f);
                f
            }
            _ => return Err(host_err("module does not export goose.reserve")),
        },
    };
    let args = if wide {
        [Val::I64(header as i64), Val::I64(bytes.len() as i64)]
    } else {
        [Val::I32(header as i32), Val::I32(bytes.len() as i32)]
    };
    let mut results = [Val::I64(0)];
    reserve.call(&mut *caller, &args, &mut results)?;
    let dst = arg_u64(&results, 0)?;
    write_mem(caller, dst, bytes)
}

fn path_from_bytes(bytes: &[u8]) -> PathBuf {
    PathBuf::from(OsStr::from_bytes(bytes))
}

enum Out {
    Void,
    Int(i64),
    F32(f32),
    F64(f64),
}

fn dispatch_import(
    module: &str,
    name: &str,
    caller: &mut Caller<'_, HostState>,
    args: &[Val],
    params: &[ValType],
) -> Result<Out, Error> {
    match (module, name) {
        ("env", "dd_completion_fd") => wake::descriptor(caller),
        ("env", "dd_scriptw_step" | "dd_scriptw_submit" | "dd_scriptw_poll") => {
            scriptw::dispatch(name, caller, args)
        }
        ("env", n) if n.starts_with("dd_db_") => turso::dispatch(name, caller, args),
        ("env", n) if n.starts_with("posix_") || n.starts_with("evp_") || n == "http_perform" => {
            native::dispatch(name, caller, args)
        }
        _ => goose::dispatch(module, name, caller, args, params),
    }
}

fn build_linker(engine: &Engine, module: &Module) -> Result<Linker<HostState>, String> {
    let mut linker = Linker::new(engine);
    let mut defined: HashSet<(String, String)> = HashSet::new();
    for imp in module.imports() {
        let mod_str = imp.module().to_string();
        let name_str = imp.name().to_string();
        if !defined.insert((mod_str.clone(), name_str.clone())) {
            continue;
        }
        let ExternType::Func(func_ty) = imp.ty() else {
            continue;
        };
        let params: Vec<ValType> = func_ty.params().collect();
        let results: Vec<ValType> = func_ty.results().collect();
        linker
            .func_new(
                imp.module(),
                imp.name(),
                func_ty,
                move |mut caller, args, out_vals| {
                    let res = dispatch_import(&mod_str, &name_str, &mut caller, args, &params)?;
                    match (res, results.as_slice()) {
                        (Out::Void, []) => Ok(()),
                        (Out::Int(v), [ValType::I32]) => {
                            out_vals[0] = Val::I32(v as i32);
                            Ok(())
                        }
                        (Out::Int(v), [ValType::I64]) => {
                            out_vals[0] = Val::I64(v);
                            Ok(())
                        }
                        (Out::F32(v), [ValType::F32]) => {
                            out_vals[0] = Val::F32(v.to_bits());
                            Ok(())
                        }
                        (Out::F64(v), [ValType::F64]) => {
                            out_vals[0] = Val::F64(v.to_bits());
                            Ok(())
                        }
                        (Out::F64(v), [ValType::F32]) => {
                            out_vals[0] = Val::F32((v as f32).to_bits());
                            Ok(())
                        }
                        _ => Err(host_err(format!(
                            "result type mismatch for {mod_str}::{name_str}"
                        ))),
                    }
                },
            )
            .map_err(|e| format!("failed to define host import {imp:?}: {e}"))?;
    }
    Ok(linker)
}

fn stamp_of(bytes: &[u8], fast: bool) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mode = if fast { "O0" } else { "O2" };
    format!("dd-host-v1:{mode}:{}:{h:016x}", bytes.len())
}

fn parse_args() -> Result<Options, String> {
    let raw: Vec<Vec<u8>> = std::env::args_os().skip(1).map(|s| s.into_vec()).collect();
    let mut wasm_path: Option<PathBuf> = None;
    let mut cache_path: Option<PathBuf> = None;
    let mut inc_cache: Option<PathBuf> = None;
    let mut fast = false;
    let mut precompile_only = false;
    let mut program_args: Vec<Vec<u8>> = Vec::new();
    let mut i = 0;
    while i < raw.len() {
        let arg = &raw[i];
        if arg == b"--" {
            program_args.extend_from_slice(&raw[i + 1..]);
            break;
        }
        if arg == b"--fast" {
            fast = true;
            i += 1;
            continue;
        }
        if arg == b"--precompile" {
            precompile_only = true;
            i += 1;
            continue;
        }
        if arg == b"--cache" {
            i += 1;
            if i >= raw.len() {
                return Err("--cache requires a path".into());
            }
            cache_path = Some(path_from_bytes(&raw[i]));
            i += 1;
            continue;
        }
        if arg == b"--inc-cache" {
            i += 1;
            if i >= raw.len() {
                return Err("--inc-cache requires a directory".into());
            }
            inc_cache = Some(path_from_bytes(&raw[i]));
            i += 1;
            continue;
        }
        if wasm_path.is_none() {
            wasm_path = Some(path_from_bytes(arg));
            i += 1;
        } else {
            program_args.extend_from_slice(&raw[i..]);
            break;
        }
    }
    Ok(Options {
        wasm_path: wasm_path.ok_or("usage: dd-host [--precompile] [--fast] [--cache PATH] [--inc-cache DIR] module.wasm [-- args...]")?,
        cache_path,
        inc_cache,
        fast,
        precompile_only,
        program_args,
    })
}

fn run(opts: &Options) -> Result<i32, String> {
    native::install_signals();

    let mut cfg = Config::new();
    cfg.wasm_memory64(true)
        .wasm_simd(true)
        .wasm_relaxed_simd(true)
        .wasm_tail_call(true)
        .wasm_exceptions(true)
        .wasm_multi_memory(true)
        .wasm_reference_types(true)
        .wasm_function_references(true)
        .parallel_compilation(true);
    if opts.fast {
        cfg.cranelift_opt_level(OptLevel::None);
    } else {
        cfg.cranelift_opt_level(OptLevel::Speed);
    }
    if let Some(inc_dir) = &opts.inc_cache {
        let _ = fs::create_dir_all(inc_dir);
        let mut ccfg = CacheConfig::new();
        ccfg.with_directory(inc_dir);
        let c = Cache::new(ccfg).map_err(|e| format!("wtime-aot cache error: {e}"))?;
        cfg.cache(Some(c));
    }
    let engine = Engine::new(&cfg).map_err(|e| format!("wtime-aot engine error: {e}"))?;

    let bytes = fs::read(&opts.wasm_path)
        .map_err(|e| format!("failed to read {}: {e}", opts.wasm_path.display()))?;

    let module = if let Some(cache_path) = &opts.cache_path {
        let mut stamp_os = cache_path.as_os_str().to_os_string();
        stamp_os.push(".stamp");
        let stamp_path = PathBuf::from(stamp_os);
        let expected_stamp = stamp_of(&bytes, opts.fast);
        let cached =
            if fs::read_to_string(&stamp_path).ok().as_deref() == Some(expected_stamp.as_str()) {
                fs::read(cache_path)
                    .ok()
                    .and_then(|blob| unsafe { Module::deserialize(&engine, &blob) }.ok())
            } else {
                None
            };
        if let Some(m) = cached {
            m
        } else {
            let m = Module::new(&engine, &bytes)
                .map_err(|e| format!("wtime-aot compile error: {e}"))?;
            if let Ok(blob) = m.serialize() {
                if let Some(parent) = cache_path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    let _ = fs::create_dir_all(parent);
                }
                if fs::write(cache_path, blob).is_ok() {
                    let _ = fs::write(&stamp_path, expected_stamp);
                }
            }
            m
        }
    } else {
        Module::new(&engine, &bytes).map_err(|e| format!("wtime-aot compile error: {e}"))?
    };

    if opts.precompile_only {
        return Ok(0);
    }

    let mut args = Vec::with_capacity(1 + opts.program_args.len());
    args.push(opts.wasm_path.as_os_str().as_bytes().to_vec());
    args.extend_from_slice(&opts.program_args);

    let host_state = HostState::new(args);
    let mut store = Store::new(&engine, host_state);
    store.limiter(|s| &mut s.limits);
    let linker = build_linker(&engine, &module)?;
    let instance = linker
        .instantiate(&mut store, &module)
        .map_err(|e| format!("wtime-aot instantiate error: {e}"))?;

    if let Some(mem) = instance.get_memory(&mut store, "memory") {
        store.data_mut().memory = Some(mem);
    }
    if let Some(res_fn) = instance.get_func(&mut store, "goose.reserve") {
        store.data_mut().reserve_fn = Some(res_fn);
    }

    let mut exit_code: i32 = 0;
    if let Some(start) = instance.get_func(&mut store, "_start") {
        let n_res = start.ty(&store).results().len();
        let mut results = vec![Val::I32(0); n_res];
        match start.call(&mut store, &[], &mut results) {
            Ok(()) => {
                if let Some(Val::I32(c)) = results.first() {
                    exit_code = *c;
                } else if let Some(Val::I64(c)) = results.first() {
                    exit_code = *c as i32;
                }
            }
            Err(err) => {
                if let Some(c) = store.data().goose.exit_code {
                    exit_code = c;
                } else if let Some(msg) = store.data().goose.abort_message.clone() {
                    let _ = writeln!(io::stderr(), "{msg}");
                    exit_code = 1;
                } else {
                    return Err(format!("wtime-aot runtime error: {err}"));
                }
            }
        }
    }

    let _ = io::stdout().flush();
    let _ = io::stderr().flush();
    Ok(exit_code)
}

fn main() -> ExitCode {
    let opts = match parse_args() {
        Ok(o) => o,
        Err(msg) => {
            eprintln!("dd-host: {msg}");
            return ExitCode::from(2);
        }
    };
    let result = std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || run(&opts))
        .expect("spawn dd-host thread")
        .join()
        .unwrap_or_else(|_| Err("dd-host thread panicked".into()));
    match result {
        Ok(code) => ExitCode::from((code & 0xff) as u8),
        Err(msg) => {
            eprintln!("dd-host: {msg}");
            ExitCode::from(1)
        }
    }
}
