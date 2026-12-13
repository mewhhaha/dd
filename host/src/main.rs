//! Minimal `wtime-aot-host` + Turso runner for Goose-compiled `dd` modules.
//!
//! Compiles Direct Goose Wasm64 modules ahead-of-time via `wtime-aot` (`--cache` + `--inc-cache`)
//! with zero Clang/LLVM dependencies and bridges POSIX TCP/poll, Turso SQL, outbound HTTPS,
//! WebCrypto, and standard Goose OS imports.

mod crypto;
mod db;
mod float;
mod net;
mod scriptw;

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
    args: Vec<Vec<u8>>,
    resource_dir: Option<Vec<u8>>,
    start_instant: Instant,
    next_seq: AtomicU64,
    exit_code: Option<i32>,
    abort_message: Option<String>,
    limits: StoreLimits,
    rt: tokio::runtime::Runtime,
    db: db::DbTable,
    net: net::NetTable,
    scriptw: Option<scriptw::Runtime>,
}

impl HostState {
    fn new(args: Vec<Vec<u8>>, resource_dir: Option<Vec<u8>>) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("tokio runtime init: {e}"))?;
        Ok(Self {
            memory: None,
            reserve_fn: None,
            args,
            resource_dir,
            start_instant: Instant::now(),
            next_seq: AtomicU64::new(1),
            exit_code: None,
            abort_message: None,
            limits: StoreLimitsBuilder::new().memory_size(16usize << 30).build(),
            rt,
            db: db::DbTable::new(),
            net: net::NetTable::new(),
            scriptw: None,
        })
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

fn arg_f64(vals: &[Val], idx: usize) -> Result<f64, Error> {
    match vals.get(idx) {
        Some(Val::F32(bits)) => Ok(f64::from(f32::from_bits(*bits))),
        Some(Val::F64(bits)) => Ok(f64::from_bits(*bits)),
        _ => Err(host_err("expected f64 argument")),
    }
}

fn arg_f32(vals: &[Val], idx: usize) -> Result<f32, Error> {
    match vals.get(idx) {
        Some(Val::F32(bits)) => Ok(f32::from_bits(*bits)),
        Some(Val::F64(bits)) => Ok(f64::from_bits(*bits) as f32),
        _ => Err(host_err("expected f32 argument")),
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

fn pure_frexp(x: f64) -> (f64, i32) {
    if x == 0.0 || !x.is_finite() {
        return (x, 0);
    }
    let mut bits = x.to_bits();
    let mut exp = ((bits >> 52) & 0x7ff) as i32;
    let mut adjust = 0i32;
    if exp == 0 {
        let scaled = x * f64::from_bits(0x4350_0000_0000_0000);
        bits = scaled.to_bits();
        exp = ((bits >> 52) & 0x7ff) as i32;
        adjust = -54;
    }
    let e = exp - 1022 + adjust;
    let mant = f64::from_bits((bits & 0x800f_ffff_ffff_ffff) | (1022u64 << 52));
    (mant, e)
}

fn pure_ldexp(mut x: f64, mut exp: i32) -> f64 {
    if x == 0.0 || !x.is_finite() || exp == 0 {
        return x;
    }
    while exp > 1023 {
        x *= f64::from_bits(0x7fe0_0000_0000_0000);
        exp -= 1023;
        if !x.is_finite() {
            return x;
        }
    }
    while exp < -1022 {
        x *= f64::from_bits(0x0010_0000_0000_0000);
        exp += 1022;
        if x == 0.0 {
            return x;
        }
    }
    let factor = f64::from_bits(((exp + 1023) as u64) << 52);
    x * factor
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
    let header_wide = matches!(params.last(), Some(ValType::I64));
    match (module, name) {
        // --- Core Goose runtime imports ---
        ("goose", "write") => {
            let ptr = arg_u64(args, 0)?;
            let len = arg_u64(args, 1)? as usize;
            let data = read_mem(caller, ptr, len)?;
            let _ = io::stdout().write_all(&data);
            Ok(Out::Void)
        }
        ("goose", "print_i64") => {
            let _ = write!(io::stdout(), "{}", arg_i64(args, 0)?);
            Ok(Out::Void)
        }
        ("goose", "print_u64") => {
            let _ = write!(io::stdout(), "{}", arg_u64(args, 0)?);
            Ok(Out::Void)
        }
        ("goose", "print_f64") => {
            let _ = io::stdout().write_all(float::f64_text(arg_f64(args, 0)?).as_bytes());
            Ok(Out::Void)
        }
        ("goose", "print_f32") => {
            let _ = io::stdout().write_all(float::f32_text(arg_f32(args, 0)?).as_bytes());
            Ok(Out::Void)
        }
        ("goose", "print_bool") => {
            let _ = io::stdout().write_all(if arg_i64(args, 0)? != 0 {
                b"true"
            } else {
                b"false"
            });
            Ok(Out::Void)
        }
        ("goose", "newline") => {
            let _ = io::stdout().write_all(b"\n");
            Ok(Out::Void)
        }
        ("goose", "format_f64") => {
            let ptr = arg_u64(args, 0)?;
            let text = float::f64_text(arg_f64(args, 1)?);
            let bytes = text.as_bytes();
            if bytes.len() > 32 {
                return Err(host_err("formatted float exceeds host buffer"));
            }
            write_mem(caller, ptr, bytes)?;
            Ok(Out::Int(bytes.len() as i64))
        }
        ("goose", "format_f32") => {
            let ptr = arg_u64(args, 0)?;
            let text = float::f32_text(arg_f32(args, 1)?);
            let bytes = text.as_bytes();
            if bytes.len() > 32 {
                return Err(host_err("formatted float exceeds host buffer"));
            }
            write_mem(caller, ptr, bytes)?;
            Ok(Out::Int(bytes.len() as i64))
        }
        ("goose", "abort") => {
            let ptr = arg_u64(args, 0)?;
            let len = arg_u64(args, 1)? as usize;
            let line = arg_i64(args, 2)?;
            let msg = read_mem(caller, ptr, len)?;
            let text = format!(
                "goose runtime error: {} (line {line})",
                String::from_utf8_lossy(&msg)
            );
            caller.data_mut().abort_message = Some(text.clone());
            Err(host_err(text))
        }
        ("goose", "exit") => {
            let code = arg_i64(args, 0)? as i32;
            caller.data_mut().exit_code = Some(code);
            Err(host_err(format!("exit:{code}")))
        }

        // --- Math imports ---
        ("env", "frexp") => {
            let (mant, exp) = pure_frexp(arg_f64(args, 0)?);
            let ptr = arg_u64(args, 1)?;
            write_mem(caller, ptr, &exp.to_le_bytes())?;
            Ok(Out::F64(mant))
        }
        ("env", "ldexp") => Ok(Out::F64(pure_ldexp(
            arg_f64(args, 0)?,
            arg_i64(args, 1)? as i32,
        ))),
        ("env", "acosh" | "gs_acosh") => Ok(Out::F64(arg_f64(args, 0)?.acosh())),
        ("env", "asinh" | "gs_asinh") => Ok(Out::F64(arg_f64(args, 0)?.asinh())),
        ("env", "atanh" | "gs_atanh") => Ok(Out::F64(arg_f64(args, 0)?.atanh())),
        ("env", "sinh" | "gs_sinh") => Ok(Out::F64(arg_f64(args, 0)?.sinh())),
        ("env", "gs_sinhf") => Ok(Out::F32(arg_f32(args, 0)?.sinh())),
        ("env", "cosh" | "gs_cosh") => Ok(Out::F64(arg_f64(args, 0)?.cosh())),
        ("env", "gs_coshf") => Ok(Out::F32(arg_f32(args, 0)?.cosh())),
        ("env", "tanh" | "gs_tanh") => Ok(Out::F64(arg_f64(args, 0)?.tanh())),
        ("env", "gs_tanhf") => Ok(Out::F32(arg_f32(args, 0)?.tanh())),
        ("env", "exp2" | "gs_exp2") => Ok(Out::F64(arg_f64(args, 0)?.exp2())),
        ("env", "gs_exp2f") => Ok(Out::F32(arg_f32(args, 0)?.exp2())),
        ("env", "sin" | "gs_sin") => Ok(Out::F64(arg_f64(args, 0)?.sin())),
        ("env", "gs_sinf") => Ok(Out::F32(arg_f32(args, 0)?.sin())),
        ("env", "cos" | "gs_cos") => Ok(Out::F64(arg_f64(args, 0)?.cos())),
        ("env", "gs_cosf") => Ok(Out::F32(arg_f32(args, 0)?.cos())),
        ("env", "tan" | "gs_tan") => Ok(Out::F64(arg_f64(args, 0)?.tan())),
        ("env", "gs_tanf") => Ok(Out::F32(arg_f32(args, 0)?.tan())),
        ("env", "asin" | "gs_asin") => Ok(Out::F64(arg_f64(args, 0)?.asin())),
        ("env", "gs_asinf") => Ok(Out::F32(arg_f32(args, 0)?.asin())),
        ("env", "acos" | "gs_acos") => Ok(Out::F64(arg_f64(args, 0)?.acos())),
        ("env", "gs_acosf") => Ok(Out::F32(arg_f32(args, 0)?.acos())),
        ("env", "atan" | "gs_atan") => Ok(Out::F64(arg_f64(args, 0)?.atan())),
        ("env", "gs_atanf") => Ok(Out::F32(arg_f32(args, 0)?.atan())),
        ("env", "atan2" | "gs_atan2") => Ok(Out::F64(arg_f64(args, 0)?.atan2(arg_f64(args, 1)?))),
        ("env", "gs_atan2f") => Ok(Out::F32(arg_f32(args, 0)?.atan2(arg_f32(args, 1)?))),
        ("env", "exp" | "gs_exp") => Ok(Out::F64(arg_f64(args, 0)?.exp())),
        ("env", "gs_expf") => Ok(Out::F32(arg_f32(args, 0)?.exp())),
        ("env", "log" | "gs_log") => Ok(Out::F64(arg_f64(args, 0)?.ln())),
        ("env", "gs_logf") => Ok(Out::F32(arg_f32(args, 0)?.ln())),
        ("env", "log2" | "gs_log2") => Ok(Out::F64(arg_f64(args, 0)?.log2())),
        ("env", "gs_log2f") => Ok(Out::F32(arg_f32(args, 0)?.log2())),
        ("env", "log10" | "gs_log10") => Ok(Out::F64(arg_f64(args, 0)?.log10())),
        ("env", "gs_log10f") => Ok(Out::F32(arg_f32(args, 0)?.log10())),
        ("env", "pow" | "gs_pow") => Ok(Out::F64(arg_f64(args, 0)?.powf(arg_f64(args, 1)?))),
        ("env", "gs_powf") => Ok(Out::F32(arg_f32(args, 0)?.powf(arg_f32(args, 1)?))),
        ("env", "gs_mul_add") => Ok(Out::F64(
            arg_f64(args, 0)?.mul_add(arg_f64(args, 1)?, arg_f64(args, 2)?),
        )),
        ("env", "gs_mul_addf") => Ok(Out::F32(
            arg_f32(args, 0)?.mul_add(arg_f32(args, 1)?, arg_f32(args, 2)?),
        )),
        ("env", "round" | "gs_round") => Ok(Out::F64(arg_f64(args, 0)?.round())),
        ("env", "roundf" | "gs_roundf") => Ok(Out::F32(arg_f32(args, 0)?.round())),
        ("env", "floor" | "gs_floor") => Ok(Out::F64(arg_f64(args, 0)?.floor())),
        ("env", "floorf" | "gs_floorf") => Ok(Out::F32(arg_f32(args, 0)?.floor())),
        ("env", "ceil" | "gs_ceil") => Ok(Out::F64(arg_f64(args, 0)?.ceil())),
        ("env", "ceilf" | "gs_ceilf") => Ok(Out::F32(arg_f32(args, 0)?.ceil())),
        ("env", "trunc" | "gs_trunc") => Ok(Out::F64(arg_f64(args, 0)?.trunc())),
        ("env", "truncf" | "gs_truncf") => Ok(Out::F32(arg_f32(args, 0)?.trunc())),
        ("env", "sqrt" | "gs_sqrt") => Ok(Out::F64(arg_f64(args, 0)?.sqrt())),
        ("env", "sqrtf" | "gs_sqrtf") => Ok(Out::F32(arg_f32(args, 0)?.sqrt())),
        ("env", "copysign" | "gs_copysign") => {
            Ok(Out::F64(arg_f64(args, 0)?.copysign(arg_f64(args, 1)?)))
        }
        ("env", "copysignf" | "gs_copysignf") => {
            Ok(Out::F32(arg_f32(args, 0)?.copysign(arg_f32(args, 1)?)))
        }
        ("env", "hypot" | "gs_hypot") => Ok(Out::F64(arg_f64(args, 0)?.hypot(arg_f64(args, 1)?))),
        ("env", "gs_hypotf") => Ok(Out::F32(arg_f32(args, 0)?.hypot(arg_f32(args, 1)?))),
        ("env", "cbrt" | "gs_cbrt") => Ok(Out::F64(arg_f64(args, 0)?.cbrt())),
        ("env", "gs_cbrtf") => Ok(Out::F32(arg_f32(args, 0)?.cbrt())),
        ("env", "expm1" | "gs_expm1") => Ok(Out::F64(arg_f64(args, 0)?.exp_m1())),
        ("env", "gs_expm1f") => Ok(Out::F32(arg_f32(args, 0)?.exp_m1())),
        ("env", "log1p" | "gs_log1p") => Ok(Out::F64(arg_f64(args, 0)?.ln_1p())),
        ("env", "gs_log1pf") => Ok(Out::F32(arg_f32(args, 0)?.ln_1p())),
        ("env", "fmod" | "gs_fmod") => Ok(Out::F64(arg_f64(args, 0)? % arg_f64(args, 1)?)),
        ("env", "fmodf" | "gs_fmodf") => Ok(Out::F32(arg_f32(args, 0)? % arg_f32(args, 1)?)),
        ("env", "gs_trim_memory") => Ok(Out::Int(0)),
        ("env", "gs_f64_digits") => {
            let x = arg_f64(args, 0)?;
            let is_wide = args.len() > 3;
            let (ptr, len) = read_slice_arg(args, 1, is_wide)?;
            let point_ptr = arg_u64(args, if is_wide { 3 } else { 2 })?;
            if !x.is_finite() || x == 0.0 {
                return Ok(Out::Int(0));
            }
            let (digits_num, exp) = float::f64_shortest(x.abs());
            let digits_str = digits_num.to_string();
            let trimmed = digits_str.trim_end_matches('0').as_bytes();
            let point = i64::from(exp) + 1;
            let n = trimmed.len().min(len);
            if n > 0 {
                write_mem(caller, ptr, &trimmed[..n])?;
            }
            write_mem(caller, point_ptr, &point.to_le_bytes())?;
            Ok(Out::Int(n as i64))
        }

        // --- Standard Goose OS imports ---
        ("env", "gs_os_write_stdout") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let data = read_mem(caller, ptr, len)?;
            let _ = io::stdout().write_all(&data);
            Ok(Out::Void)
        }
        ("env", "gs_os_write_stderr") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let data = read_mem(caller, ptr, len)?;
            let _ = io::stderr().write_all(&data);
            Ok(Out::Void)
        }
        ("env", "gs_os_flush_stdout" | "emscripten_notify_memory_growth") => {
            let _ = io::stdout().flush();
            Ok(Out::Void)
        }
        ("env", "gs_os_arg_count") => Ok(Out::Int(caller.data().args.len() as i64)),
        ("env", "gs_os_arg") => {
            let idx = arg_i64(args, 0)? as usize;
            let header = arg_u64(args, 1)?;
            let data = caller.data().args.get(idx).cloned().unwrap_or_default();
            reserve_and_append(caller, header, &data, header_wide)?;
            Ok(Out::Void)
        }
        ("env", "gs_os_getenv") => {
            let is_wide = args.len() > 2;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let header = arg_u64(args, if is_wide { 2 } else { 1 })?;
            let key = read_mem(caller, ptr, len)?;
            match std::env::var_os(OsStr::from_bytes(&key)) {
                Some(val) => {
                    reserve_and_append(caller, header, val.as_bytes(), header_wide)?;
                    Ok(Out::Int(1))
                }
                None => Ok(Out::Int(0)),
            }
        }
        ("env", "gs_os_resource_dir") => {
            let header = arg_u64(args, 0)?;
            if let Some(bytes) = caller.data().resource_dir.clone() {
                reserve_and_append(caller, header, &bytes, header_wide)?;
                Ok(Out::Int(1))
            } else {
                Ok(Out::Int(0))
            }
        }
        ("env", "gs_os_read_file") => {
            let is_wide = args.len() > 2;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let header = arg_u64(args, if is_wide { 2 } else { 1 })?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            match fs::read(&path) {
                Ok(data) => {
                    reserve_and_append(caller, header, &data, header_wide)?;
                    Ok(Out::Int(1))
                }
                Err(_) => Ok(Out::Int(0)),
            }
        }
        ("env", "gs_os_read_file_range") => {
            let is_wide = args.len() > 4;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let at = if is_wide { 2 } else { 1 };
            let offset = arg_i64(args, at)?;
            let limit = arg_i64(args, at + 1)?;
            let header = arg_u64(args, at + 2)?;
            if offset < 0 || limit < 0 {
                return Ok(Out::Int(-1));
            }
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            let Ok(file) = File::open(&path) else {
                return Ok(Out::Int(-1));
            };
            let mut buf = vec![0u8; limit as usize];
            let Ok(n) = file.read_at(&mut buf, offset as u64) else {
                return Ok(Out::Int(-1));
            };
            buf.truncate(n);
            reserve_and_append(caller, header, &buf, header_wide)?;
            Ok(Out::Int(n as i64))
        }
        ("env", "gs_os_write_file" | "gs_os_append_file") => {
            let is_wide = args.len() > 2;
            let (p_ptr, p_len) = read_slice_arg(args, 0, is_wide)?;
            let (d_ptr, d_len) = read_slice_arg(args, if is_wide { 2 } else { 1 }, is_wide)?;
            let path = path_from_bytes(&read_mem(caller, p_ptr, p_len)?);
            let data = read_mem(caller, d_ptr, d_len)?;
            let mut opts = OpenOptions::new();
            opts.write(true).create(true);
            if name == "gs_os_append_file" {
                opts.append(true);
            } else {
                opts.truncate(true);
            }
            let ok = opts
                .open(&path)
                .and_then(|mut f| f.write_all(&data))
                .is_ok();
            Ok(Out::Int(i64::from(ok)))
        }
        ("env", "gs_os_write_file_atomic") => {
            let is_wide = args.len() > 2;
            let (p_ptr, p_len) = read_slice_arg(args, 0, is_wide)?;
            let (d_ptr, d_len) = read_slice_arg(args, if is_wide { 2 } else { 1 }, is_wide)?;
            let target = path_from_bytes(&read_mem(caller, p_ptr, p_len)?);
            let data = read_mem(caller, d_ptr, d_len)?;
            let seq = caller.data().next_seq.fetch_add(1, Ordering::Relaxed);
            let mut tmp = target.as_os_str().to_os_string();
            tmp.push(format!(".tmp-{}-{seq}", std::process::id()));
            let tmp_path = PathBuf::from(tmp);
            let ok = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
                .and_then(|mut f| {
                    f.write_all(&data)?;
                    f.sync_all()
                })
                .and_then(|()| fs::rename(&tmp_path, &target))
                .is_ok();
            if !ok {
                let _ = fs::remove_file(&tmp_path);
            }
            Ok(Out::Int(i64::from(ok)))
        }
        ("env", "gs_os_file_exists") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            Ok(Out::Int(i64::from(path.is_file())))
        }
        ("env", "gs_os_remove_file") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            Ok(Out::Int(i64::from(fs::remove_file(&path).is_ok())))
        }
        ("env", "gs_os_rename_file") => {
            let is_wide = args.len() > 2;
            let (a_ptr, a_len) = read_slice_arg(args, 0, is_wide)?;
            let (b_ptr, b_len) = read_slice_arg(args, if is_wide { 2 } else { 1 }, is_wide)?;
            let src = path_from_bytes(&read_mem(caller, a_ptr, a_len)?);
            let dst = path_from_bytes(&read_mem(caller, b_ptr, b_len)?);
            Ok(Out::Int(i64::from(fs::rename(&src, &dst).is_ok())))
        }
        ("env", "gs_os_make_dir") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            let ok = match fs::create_dir_all(&path) {
                Ok(()) => true,
                Err(_) => path.is_dir(),
            };
            Ok(Out::Int(i64::from(ok)))
        }
        ("env", "gs_os_is_dir") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            Ok(Out::Int(i64::from(path.is_dir())))
        }
        ("env", "gs_os_remove_dir") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            Ok(Out::Int(i64::from(fs::remove_dir(&path).is_ok())))
        }
        ("env", "gs_os_list_dir") => {
            let is_wide = args.len() > 2;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let header = arg_u64(args, if is_wide { 2 } else { 1 })?;
            let path = path_from_bytes(&read_mem(caller, ptr, len)?);
            match fs::read_dir(&path) {
                Ok(rd) => {
                    let mut names: Vec<Vec<u8>> = Vec::new();
                    for item in rd.flatten() {
                        let b = item.file_name().into_vec();
                        if !b.contains(&b'\n') {
                            names.push(b);
                        }
                    }
                    names.sort();
                    let mut out = Vec::new();
                    for n in names {
                        out.extend_from_slice(&n);
                        out.push(b'\n');
                    }
                    reserve_and_append(caller, header, &out, header_wide)?;
                    Ok(Out::Int(1))
                }
                Err(_) => Ok(Out::Int(0)),
            }
        }
        ("env", "gs_os_read_line") => {
            let header = arg_u64(args, 0)?;
            let mut stdin = io::stdin().lock();
            let mut line = Vec::new();
            let mut byte = [0u8; 1];
            let mut got_any = false;
            loop {
                match stdin.read(&mut byte) {
                    Ok(0) => break,
                    Ok(_) => {
                        got_any = true;
                        if byte[0] == b'\n' {
                            break;
                        }
                        line.push(byte[0]);
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            if !got_any {
                return Ok(Out::Int(0));
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            reserve_and_append(caller, header, &line, header_wide)?;
            Ok(Out::Int(1))
        }
        ("env", "gs_os_read_stdin") => {
            let header = arg_u64(args, 0)?;
            let mut data = Vec::new();
            let _ = io::stdin().lock().read_to_end(&mut data);
            reserve_and_append(caller, header, &data, header_wide)?;
            Ok(Out::Void)
        }
        ("env", "gs_os_read_stdin_max") => {
            let header = arg_u64(args, 0)?;
            let limit = arg_i64(args, 1)?;
            if limit <= 0 {
                return Ok(Out::Int(0));
            }
            let mut data = Vec::new();
            let _ = io::stdin().lock().take(limit as u64).read_to_end(&mut data);
            if data.is_empty() {
                return Ok(Out::Int(0));
            }
            let ctrl_wide = matches!(params.first(), Some(ValType::I64));
            reserve_and_append(caller, header, &data, ctrl_wide)?;
            Ok(Out::Int(1))
        }
        ("env", "gs_find_any") => {
            let is_wide = args.len() > 2;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let set_ptr = arg_u64(args, if is_wide { 2 } else { 1 })?;
            let data = read_mem(caller, ptr, len)?;
            let table = read_mem(caller, set_ptr, 256)?;
            let found = data.iter().position(|&b| table[usize::from(b)] != 0);
            Ok(Out::Int(found.map_or(-1, |i| i as i64)))
        }
        ("env", "gs_find_pair") => {
            let is_wide = args.len() > 4;
            let (ptr, len) = read_slice_arg(args, 0, is_wide)?;
            let base = if is_wide { 2 } else { 1 };
            let first_ptr = arg_u64(args, base)?;
            let distance = arg_i64(args, base + 1)?;
            let second_ptr = arg_u64(args, base + 2)?;
            if distance < 0 || (distance as usize) >= len {
                return Ok(Out::Int(-1));
            }
            let d = distance as usize;
            let data = read_mem(caller, ptr, len)?;
            let first = read_mem(caller, first_ptr, 256)?;
            let second = read_mem(caller, second_ptr, 256)?;
            let found = (0..data.len() - d).find(|&i| {
                first[usize::from(data[i])] != 0 && second[usize::from(data[i + d])] != 0
            });
            Ok(Out::Int(found.map_or(-1, |i| i as i64)))
        }
        ("env", "gs_os_clock_ns") => Ok(Out::Int(
            caller.data().start_instant.elapsed().as_nanos() as i64
        )),
        ("env", "gs_os_time_ns") => {
            let ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as i64;
            Ok(Out::Int(ns))
        }
        ("env", "gs_os_sleep_ms") => {
            let ms = arg_i64(args, 0)?;
            if ms > 0 {
                std::thread::sleep(Duration::from_millis(ms as u64));
            }
            Ok(Out::Void)
        }
        ("env", "gs_os_random_u64") => {
            let mut buf = [0u8; 8];
            let _ = File::open("/dev/urandom").and_then(|mut f| f.read_exact(&mut buf));
            Ok(Out::Int(u64::from_le_bytes(buf) as i64))
        }
        ("env", "gs_os_random_bytes") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            if len > 0 {
                let mut buf = vec![0u8; len];
                let ok = File::open("/dev/urandom")
                    .and_then(|mut f| f.read_exact(&mut buf))
                    .is_ok();
                if !ok {
                    return Ok(Out::Int(0));
                }
                write_mem(caller, ptr, &buf)?;
            }
            Ok(Out::Int(1))
        }

        // --- dd host networking bridge ---
        ("env", "dd_net_listen") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let bytes = read_mem(caller, ptr, len)?;
            let s = String::from_utf8_lossy(&bytes);
            Ok(Out::Int(caller.data_mut().net.listen(&s)))
        }
        ("env", "dd_net_local_port") => {
            let handle = arg_i64(args, 0)?;
            Ok(Out::Int(caller.data().net.local_port(handle)))
        }
        ("env", "dd_net_accept") => {
            let handle = arg_i64(args, 0)?;
            Ok(Out::Int(caller.data_mut().net.accept(handle)))
        }
        ("env", "dd_net_read") => {
            let conn = arg_i64(args, 0)?;
            let max_bytes = arg_i64(args, 1)?.max(0) as usize;
            let header = arg_u64(args, 2)?;
            let (rc, data) = caller.data_mut().net.read(conn, max_bytes);
            if rc > 0 {
                reserve_and_append(caller, header, &data, header_wide)?;
            }
            Ok(Out::Int(rc))
        }
        ("env", "dd_net_write") => {
            let conn = arg_i64(args, 0)?;
            let (ptr, len) = read_slice_arg(args, 1, args.len() > 2)?;
            let data = read_mem(caller, ptr, len)?;
            Ok(Out::Int(caller.data_mut().net.write(conn, &data)))
        }
        ("env", "dd_net_close") => {
            let handle = arg_i64(args, 0)?;
            caller.data_mut().net.close(handle);
            Ok(Out::Void)
        }
        ("env", "dd_net_poll") => {
            let timeout_ms = arg_i64(args, 0)?;
            let watch_stdin = arg_i64(args, 1)? != 0;
            let is_wide = args.len() > 4;
            let (w_ptr, w_len) = read_slice_arg(args, 2, is_wide)?;
            let header = arg_u64(args, if is_wide { 4 } else { 3 })?;
            let w_bytes = read_mem(caller, w_ptr, w_len)?;
            let events = caller
                .data_mut()
                .net
                .poll(timeout_ms, watch_stdin, &w_bytes);
            let count = (events.len() / 16) as i64;
            if !events.is_empty() {
                reserve_and_append(caller, header, &events, header_wide)?;
            }
            Ok(Out::Int(count))
        }
        ("env", "dd_stdin_read_nb") => {
            let max_bytes = arg_i64(args, 0)?.max(0) as usize;
            let header = arg_u64(args, 1)?;
            let (rc, data) = caller.data_mut().net.stdin_read_nb(max_bytes);
            if rc > 0 {
                reserve_and_append(caller, header, &data, header_wide)?;
            }
            Ok(Out::Int(rc))
        }
        ("env", "dd_signal_interrupted") => Ok(Out::Int(i64::from(net::is_interrupted()))),

        ("env", "dd_scriptw_step") => scriptw::step(caller, args, header_wide),

        // --- dd host Turso SQL bridge ---
        ("env", "dd_db_open") => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let bytes = read_mem(caller, ptr, len)?;
            let path = String::from_utf8_lossy(&bytes).into_owned();
            let state = caller.data_mut();
            let id = state.db.open(&state.rt, &path);
            Ok(Out::Int(id))
        }
        ("env", "dd_db_exec") => {
            let handle = arg_i64(args, 0)?;
            let is_wide = args.len() > 3;
            let (s_ptr, s_len) = read_slice_arg(args, 1, is_wide)?;
            let (p_ptr, p_len) = read_slice_arg(args, if is_wide { 3 } else { 2 }, is_wide)?;
            let sql_bytes = read_mem(caller, s_ptr, s_len)?;
            let params_bytes = read_mem(caller, p_ptr, p_len)?;
            let sql = String::from_utf8_lossy(&sql_bytes).into_owned();
            let state = caller.data_mut();
            let rc = state.db.exec(&state.rt, handle, &sql, &params_bytes);
            Ok(Out::Int(rc))
        }
        ("env", "dd_db_query") => {
            let handle = arg_i64(args, 0)?;
            let is_wide = args.len() > 4;
            let (s_ptr, s_len) = read_slice_arg(args, 1, is_wide)?;
            let (p_ptr, p_len) = read_slice_arg(args, if is_wide { 3 } else { 2 }, is_wide)?;
            let header = arg_u64(args, if is_wide { 5 } else { 3 })?;
            let sql_bytes = read_mem(caller, s_ptr, s_len)?;
            let params_bytes = read_mem(caller, p_ptr, p_len)?;
            let sql = String::from_utf8_lossy(&sql_bytes).into_owned();
            let res = {
                let state = caller.data_mut();
                state.db.query(&state.rt, handle, &sql, &params_bytes)
            };
            match res {
                Ok((count, framed)) => {
                    reserve_and_append(caller, header, &framed, header_wide)?;
                    Ok(Out::Int(count))
                }
                Err(code) => Ok(Out::Int(code)),
            }
        }
        ("env", "dd_db_checkpoint") => {
            let handle = arg_i64(args, 0)?;
            let state = caller.data_mut();
            Ok(Out::Int(state.db.checkpoint(&state.rt, handle)))
        }
        ("env", "dd_db_last_error") => {
            let header = arg_u64(args, 0)?;
            let err = caller.data().db.last_error.as_bytes().to_vec();
            reserve_and_append(caller, header, &err, header_wide)?;
            Ok(Out::Void)
        }
        ("env", "dd_db_close") => {
            let handle = arg_i64(args, 0)?;
            caller.data_mut().db.close(handle);
            Ok(Out::Void)
        }

        // --- dd host outbound HTTP/HTTPS client ---
        ("env", "dd_http_request") => {
            let is_wide = args.len() > 2;
            let (r_ptr, r_len) = read_slice_arg(args, 0, is_wide)?;
            let header = arg_u64(args, if is_wide { 2 } else { 1 })?;
            let req_bytes = read_mem(caller, r_ptr, r_len)?;
            let res = {
                let state = caller.data_mut();
                state.net.http_request(&state.rt, &req_bytes)
            };
            match res {
                Ok(resp_bytes) => {
                    reserve_and_append(caller, header, &resp_bytes, header_wide)?;
                    Ok(Out::Int(0))
                }
                Err(msg) => {
                    reserve_and_append(caller, header, msg.as_bytes(), header_wide)?;
                    Ok(Out::Int(-1))
                }
            }
        }

        // --- dd host WebCrypto helper ---
        ("env", "dd_crypto_op") => {
            let op = arg_i64(args, 0)?;
            let is_wide = args.len() > 3;
            let (p_ptr, p_len) = read_slice_arg(args, 1, is_wide)?;
            let header = arg_u64(args, if is_wide { 3 } else { 2 })?;
            let payload = read_mem(caller, p_ptr, p_len)?;
            match crypto::run_crypto_op(op, &payload) {
                Ok(out) => {
                    reserve_and_append(caller, header, &out, header_wide)?;
                    Ok(Out::Int(0))
                }
                Err(()) => Ok(Out::Int(-1)),
            }
        }

        // --- dd misc OS ---
        ("env", "dd_os_cwd") => {
            let header = arg_u64(args, 0)?;
            match std::env::current_dir() {
                Ok(dir) => {
                    reserve_and_append(caller, header, dir.as_os_str().as_bytes(), header_wide)?;
                    Ok(Out::Int(0))
                }
                Err(_) => Ok(Out::Int(-1)),
            }
        }
        ("env", "dd_os_pid") => Ok(Out::Int(i64::from(std::process::id()))),
        ("env", "dd_os_exit") => {
            let code = arg_i64(args, 0)? as i32;
            caller.data_mut().exit_code = Some(code);
            Err(host_err(format!("exit:{code}")))
        }

        _ => Err(host_err(format!(
            "unsupported host import {module}::{name}"
        ))),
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
    net::install_signal_handlers();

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

    let resource_dir = fs::canonicalize(&opts.wasm_path).ok().and_then(|p| {
        p.parent().map(|d| {
            let mut b = d.as_os_str().as_bytes().to_vec();
            if !b.ends_with(b"/") {
                b.push(b'/');
            }
            b
        })
    });

    let mut args = Vec::with_capacity(1 + opts.program_args.len());
    args.push(opts.wasm_path.as_os_str().as_bytes().to_vec());
    args.extend_from_slice(&opts.program_args);

    let host_state = HostState::new(args, resource_dir)?;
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
                if let Some(c) = store.data().exit_code {
                    exit_code = c;
                } else if let Some(msg) = store.data().abort_message.clone() {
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
