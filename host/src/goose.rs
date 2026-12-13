//! Standard imports emitted by goosew for dd's memory64 targets.
//! Application capabilities are linked separately.
use super::{
    HostState, Out, arg_i64, arg_u64, host_err, path_from_bytes, read_mem, read_slice_arg,
    reserve_and_append, write_mem,
};
use std::ffi::OsStr;
use std::fs;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::io::{self, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use wtime_aot_host::{Caller, Error, Val, ValType};
use wtime_aot_rt::float;

pub struct State {
    args: Vec<Vec<u8>>,
    start_instant: Instant,
    next_seq: AtomicU64,
    pub exit_code: Option<i32>,
    pub abort_message: Option<String>,
}

impl State {
    pub fn new(args: Vec<Vec<u8>>) -> Self {
        Self {
            args,
            start_instant: Instant::now(),
            next_seq: AtomicU64::new(1),
            exit_code: None,
            abort_message: None,
        }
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

#[link(name = "m")]
unsafe extern "C" {
    fn frexp(x: f64, exponent: *mut i32) -> f64;
    fn ldexp(x: f64, exponent: i32) -> f64;
}

// gs_f64_digits needs the same shortest representation as goose.format_f64,
// but separates the significant digits from the decimal point position.
fn digits(x: f64) -> (String, i64) {
    let text = float::f64_text(x.abs());
    let (mantissa, exponent) = match text.split_once('e') {
        Some((m, e)) => (m, e.parse::<i64>().expect("wtime decimal exponent")),
        None => (text.as_str(), 0),
    };
    let point = mantissa.find('.').unwrap_or(mantissa.len()) as i64;
    let digits = mantissa.replace('.', "");
    let leading = digits.len() - digits.trim_start_matches('0').len();
    (
        digits.trim_matches('0').to_owned(),
        point + exponent - leading as i64,
    )
}

pub(super) fn dispatch(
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
            caller.data_mut().goose.abort_message = Some(text.clone());
            Err(host_err(text))
        }
        ("goose", "exit") | ("env", "process_exit") => {
            let code = arg_i64(args, 0)? as i32;
            caller.data_mut().goose.exit_code = Some(code);
            Err(host_err(format!("exit:{code}")))
        }

        // --- Math imports ---
        ("env", "frexp") => {
            let mut exp = 0;
            let mant = unsafe { frexp(arg_f64(args, 0)?, &mut exp) };
            let ptr = arg_u64(args, 1)?;
            write_mem(caller, ptr, &exp.to_le_bytes())?;
            Ok(Out::F64(mant))
        }
        ("env", "ldexp") => Ok(Out::F64(unsafe {
            ldexp(arg_f64(args, 0)?, arg_i64(args, 1)? as i32)
        })),
        ("env", "gs_mul_add") => Ok(Out::F64(
            arg_f64(args, 0)?.mul_add(arg_f64(args, 1)?, arg_f64(args, 2)?),
        )),
        ("env", "gs_mul_addf") => Ok(Out::F32(
            arg_f32(args, 0)?.mul_add(arg_f32(args, 1)?, arg_f32(args, 2)?),
        )),
        ("env", "gs_f64_digits") => {
            let x = arg_f64(args, 0)?;
            let is_wide = args.len() > 3;
            let (ptr, len) = read_slice_arg(args, 1, is_wide)?;
            let point_ptr = arg_u64(args, if is_wide { 3 } else { 2 })?;
            if !x.is_finite() || x == 0.0 {
                return Ok(Out::Int(0));
            }
            let (text, point) = digits(x);
            let trimmed = text.as_bytes();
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
        ("env", "gs_os_arg_count") => Ok(Out::Int(caller.data().goose.args.len() as i64)),
        ("env", "gs_os_arg") => {
            let idx = arg_i64(args, 0)? as usize;
            let header = arg_u64(args, 1)?;
            let data = caller
                .data()
                .goose
                .args
                .get(idx)
                .cloned()
                .unwrap_or_default();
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
        ("env", "gs_os_write_file_atomic") => {
            let is_wide = args.len() > 2;
            let (p_ptr, p_len) = read_slice_arg(args, 0, is_wide)?;
            let (d_ptr, d_len) = read_slice_arg(args, if is_wide { 2 } else { 1 }, is_wide)?;
            let target = path_from_bytes(&read_mem(caller, p_ptr, p_len)?);
            let data = read_mem(caller, d_ptr, d_len)?;
            let seq = caller.data().goose.next_seq.fetch_add(1, Ordering::Relaxed);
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
        ("env", "gs_os_clock_ns") => Ok(Out::Int(
            caller.data().goose.start_instant.elapsed().as_nanos() as i64,
        )),
        ("env", "gs_os_time_ns") => {
            let ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as i64;
            Ok(Out::Int(ns))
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

        _ => Err(host_err(format!(
            "unsupported host import {module}::{name}"
        ))),
    }
}
