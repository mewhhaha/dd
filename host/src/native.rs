//! Memory64 bindings for the trusted Goose program only. Worker stores use
//! separate linkers and never receive native imports or host pointers.
use super::{
    HostState, Out, arg_i64, arg_u64, get_mem, host_err, read_slice_arg, reserve_and_append,
};
use std::ffi::c_void;
use wtime_aot_host::{Caller, Result, Val};

#[repr(C)]
struct Bytes {
    ptr: *mut u8,
    len: usize,
}

unsafe extern "C" {
    fn posix_signals();
    fn posix_interrupted() -> i64;
    fn posix_listen(ip: Bytes, port: i64) -> i64;
    fn posix_port(fd: i64) -> i64;
    fn posix_accept(fd: i64) -> i64;
    fn posix_close(fd: i64);
    fn posix_read(fd: i64, data: Bytes) -> i64;
    fn posix_write(fd: i64, data: Bytes) -> i64;
    fn posix_poll(fds: Bytes, timeout: i64) -> i64;

    fn evp_digest(id: i64, data: Bytes, out: Bytes) -> i64;
    fn evp_hmac(id: i64, key: Bytes, data: Bytes, out: Bytes) -> i64;
    fn evp_pbkdf2(id: i64, rounds: i64, key: Bytes, salt: Bytes, out: Bytes) -> i64;
    fn evp_hkdf(id: i64, key: Bytes, salt: Bytes, info: Bytes, out: Bytes) -> i64;
    fn evp_gcm(encrypt: i64, key: Bytes, iv: Bytes, aad: Bytes, data: Bytes, out: Bytes) -> i64;

    fn http_open() -> *mut c_void;
    fn http_close(client: *mut c_void);
    fn http_perform(
        client: *mut c_void,
        method: Bytes,
        url: Bytes,
        headers: Bytes,
        body: Bytes,
        timeout: i64,
        redirects: i64,
        effective: *mut c_void,
        head: *mut c_void,
        data: *mut c_void,
    ) -> i64;
}

pub fn install_signals() {
    unsafe { posix_signals() }
}

#[derive(Default)]
pub struct Client(*mut c_void);

impl Drop for Client {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { http_close(self.0) }
        }
    }
}

// libcurl calls back synchronously. Do not reenter Goose or grow its memory
// while the native code holds pointers to the request.
#[unsafe(no_mangle)]
unsafe extern "C" fn platform_append(sink: *mut c_void, data: *const u8, len: usize) {
    if len != 0 {
        unsafe {
            (*sink.cast::<Vec<u8>>()).extend_from_slice(std::slice::from_raw_parts(data, len))
        };
    }
}

pub fn dispatch(name: &str, caller: &mut Caller<'_, HostState>, args: &[Val]) -> Result<Out> {
    let client = &mut caller.data_mut().http;
    if name == "http_perform" && client.0.is_null() {
        client.0 = unsafe { http_open() };
        if client.0.is_null() {
            return Err(host_err("cannot initialize libcurl"));
        }
    }
    let easy = client.0;
    let memory = get_mem(caller)?;
    let data = memory.data_mut(&mut *caller);
    let len = data.len();
    let base = data.as_mut_ptr();
    let num = |i| arg_i64(args, i);
    let span = |i, width| -> Result<Bytes> {
        let (p, n) = read_slice_arg(args, i, true)?;
        let n = n
            .checked_mul(width)
            .ok_or_else(|| host_err("invalid slice length"))?;
        let p = p as usize;
        if p > len || n > len - p {
            return Err(host_err("invalid native slice"));
        }
        Ok(Bytes {
            ptr: base.wrapping_add(p),
            len: n,
        })
    };
    let bytes = |i| span(i, 1);
    // All slices above are checked against this call's memory. Native code
    // borrows them only until it returns, before any goose.reserve call.
    let result = unsafe {
        match name {
            "posix_interrupted" => posix_interrupted(),
            "posix_listen" => posix_listen(bytes(0)?, num(2)?),
            "posix_port" => posix_port(num(0)?),
            "posix_accept" => posix_accept(num(0)?),
            "posix_close" => {
                posix_close(num(0)?);
                return Ok(Out::Void);
            }
            "posix_read" => posix_read(num(0)?, bytes(1)?),
            "posix_write" => posix_write(num(0)?, bytes(1)?),
            "posix_poll" => posix_poll(span(0, 8)?, num(2)?),
            "evp_digest" => evp_digest(num(0)?, bytes(1)?, bytes(3)?),
            "evp_hmac" => evp_hmac(num(0)?, bytes(1)?, bytes(3)?, bytes(5)?),
            "evp_pbkdf2" => evp_pbkdf2(num(0)?, num(1)?, bytes(2)?, bytes(4)?, bytes(6)?),
            "evp_hkdf" => evp_hkdf(num(0)?, bytes(1)?, bytes(3)?, bytes(5)?, bytes(7)?),
            "evp_gcm" => evp_gcm(
                num(0)?,
                bytes(1)?,
                bytes(3)?,
                bytes(5)?,
                bytes(7)?,
                bytes(9)?,
            ),
            "http_perform" => {
                let mut url = Vec::<u8>::new();
                let mut head = Vec::<u8>::new();
                let mut body = Vec::<u8>::new();
                let status = http_perform(
                    easy,
                    bytes(0)?,
                    bytes(2)?,
                    bytes(4)?,
                    bytes(6)?,
                    num(8)?,
                    num(9)?,
                    (&raw mut url).cast(),
                    (&raw mut head).cast(),
                    (&raw mut body).cast(),
                );
                reserve_and_append(caller, arg_u64(args, 10)?, &url, true)?;
                if status >= 0 {
                    reserve_and_append(caller, arg_u64(args, 11)?, &head, true)?;
                    reserve_and_append(caller, arg_u64(args, 12)?, &body, true)?;
                }
                status
            }
            _ => return Err(host_err(format!("unsupported native import: {name}"))),
        }
    };
    Ok(Out::Int(result))
}
