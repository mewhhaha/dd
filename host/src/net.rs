//! Non-blocking POSIX TCP networking, poll(), stdin non-blocking read, signal handling,
//! and outbound HTTP/HTTPS client (`reqwest`) for Goose-compiled dd binaries.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_sig: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

pub fn install_signal_handlers() {
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0; // Do NOT set SA_RESTART so poll() wakes on SIGINT/SIGTERM.
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }
}

pub fn is_interrupted() -> bool {
    INTERRUPTED.load(Ordering::SeqCst)
}

enum NetHandle {
    Listener(TcpListener),
    Stream(TcpStream),
}

impl NetHandle {
    fn raw_fd(&self) -> RawFd {
        match self {
            NetHandle::Listener(l) => l.as_raw_fd(),
            NetHandle::Stream(s) => s.as_raw_fd(),
        }
    }
}

pub struct NetTable {
    next_id: i64,
    handles: HashMap<i64, NetHandle>,
    stdin_nonblock: bool,
    http_client: Option<reqwest::Client>,
    http_client_no_redirect: Option<reqwest::Client>,
}

impl NetTable {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            handles: HashMap::new(),
            stdin_nonblock: false,
            http_client: None,
            http_client_no_redirect: None,
        }
    }

    pub fn listen(&mut self, addr_str: &str) -> i64 {
        let Ok(addr) = addr_str.parse::<SocketAddr>() else {
            return -2;
        };
        let Ok(listener) = TcpListener::bind(addr) else {
            return -1;
        };
        if listener.set_nonblocking(true).is_err() {
            return -1;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.handles.insert(id, NetHandle::Listener(listener));
        id
    }

    pub fn local_port(&self, handle: i64) -> i64 {
        match self.handles.get(&handle) {
            Some(NetHandle::Listener(l)) => l.local_addr().map_or(-1, |a| i64::from(a.port())),
            _ => -1,
        }
    }

    pub fn accept(&mut self, listener_handle: i64) -> i64 {
        let accepted = match self.handles.get(&listener_handle) {
            Some(NetHandle::Listener(l)) => l.accept(),
            _ => return -1,
        };
        match accepted {
            Ok((stream, _peer)) => {
                let _ = stream.set_nonblocking(true);
                let _ = stream.set_nodelay(true);
                let id = self.next_id;
                self.next_id += 1;
                self.handles.insert(id, NetHandle::Stream(stream));
                id
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => 0,
            Err(_) => -1,
        }
    }

    pub fn read(&mut self, conn_handle: i64, max_bytes: usize) -> (i64, Vec<u8>) {
        let Some(NetHandle::Stream(stream)) = self.handles.get_mut(&conn_handle) else {
            return (-2, Vec::new());
        };
        let cap = max_bytes.clamp(1, 1024 * 1024);
        let mut buf = vec![0u8; cap];
        match stream.read(&mut buf) {
            Ok(0) => (0, Vec::new()),
            Ok(n) => {
                buf.truncate(n);
                (n as i64, buf)
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => (-1, Vec::new()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (-1, Vec::new()),
            Err(_) => (-2, Vec::new()),
        }
    }

    pub fn write(&mut self, conn_handle: i64, data: &[u8]) -> i64 {
        let Some(NetHandle::Stream(stream)) = self.handles.get_mut(&conn_handle) else {
            return -2;
        };
        if data.is_empty() {
            return 0;
        }
        match stream.write(data) {
            Ok(n) => n as i64,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => 0,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => 0,
            Err(_) => -1,
        }
    }

    pub fn close(&mut self, handle: i64) {
        self.handles.remove(&handle);
    }

    pub fn stdin_read_nb(&mut self, max_bytes: usize) -> (i64, Vec<u8>) {
        if !self.stdin_nonblock {
            unsafe {
                let flags = libc::fcntl(libc::STDIN_FILENO, libc::F_GETFL);
                if flags >= 0 {
                    libc::fcntl(libc::STDIN_FILENO, libc::F_SETFL, flags | libc::O_NONBLOCK);
                }
            }
            self.stdin_nonblock = true;
        }
        let cap = max_bytes.clamp(1, 1024 * 1024);
        let mut buf = vec![0u8; cap];
        let n = unsafe {
            libc::read(
                libc::STDIN_FILENO,
                buf.as_mut_ptr() as *mut libc::c_void,
                cap,
            )
        };
        if n > 0 {
            buf.truncate(n as usize);
            (n as i64, buf)
        } else if n == 0 {
            (0, Vec::new())
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock || err.kind() == io::ErrorKind::Interrupted {
                (-1, Vec::new())
            } else {
                (-2, Vec::new())
            }
        }
    }

    pub fn poll(
        &mut self,
        timeout_ms: i64,
        watch_stdin: bool,
        write_handles_raw: &[u8],
    ) -> Vec<u8> {
        if is_interrupted() {
            let mut out = Vec::with_capacity(16);
            out.extend_from_slice(&(-1i64).to_le_bytes());
            out.extend_from_slice(&(1i64).to_le_bytes());
            return out;
        }
        let mut want_write: Vec<i64> = Vec::new();
        for chunk in write_handles_raw.as_chunks::<8>().0 {
            want_write.push(i64::from_le_bytes(*chunk));
        }

        let mut pollfds: Vec<libc::pollfd> = Vec::with_capacity(self.handles.len() + 1);
        let mut ids: Vec<i64> = Vec::with_capacity(self.handles.len() + 1);

        if watch_stdin {
            pollfds.push(libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            });
            ids.push(0);
        }

        for (&id, h) in &self.handles {
            let mut events = libc::POLLIN;
            if want_write.contains(&id) {
                events |= libc::POLLOUT;
            }
            pollfds.push(libc::pollfd {
                fd: h.raw_fd(),
                events,
                revents: 0,
            });
            ids.push(id);
        }

        let timeout = if timeout_ms < 0 {
            -1
        } else {
            timeout_ms.min(i64::from(i32::MAX)) as libc::c_int
        };
        let rc =
            unsafe { libc::poll(pollfds.as_mut_ptr(), pollfds.len() as libc::nfds_t, timeout) };
        let mut out = Vec::new();
        if is_interrupted() {
            out.extend_from_slice(&(-1i64).to_le_bytes());
            out.extend_from_slice(&(1i64).to_le_bytes());
            return out;
        }
        if rc <= 0 {
            return out;
        }
        for (pfd, id) in pollfds.iter().zip(ids.iter()) {
            if pfd.revents == 0 {
                continue;
            }
            let mut flags: i64 = 0;
            if (pfd.revents & libc::POLLIN) != 0 {
                flags |= 1;
            }
            if (pfd.revents & libc::POLLOUT) != 0 {
                flags |= 2;
            }
            if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
                flags |= 4;
            }
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&flags.to_le_bytes());
        }
        out
    }

    pub fn http_request(
        &mut self,
        rt: &tokio::runtime::Runtime,
        req_frame: &[u8],
    ) -> Result<Vec<u8>, String> {
        let mut off = 0usize;
        fn read_u32(buf: &[u8], off: &mut usize) -> Result<u32, String> {
            if *off + 4 > buf.len() {
                return Err("truncated http request frame".into());
            }
            let v = u32::from_le_bytes(buf[*off..*off + 4].try_into().unwrap());
            *off += 4;
            Ok(v)
        }
        fn read_bytes<'a>(buf: &'a [u8], off: &mut usize) -> Result<&'a [u8], String> {
            let len = read_u32(buf, off)? as usize;
            if *off + len > buf.len() {
                return Err("truncated http frame slice".into());
            }
            let s = &buf[*off..*off + len];
            *off += len;
            Ok(s)
        }

        let method_s = std::str::from_utf8(read_bytes(req_frame, &mut off)?)
            .map_err(|_| "invalid utf-8 method")?;
        let url_s = std::str::from_utf8(read_bytes(req_frame, &mut off)?)
            .map_err(|_| "invalid utf-8 url")?;
        let timeout_ms = read_u32(req_frame, &mut off)?;
        if off >= req_frame.len() {
            return Err("truncated redirect flag".into());
        }
        let follow = req_frame[off] != 0;
        off += 1;
        let header_count = read_u32(req_frame, &mut off)? as usize;
        let mut headers = Vec::with_capacity(header_count);
        for _ in 0..header_count {
            let k = read_bytes(req_frame, &mut off)?.to_vec();
            let v = read_bytes(req_frame, &mut off)?.to_vec();
            headers.push((k, v));
        }
        let body = read_bytes(req_frame, &mut off)?.to_vec();

        let method = reqwest::Method::from_bytes(method_s.as_bytes())
            .map_err(|e| format!("invalid method: {e}"))?;

        let client = if follow {
            if self.http_client.is_none() {
                self.http_client = Some(
                    reqwest::Client::builder()
                        .redirect(reqwest::redirect::Policy::limited(20))
                        .build()
                        .map_err(|e| format!("http client init: {e}"))?,
                );
            }
            self.http_client.as_ref().unwrap()
        } else {
            if self.http_client_no_redirect.is_none() {
                self.http_client_no_redirect = Some(
                    reqwest::Client::builder()
                        .redirect(reqwest::redirect::Policy::none())
                        .build()
                        .map_err(|e| format!("http client init: {e}"))?,
                );
            }
            self.http_client_no_redirect.as_ref().unwrap()
        };

        let mut req = client.request(method, url_s);
        let timeout = if timeout_ms == 0 {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(u64::from(timeout_ms))
        };
        req = req.timeout(timeout);
        for (k, v) in headers {
            if let (Ok(name), Ok(val)) = (
                reqwest::header::HeaderName::from_bytes(&k),
                reqwest::header::HeaderValue::from_bytes(&v),
            ) {
                req = req.header(name, val);
            }
        }
        if !body.is_empty() {
            req = req.body(body);
        }

        rt.block_on(async {
            let resp = req.send().await.map_err(|e| format!("fetch failed: {e}"))?;
            let status = resp.status().as_u16() as u32;
            let final_url = resp.url().as_str().to_string();
            let resp_headers: Vec<(Vec<u8>, Vec<u8>)> = resp
                .headers()
                .iter()
                .map(|(k, v)| (k.as_str().as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect();
            let resp_body = resp
                .bytes()
                .await
                .map_err(|e| format!("read response body: {e}"))?;

            let mut out = Vec::with_capacity(32 + final_url.len() + resp_body.len());
            out.extend_from_slice(&status.to_le_bytes());
            out.extend_from_slice(&(final_url.len() as u32).to_le_bytes());
            out.extend_from_slice(final_url.as_bytes());
            out.extend_from_slice(&(resp_headers.len() as u32).to_le_bytes());
            for (k, v) in resp_headers {
                out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                out.extend_from_slice(&k);
                out.extend_from_slice(&(v.len() as u32).to_le_bytes());
                out.extend_from_slice(&v);
            }
            out.extend_from_slice(&(resp_body.len() as u32).to_le_bytes());
            out.extend_from_slice(&resp_body);
            Ok(out)
        })
    }
}
