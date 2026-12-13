// One pollable notification source for all completions. Payloads live in
// bounded channels. A full socket already guarantees a wakeup.
use super::{HostState, Out, host_err};
use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use wtime_aot_host::{Caller, Result};

pub struct Wake {
    input: UnixStream,
    output: Arc<UnixStream>,
}

#[derive(Clone)]
pub struct Notify(Arc<UnixStream>);

impl Notify {
    pub fn signal(&self) {
        while let Err(e) = (&*self.0).write(&[1]) {
            if e.kind() != ErrorKind::Interrupted {
                break;
            }
        }
    }
}

fn get<'a>(caller: &'a mut Caller<'_, HostState>) -> Result<&'a mut Wake> {
    let slot = &mut caller.data_mut().wake;
    if let Some(wake) = slot {
        return Ok(wake);
    }
    let create = || -> std::io::Result<Wake> {
        let (input, output) = UnixStream::pair()?;
        input.set_nonblocking(true)?;
        output.set_nonblocking(true)?;
        Ok(Wake {
            input,
            output: Arc::new(output),
        })
    };
    Ok(slot.insert(create().map_err(|e| host_err(format!("completion socket: {e}")))?))
}

pub fn notifier(caller: &mut Caller<'_, HostState>) -> Result<Notify> {
    Ok(Notify(Arc::clone(&get(caller)?.output)))
}

// Drain before checking the queues so a completion racing with the checks
// either appears in the queue or leaves the descriptor readable.
pub fn descriptor(caller: &mut Caller<'_, HostState>) -> Result<Out> {
    let wake = get(caller)?;
    let mut buffer = [0; 128];
    loop {
        match wake.input.read(&mut buffer) {
            Ok(0) => return Err(host_err("completion socket closed")),
            Ok(_) => (),
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(host_err(e.to_string())),
        }
    }
    Ok(Out::Int(i64::from(wake.input.as_raw_fd())))
}
