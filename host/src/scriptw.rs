//! Native execution for Scriptw-generated modules. The cache keeps compiled code
//! and a reset instance for workers with replayable initialization.
//! A suspension returns control to Goose for binding access.
use super::{
    HostState, Out, arg_i64, arg_u64, get_mem, host_err, read_slice_arg, reserve_and_append,
};
use std::collections::VecDeque;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use wtime_aot_host::{
    Caller, Config, Engine, Extern, HostSuspension, Instance, InstancePre, Linker, Memory, Module,
    Result, RunOutcome, Store, StoreLimits, StoreLimitsBuilder, Val,
};

struct Guest {
    limits: StoreLimits,
    clock_read: bool,
    reply: Vec<u8>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn memory(caller: &mut Caller<'_, Guest>) -> Result<Memory> {
    match caller.get_export("memory") {
        Some(Extern::Memory(m)) => Ok(m),
        _ => Err(host_err("missing Scriptw memory")),
    }
}

// Scriptw writes a single iovec at a time. Bound captured output per stream.
fn fd_write(mut c: Caller<'_, Guest>, fd: i32, vec: i32, n: i32, written: i32) -> Result<i32> {
    if n != 1 || !matches!(fd, 1 | 2) {
        return Ok(28);
    }
    let mem = memory(&mut c)?;
    let mut iov = [0; 8];
    mem.read(&c, vec as u32 as usize, &mut iov)?;
    let ptr = u32::from_le_bytes(iov[..4].try_into().unwrap());
    let len = u32::from_le_bytes(iov[4..].try_into().unwrap());
    let mut buf = if fd == 1 {
        std::mem::take(&mut c.data_mut().stdout)
    } else {
        std::mem::take(&mut c.data_mut().stderr)
    };
    let start = buf.len();
    buf.resize((start + len as usize).min(1 << 20), 0);
    mem.read(&c, ptr as usize, &mut buf[start..])?;
    if fd == 1 {
        c.data_mut().stdout = buf;
    } else {
        c.data_mut().stderr = buf;
    }
    mem.write(&mut c, written as u32 as usize, &len.to_le_bytes())?;
    Ok(0)
}

struct Compiled {
    bytes: Vec<u8>,
    pre: InstancePre<Guest>,
    ready: Option<Invocation>,
}

pub(super) struct Runtime {
    engine: Engine,
    linker: Linker<Guest>,
    modules: VecDeque<Compiled>,
    pending: Option<(Invocation, HostSuspension<i64>)>,
}

impl Runtime {
    fn new() -> Result<Self> {
        let mut cfg = Config::new();
        cfg.wasm_function_references(true)
            .wasm_exceptions(true)
            .wasm_stack_switching(true)
            .consume_fuel(true);
        let engine = Engine::new(&cfg)?;
        let mut linker = Linker::<Guest>::new(&engine);
        let wasi = "wasi_snapshot_preview1";
        linker.func_wrap(wasi, "fd_write", fd_write)?;
        linker.func_wrap(wasi, "proc_exit", |code: i32| -> Result<()> {
            Err(host_err(format!("Scriptw exited with {code}")))
        })?;
        let epoch = Instant::now();
        linker.func_wrap(
            wasi,
            "clock_time_get",
            move |mut c: Caller<'_, Guest>, clock: i32, _: i64, ptr: i32| -> Result<i32> {
                c.data_mut().clock_read = true;
                let elapsed = match clock {
                    0 => SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default(),
                    1 => epoch.elapsed(),
                    _ => return Ok(28),
                };
                let ns = elapsed.as_nanos() as u64;
                memory(&mut c)?.write(&mut c, ptr as u32 as usize, &ns.to_le_bytes())?;
                Ok(0)
            },
        )?;
        linker.func_wrap(
            "dd",
            "bridge_read",
            |mut c: Caller<'_, Guest>, ptr: i32, len: i32| -> Result<()> {
                let reply = std::mem::take(&mut c.data_mut().reply);
                if reply.len() != len as usize {
                    return Err(host_err("invalid bridge reply size"));
                }
                memory(&mut c)?.write(&mut c, ptr as u32 as usize, &reply)
            },
        )?;
        Ok(Self {
            engine,
            linker,
            modules: VecDeque::new(),
            pending: None,
        })
    }

    fn instantiate(&mut self, wasm: &[u8], fetch: bool) -> Result<(Invocation, i32)> {
        if wasm.len() > 16 << 20 {
            return Err(host_err("Scriptw module too large"));
        }
        // The Goose module pool recycles IDs after reloads. Key by the exact
        // validated binary so an evicted ID can never select stale code.
        if let Some(i) = self.modules.iter().position(|m| m.bytes == wasm) {
            if i != 0 {
                let entry = self.modules.remove(i).unwrap();
                self.modules.push_front(entry);
            }
        } else {
            let module = Module::new(&self.engine, wasm)?;
            let pre = self.linker.instantiate_pre(&module)?;
            self.modules.push_front(Compiled {
                bytes: wasm.to_vec(),
                pre,
                ready: None,
            });
            self.modules.truncate(16);
            let mut size = 0;
            self.modules.retain(|m| {
                size += m.bytes.len();
                size <= 16 << 20
            });
        }
        if fetch && let Some(inv) = self.modules[0].ready.take() {
            return Ok((inv, 0));
        }
        let mut store = Store::new(
            &self.engine,
            Guest {
                limits: StoreLimitsBuilder::new()
                    .memory_size(64 << 20)
                    .table_elements(65536)
                    .build(),
                clock_read: false,
                reply: Vec::new(),
                stdout: Vec::new(),
                stderr: Vec::new(),
            },
        );
        store.limiter(|s| &mut s.limits);
        store.set_fuel(10_000_000)?;
        let instance = self.modules[0].pre.instantiate(&mut store)?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| host_err("missing Scriptw memory"))?;
        let init = instance
            .get_typed_func::<(), i32>(&mut store, "dd_init")?
            .call(&mut store, ())?;
        let mut inv = Invocation {
            store,
            instance,
            memory,
            image: None,
        };
        if init == 0 && fetch {
            inv.capture()?;
        }
        Ok((inv, init))
    }

    fn run(&mut self, wasm: &[u8], data: &[u8], status: i32) -> Result<(i64, [Vec<u8>; 3])> {
        let (mut inv, outcome) = if wasm.is_empty() {
            let (mut inv, pending) = self
                .pending
                .take()
                .ok_or_else(|| host_err("no suspended Scriptw request"))?;
            inv.store.data_mut().reply = data.to_vec();
            let rc = if status == 0 {
                data.len() as i32
            } else {
                status
            };
            let next = pending.resume(&mut inv.store, &[Val::I32(rc)])?;
            (inv, next)
        } else {
            self.pending = None;
            let (mut inv, init) = self.instantiate(wasm, !data.is_empty())?;
            if init != 0 || data.is_empty() {
                return inv.finish(None, init != 0);
            }
            let args = (inv.copy_in(data)?, data.len() as i32);
            let call = inv
                .instance
                .get_typed_func::<(i32, i32), i64>(&mut inv.store, "dd_fetch")?;
            let bridge = inv
                .instance
                .get_tag(&mut inv.store, "dd_bridge")
                .ok_or_else(|| host_err("missing Scriptw bridge"))?;
            let next = call.call_resumable_tags(&mut inv.store, args, &[bridge])?;
            (inv, next)
        };
        match outcome {
            RunOutcome::Returned(packed) => {
                let result = inv.finish(Some(packed as u64), packed < 0)?;
                // There is at most one suspended call. A new call discards it
                // before changing the front of the module cache.
                if result.0 == -2 && inv.reset() {
                    self.modules[0].ready = Some(inv);
                }
                Ok(result)
            }
            RunOutcome::Suspended(pending) => {
                let args = pending.payload();
                let op = arg_i64(args, 0)?;
                if !(0..=4).contains(&op) {
                    return Err(host_err("unknown Scriptw bridge operation"));
                }
                let mut fields = [Vec::new(), Vec::new(), Vec::new()];
                for (i, field) in fields.iter_mut().enumerate() {
                    *field = inv.read(arg_u64(args, 1 + 2 * i)?, arg_u64(args, 2 + 2 * i)?)?;
                }
                self.pending = Some((inv, pending));
                Ok((op, fields))
            }
        }
    }
}

struct Image {
    memory: Vec<u8>,
    fuel: u64,
    remaining: u32,
}

struct Invocation {
    image: Option<Image>,
    store: Store<Guest>,
    instance: Instance,
    memory: Memory,
}

impl Invocation {
    // The compiler emits dd_state for this ABI only. Its table check rejects
    // outstanding continuations. Replaying a clock read or console output at
    // module scope would be observable, so those modules always initialize.
    fn state(&mut self, save: bool) -> Result<bool> {
        let f = self
            .instance
            .get_typed_func::<i32, i32>(&mut self.store, "dd_state")?;
        self.store.set_fuel(4096)?;
        Ok(f.call(&mut self.store, i32::from(save))? == 1)
    }

    fn capture(&mut self) -> Result<()> {
        let guest = self.store.data();
        if guest.clock_read
            || !guest.stdout.is_empty()
            || !guest.stderr.is_empty()
            || self.memory.data_size(&self.store) > 1024 * 1024
        {
            return Ok(());
        }
        let fuel = self.store.get_fuel()?;
        if self.state(true)? {
            self.image = Some(Image {
                memory: self.memory.data(&self.store).to_vec(),
                fuel,
                // Periodically release any internal Wasm runtime allocations.
                remaining: 1024,
            });
        }
        self.store.set_fuel(fuel)
    }

    fn reset(&mut self) -> bool {
        let Some(image) = &self.image else {
            return false;
        };
        if image.remaining == 0
            || self.memory.data_size(&self.store) != image.memory.len()
            || !self.state(false).unwrap_or(false)
        {
            return false;
        }
        let image = self.image.as_mut().unwrap();
        image.remaining -= 1;
        self.memory
            .data_mut(&mut self.store)
            .copy_from_slice(&image.memory);
        let guest = self.store.data_mut();
        guest.reply.clear();
        guest.clock_read = false;
        self.store.set_fuel(image.fuel).is_ok()
    }

    fn copy_in(&mut self, bytes: &[u8]) -> Result<i32> {
        let ptr = self
            .instance
            .get_typed_func::<i32, i32>(&mut self.store, "dd_alloc")?
            .call(&mut self.store, bytes.len() as i32)?;
        self.memory
            .write(&mut self.store, ptr as u32 as usize, bytes)?;
        Ok(ptr)
    }

    fn read(&self, ptr: u64, len: u64) -> Result<Vec<u8>> {
        self.memory
            .data(&self.store)
            .get(ptr as usize..(ptr + len) as usize)
            .map(<[u8]>::to_vec)
            .ok_or_else(|| host_err("invalid Scriptw memory range"))
    }

    // dd_fetch returns the packed body pointer and length on success. A zero
    // result indicates a pending/rejected request, -1 an uncaught exception.
    fn finish(&mut self, packed: Option<u64>, trapped: bool) -> Result<(i64, [Vec<u8>; 3])> {
        let (failed, bytes) = if let Some(word) = packed
            && !trapped
            && word >> 32 != 0
        {
            (false, self.read(word & 0xffff_ffff, word >> 32)?)
        } else {
            let error = self
                .instance
                .get_typed_func::<i32, i64>(&mut self.store, "dd_result")?
                .call(&mut self.store, 1)? as u64;
            let mut message = self.read(error & 0xffff_ffff, error >> 32)?;
            if trapped && message.is_empty() {
                message.extend_from_slice(b"Scriptw execution failed");
            }
            if packed.is_some() && message.is_empty() {
                return Err(host_err("Scriptw fetch did not settle"));
            }
            (!message.is_empty(), message)
        };
        let guest = self.store.data_mut();
        Ok((
            if failed { -1 } else { -2 },
            [
                bytes,
                std::mem::take(&mut guest.stdout),
                std::mem::take(&mut guest.stderr),
            ],
        ))
    }
}

pub(super) fn step(caller: &mut Caller<'_, HostState>, args: &[Val], wide: bool) -> Result<Out> {
    let stride = if wide { 2 } else { 1 };
    let (ptr, len) = read_slice_arg(args, 0, wide)?;
    let (p, n) = read_slice_arg(args, stride, wide)?;
    let status = arg_i64(args, 2 * stride)? as i32;
    let mem = get_mem(caller)?;
    let mut runtime = caller.data_mut().scriptw.take();
    let result = (|| {
        if runtime.is_none() {
            runtime = Some(Runtime::new()?);
        }
        let bytes = mem.data(&*caller);
        let wasm = bytes
            .get(ptr as usize..)
            .and_then(|b| b.get(..len))
            .ok_or_else(|| host_err("invalid module bytes"))?;
        let data = bytes
            .get(p as usize..)
            .and_then(|b| b.get(..n))
            .ok_or_else(|| host_err("invalid Scriptw data"))?;
        runtime.as_mut().unwrap().run(wasm, data, status)
    })();
    caller.data_mut().scriptw = runtime;
    let (rc, fields) =
        result.unwrap_or_else(|e| (-1, [e.to_string().into_bytes(), Vec::new(), Vec::new()]));
    for (i, field) in fields.iter().enumerate() {
        reserve_and_append(caller, arg_u64(args, 2 * stride + 1 + i)?, field, wide)?;
    }
    Ok(Out::Int(rc))
}
