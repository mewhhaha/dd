//! Native execution for Scriptw-generated modules. The cache keeps compiled code
//! and per-slot reset instances for workers with replayable initialization.
//! A suspension returns control to Goose for binding access.
use super::{
    HostState, Out, arg_i64, arg_u64, get_mem, host_err, read_slice_arg, reserve_and_append,
};
use std::collections::VecDeque;
use std::sync::{Arc, Weak, mpsc};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use wtime_aot_host::{
    Caller, Config, Engine, Extern, HostSuspension, Instance, InstanceAllocationStrategy,
    InstancePre, Linker, Memory, Module, PoolingAllocationConfig, Result, RunOutcome, Store,
    StoreLimits, StoreLimitsBuilder, Val,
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

type Program = Arc<InstancePre<Guest>>;
type Outcome = (i64, [Vec<u8>; 3]);

struct Compiled {
    module_key: u64,
    wasm_size: usize,
    pre: Program,
}

// Only the server thread compiles code and touches Goose memory. The workers
// share immutable instance plans. Stores and suspensions stay on one thread.
pub(super) struct Runtime {
    engine: Engine,
    linker: Linker<Guest>,
    modules: VecDeque<Compiled>,
    local: Executor,
    workers: Vec<Worker>,
    slots: Vec<Slot>,
    parallelism: usize,
    completed: VecDeque<usize>,
    notify: Option<super::wake::Notify>,
}

struct Executor {
    ready: VecDeque<(Weak<InstancePre<Guest>>, Invocation)>,
    capacity: usize,
    pending: Option<(Program, Invocation, HostSuspension<i64>)>,
}

const SLOTS: usize = 8;
// Poll-only successful completion with no clock, random or console effects.
const REPEATABLE: i64 = 5;

struct Job {
    slot: usize,
    program: Option<Program>,
    input: Vec<u8>,
    status: i32,
}

// More than one request can be suspended per thread. Routing each slot
// consistently keeps its Wasm stack and reset instance on the owning thread.
struct Slot {
    local: Executor,
    ready: Option<Outcome>,
    busy: bool,
}

impl Slot {
    fn new() -> Self {
        Self {
            local: Executor::new(1),
            ready: None,
            busy: false,
        }
    }
}

struct Worker {
    tx: mpsc::SyncSender<Job>,
    rx: mpsc::Receiver<(usize, Outcome)>,
}

fn start_worker(index: usize, notify: super::wake::Notify) -> Result<Worker> {
    let (results, rx) = mpsc::sync_channel(SLOTS);
    let (tx, jobs) = mpsc::sync_channel::<Job>(SLOTS);
    thread::Builder::new()
        .name(format!("dd-scriptw-{index}"))
        .spawn(move || {
            let mut slots = std::array::from_fn::<_, SLOTS, _>(|_| Executor::new(1));
            while let Ok(job) = jobs.recv() {
                let result = slots[job.slot].run(job.program, &job.input, job.status);
                if results
                    .send((job.slot, result.unwrap_or_else(failure)))
                    .is_err()
                {
                    break;
                }
                notify.signal();
            }
            notify.signal();
        })
        .map_err(|e| host_err(format!("start Scriptw worker: {e}")))?;
    Ok(Worker { tx, rx })
}

fn failure(e: wtime_aot_host::Error) -> Outcome {
    (-1, [e.to_string().into_bytes(), Vec::new(), Vec::new()])
}

impl Runtime {
    fn new() -> Result<Self> {
        let mut cfg = Config::new();
        // Each resumable fetch needs a root stack. Async handlers can also
        // suspend nested calls. Let wtime scrub and recycle these stacks
        // across requests, keeping only the hot top pages resident.
        let mut pool = PoolingAllocationConfig::new();
        pool.max_unused_warm_slots((SLOTS * 4) as u32)
            .async_stack_keep_resident(16 * 1024);
        cfg.allocation_strategy(InstanceAllocationStrategy::Pooling(pool))
            .wasm_function_references(true)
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
            local: Executor::new(16),
            workers: Vec::new(),
            slots: (0..SLOTS).map(|_| Slot::new()).collect(),
            completed: VecDeque::new(),
            notify: None,
            parallelism: std::env::var("DD_SCRIPTW_THREADS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(1)
                .clamp(1, SLOTS),
        })
    }

    fn program(&mut self, module_key: u64, wasm: &[u8]) -> Result<Option<Program>> {
        if module_key == 0 {
            return Ok(None);
        }
        if wasm.len() > 16 << 20 {
            return Err(host_err("Scriptw module too large"));
        }
        // A deployment gets a fresh ID before initialization. Only the
        // main server thread installs or evicts plans. Eviction drops
        // the code, while a running job retains its own Arc.
        if let Some(i) = self.modules.iter().position(|m| m.module_key == module_key) {
            if i != 0 {
                let entry = self.modules.remove(i).unwrap();
                self.modules.push_front(entry);
            }
        } else {
            if wasm.is_empty() {
                return Ok(None);
            }
            let module = Module::new(&self.engine, wasm)?;
            let pre = self.linker.instantiate_pre(&module)?;
            self.modules.push_front(Compiled {
                module_key,
                wasm_size: wasm.len(),
                pre: Arc::new(pre),
            });
            self.modules.truncate(16);
            let mut size = 0;
            self.modules.retain(|m| {
                size += m.wasm_size;
                size <= 16 << 20
            });
        }
        Ok(Some(Arc::clone(&self.modules[0].pre)))
    }

    fn submit(
        &mut self,
        lane: usize,
        program: Option<Program>,
        input: &[u8],
        status: i32,
    ) -> Result<()> {
        if lane >= SLOTS {
            return Err(host_err("invalid Scriptw worker"));
        }
        let slot = &mut self.slots[lane];
        if slot.busy {
            return Err(host_err("Scriptw worker already running"));
        }
        let thread = lane % self.parallelism;
        if thread == 0 {
            let result = slot
                .local
                .run(program, input, status)
                .unwrap_or_else(failure);
            slot.ready = Some(result);
            self.completed.push_back(lane);
        } else {
            while self.workers.len() < thread {
                let notify = self
                    .notify
                    .clone()
                    .ok_or_else(|| host_err("missing worker notifier"))?;
                self.workers
                    .push(start_worker(self.workers.len() + 1, notify)?);
            }
            self.workers[thread - 1]
                .tx
                .send(Job {
                    slot: lane,
                    program,
                    input: input.to_vec(),
                    status,
                })
                .map_err(|_| host_err("Scriptw worker stopped"))?;
        }
        slot.busy = true;
        Ok(())
    }

    // Completion order is independent of slot number and submission order.
    fn poll(&mut self) -> Option<(usize, Outcome)> {
        for (index, worker) in self.workers.iter().enumerate() {
            loop {
                match worker.rx.try_recv() {
                    Ok((slot, result)) => {
                        self.slots[slot].ready = Some(result);
                        self.completed.push_back(slot);
                    }
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        for i in (index + 1..SLOTS).step_by(self.parallelism) {
                            if self.slots[i].busy && self.slots[i].ready.is_none() {
                                self.slots[i].ready =
                                    Some(failure(host_err("Scriptw worker stopped")));
                                self.completed.push_back(i);
                            }
                        }
                        break;
                    }
                }
            }
        }
        let i = self.completed.pop_front()?;
        let slot = &mut self.slots[i];
        slot.busy = false;
        Some((i, slot.ready.take().expect("completed slot")))
    }
}

impl Executor {
    fn new(capacity: usize) -> Self {
        Self {
            ready: VecDeque::new(),
            capacity,
            pending: None,
        }
    }

    fn instantiate(&mut self, program: &Program, fetch: bool) -> Result<(Invocation, i32)> {
        if fetch {
            let key = Arc::downgrade(program);
            if let Some(i) = self.ready.iter().position(|(id, _)| id.ptr_eq(&key)) {
                return Ok((self.ready.remove(i).unwrap().1, 0));
            }
        }
        let mut store = Store::new(
            program.module().engine(),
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
        let instance = program.instantiate(&mut store)?;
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

    fn run(&mut self, program: Option<Program>, data: &[u8], status: i32) -> Result<Outcome> {
        let (program, mut inv, outcome) = if let Some(program) = program {
            self.pending = None;
            let (mut inv, init) = self.instantiate(&program, !data.is_empty())?;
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
            (program, inv, next)
        } else {
            let (program, mut inv, pending) = self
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
            (program, inv, next)
        };
        match outcome {
            RunOutcome::Returned(packed) => {
                let mut result = inv.finish(Some(packed as u64), packed < 0)?;
                // A resettable realm starts from identical state. Goose must
                // separately account for every bridge suspension before reuse.
                let deterministic = !inv.store.data().clock_read
                    && result.1[1].is_empty()
                    && result.1[2].is_empty();
                if result.0 == -2 && inv.reset() {
                    if deterministic {
                        result.0 = REPEATABLE;
                    }
                    self.ready.retain(|(id, _)| id.strong_count() > 0);
                    self.ready.push_front((Arc::downgrade(&program), inv));
                    self.ready.truncate(self.capacity);
                }
                Ok(result)
            }
            RunOutcome::Suspended(pending) => {
                let args = pending.payload();
                let op = arg_i64(args, 0)?;
                if !(1..=3).contains(&op) {
                    return Err(host_err("unknown Scriptw bridge operation"));
                }
                let mut fields = [Vec::new(), Vec::new(), Vec::new()];
                for (i, field) in fields.iter_mut().enumerate() {
                    *field = inv.read(arg_u64(args, 1 + 2 * i)?, arg_u64(args, 2 + 2 * i)?)?;
                }
                self.pending = Some((program, inv, pending));
                Ok((op, fields))
            }
        }
    }
}

struct Image {
    size: usize,
    regions: Vec<(usize, Vec<u8>)>,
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
    // Only the trusted compiler emits this ABI. No pending timers,
    // randomness, clock reads or initializer output can be replayed.
    fn state(&mut self, save: bool) -> Result<bool> {
        let f = self
            .instance
            .get_typed_func::<i32, i32>(&mut self.store, "dd_state")?;
        self.store.set_fuel(4096)?;
        Ok(f.call(&mut self.store, i32::from(save))? == 1)
    }

    fn capture(&mut self) -> Result<()> {
        let guest = self.store.data();
        if guest.clock_read || !guest.stdout.is_empty() || !guest.stderr.is_empty() {
            return Ok(());
        }
        // Only the preview compiler has a large static data section.
        let tables = self.instance.get_func(&mut self.store, "dd_lookup_table");
        let limit = if tables.is_some() { 2 << 20 } else { 1 << 20 };
        if self.memory.data_size(&self.store) > limit {
            return Ok(());
        }
        let fuel = self.store.get_fuel()?;
        if self.state(true)? {
            // Exclude only the immutable Unicode, locale and calendar
            // tables identified by the trusted compiler. The original
            // compiler always uses a full memory snapshot.
            let size = self.memory.data_size(&self.store);
            let mut start = 0;
            let mut regions = Vec::new();
            if let Some(tables) = tables {
                let table = tables.typed::<i32, i64>(&self.store)?;
                for index in 0.. {
                    let packed = table.call(&mut self.store, index)? as u64;
                    if packed == 0 {
                        break;
                    }
                    let end = packed as u32 as usize;
                    let next = end + (packed >> 32) as usize;
                    if end < start || next <= end || next > size {
                        return Err(host_err("invalid Scriptw table range"));
                    }
                    if start < end {
                        regions.push((start, self.memory.data(&self.store)[start..end].to_vec()));
                    }
                    start = next;
                }
            }
            regions.push((start, self.memory.data(&self.store)[start..].to_vec()));
            self.image = Some(Image {
                size,
                regions,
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
            || self.memory.data_size(&self.store) != image.size
            || !self.state(false).unwrap_or(false)
        {
            return false;
        }
        let image = self.image.as_mut().unwrap();
        image.remaining -= 1;
        let memory = self.memory.data_mut(&mut self.store);
        for (start, bytes) in &image.regions {
            memory[*start..*start + bytes.len()].copy_from_slice(bytes);
        }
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

pub(super) fn dispatch(
    name: &str,
    caller: &mut Caller<'_, HostState>,
    args: &[Val],
) -> Result<Out> {
    if name == "dd_scriptw_poll" {
        let Some((slot, (op, fields))) = caller.data_mut().scriptw.as_mut().and_then(Runtime::poll)
        else {
            return Ok(Out::Int(-1));
        };
        for (i, field) in fields.iter().enumerate() {
            reserve_and_append(caller, arg_u64(args, i)?, field, true)?;
        }
        // Three low bits encode the eight possible outcomes (-2..5).
        return Ok(Out::Int((slot as i64) * 8 + op + 2));
    }
    let mut runtime = caller.data_mut().scriptw.take();
    let result = (|| {
        if runtime.is_none() {
            runtime = Some(Runtime::new()?);
        }
        let rt = runtime.as_mut().unwrap();
        let submit = name == "dd_scriptw_submit";
        if submit && rt.parallelism > 1 && rt.notify.is_none() {
            rt.notify = Some(super::wake::notifier(caller)?);
        }
        let module_key = arg_u64(args, usize::from(submit))?;
        let offset = usize::from(submit) + 1;
        let (ptr, len) = read_slice_arg(args, offset, true)?;
        let (p, n) = read_slice_arg(args, offset + 2, true)?;
        let status = arg_i64(args, offset + 4)? as i32;
        let mem = get_mem(caller)?;
        let bytes = mem.data(&*caller);
        let wasm = bytes
            .get(ptr as usize..)
            .and_then(|b| b.get(..len))
            .ok_or_else(|| host_err("invalid module bytes"))?;
        let data = bytes
            .get(p as usize..)
            .and_then(|b| b.get(..n))
            .ok_or_else(|| host_err("invalid Scriptw data"))?;
        let program = rt.program(module_key, wasm)?;
        // A zero key resumes a suspension. For a fresh request, an
        // absent plan asks Goose to compile before any worker code runs.
        if module_key != 0 && program.is_none() {
            return Ok((-5, Default::default()));
        }
        if submit {
            rt.submit(arg_u64(args, 0)? as usize, program, data, status)?;
            return Ok((0, Default::default()));
        }
        rt.local.run(program, data, status)
    })();
    caller.data_mut().scriptw = runtime;
    let (rc, fields) = result.unwrap_or_else(failure);
    if name != "dd_scriptw_submit" {
        let offset = 6;
        for (i, field) in fields.iter().enumerate() {
            reserve_and_append(caller, arg_u64(args, offset + i)?, field, true)?;
        }
    }
    // Synchronous callers only distinguish success, failure and suspension.
    Ok(Out::Int(if rc == REPEATABLE { -2 } else { rc }))
}
