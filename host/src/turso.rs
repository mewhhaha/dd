//! Local Turso SQL bridge (`env::dd_db_*`) with `busy_timeout`, `synchronous=FULL`,
//! and bounded lock/busy retries per AGENTS.md storage rules.

use super::{
    HostState, Out, arg_i64, arg_u64, host_err, read_mem, read_slice_arg, reserve_and_append,
};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use wtime_aot_host::{Caller, Error, Val};

use turso::{Builder, Connection, Database, Value};

const BUSY_TIMEOUT: Duration = Duration::from_millis(5_000);
const MAX_BUSY_ATTEMPTS: u32 = 8;
const BUSY_BACKOFF_BASE_MS: u64 = 5;

struct DbHandle {
    _db: Database,
    conn: Connection,
}

// Only the Turso adapter needs an async executor. In particular, CLI
// invocations never start worker threads or open a database.
pub struct Runtime {
    db: DbTable,
    rt: tokio::runtime::Runtime,
    tx: mpsc::SyncSender<Completion>,
    rx: mpsc::Receiver<Completion>,
}

impl Runtime {
    fn new() -> Result<Self, Error> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| host_err(format!("Turso runtime init: {e}")))?;
        let (tx, rx) = mpsc::sync_channel(8);
        Ok(Self {
            tx,
            rx,
            db: DbTable::new(),
            rt,
        })
    }
}

struct DbTable {
    next_id: i64,
    handles: HashMap<i64, DbHandle>,
    pub last_error: String,
}

impl DbTable {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            handles: HashMap::new(),
            last_error: String::new(),
        }
    }

    pub fn open(&mut self, rt: &tokio::runtime::Runtime, path: &str) -> i64 {
        self.last_error.clear();
        if let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
            && let Err(err) = fs::create_dir_all(parent)
        {
            self.last_error = format!("create_dir_all({}): {err}", parent.display());
            return -1;
        }
        let res = rt.block_on(async {
            let db = Builder::new_local(path).build().await?;
            let conn = db.connect()?;
            conn.busy_timeout(BUSY_TIMEOUT)?;
            conn.execute("PRAGMA synchronous = FULL", ()).await?;
            conn.execute("PRAGMA foreign_keys = ON", ()).await?;
            Ok::<_, turso::Error>((db, conn))
        });
        match res {
            Ok((db, conn)) => {
                let id = self.next_id;
                self.next_id += 1;
                self.handles.insert(id, DbHandle { _db: db, conn });
                id
            }
            Err(err) => {
                self.last_error = format!("turso open({path}): {err}");
                -1
            }
        }
    }

    pub fn checkpoint(&mut self, rt: &tokio::runtime::Runtime, handle: i64) -> i64 {
        self.last_error.clear();
        let Some(entry) = self.handles.get(&handle) else {
            self.last_error = format!("invalid db handle {handle}");
            return -1;
        };
        let res = rt.block_on(async {
            let mut rows = entry
                .conn
                .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
                .await?;
            while rows.next().await?.is_some() {}
            Ok::<_, turso::Error>(())
        });
        match res {
            Ok(()) => 0,
            Err(err) => {
                self.last_error = format!("checkpoint failed: {err}");
                -1
            }
        }
    }

    pub fn close(&mut self, handle: i64) {
        self.handles.remove(&handle);
    }
}

// A batch borrows the connection exclusively until Goose takes its result.
// Each statement carries its own parameter frame. Read batches return all
// row sets. Write batches require one changed row per mutation and finish
// with one query whose result is published only after COMMIT.
struct Completion {
    token: i64,
    id: i64,
    handle: DbHandle,
    result: Result<Vec<u8>, String>,
}

fn frame<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let (size, rest) = input.split_at_checked(4).ok_or("missing frame size")?;
    let size = u32::from_le_bytes(size.try_into().unwrap()) as usize;
    let (bytes, rest) = rest.split_at_checked(size).ok_or("short frame")?;
    *input = rest;
    Ok(bytes)
}

// A busy retry needs fresh parameters because Turso consumes the vector.
async fn retry<T, F: Future<Output = Result<T, turso::Error>>>(
    raw: &[u8],
    mut run: impl FnMut(Vec<Value>) -> F,
) -> Result<T, String> {
    for attempt in 1..=MAX_BUSY_ATTEMPTS {
        match run(decode_params(raw)?).await {
            Ok(value) => return Ok(value),
            Err(err) => {
                let msg = err.to_string();
                if attempt == MAX_BUSY_ATTEMPTS || !is_busy_or_locked(&msg) {
                    return Err(msg);
                }
                tokio::time::sleep(Duration::from_millis(
                    BUSY_BACKOFF_BASE_MS * u64::from(attempt),
                ))
                .await;
            }
        }
    }
    unreachable!()
}

impl DbHandle {
    async fn exec(&self, sql: &str, raw: &[u8]) -> Result<i64, String> {
        retry(raw, |params| async move {
            let count = self.conn.prepare_cached(sql).await?.execute(params).await?;
            Ok(count as i64)
        })
        .await
    }

    async fn query(&self, sql: &str, raw: &[u8]) -> Result<(i64, Vec<u8>), String> {
        retry(raw, |params| async move {
            let mut rows = self.conn.prepare_cached(sql).await?.query(params).await?;
            let col_count = rows.column_count();
            let mut framed = Vec::with_capacity(64);
            framed.extend_from_slice(&0u32.to_le_bytes());
            framed.extend_from_slice(&(col_count as u32).to_le_bytes());
            let mut count = 0u32;
            while let Some(row) = rows.next().await? {
                for i in 0..col_count {
                    encode_value(&mut framed, &row.get_value(i)?);
                }
                count += 1;
            }
            framed[..4].copy_from_slice(&count.to_le_bytes());
            Ok::<_, turso::Error>((i64::from(count), framed))
        })
        .await
    }

    async fn batch(&self, write: bool, mut input: &[u8]) -> Result<Vec<u8>, String> {
        if write {
            self.exec("BEGIN IMMEDIATE", &[]).await?;
        }
        let result = async {
            let mut out = Vec::new();
            while !input.is_empty() {
                let sql = std::str::from_utf8(frame(&mut input)?).map_err(|e| e.to_string())?;
                let params = frame(&mut input)?;
                if write && !input.is_empty() {
                    if self.exec(sql, params).await? != 1 {
                        return Err("expected one changed row".into());
                    }
                } else {
                    let (_, rows) = self.query(sql, params).await?;
                    out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
                    out.extend(rows);
                }
            }
            if write {
                self.exec("COMMIT", &[]).await?;
            }
            Ok(out)
        }
        .await;
        if write && result.is_err() {
            let _ = self.exec("ROLLBACK", &[]).await;
        }
        result
    }
}

fn is_busy_or_locked(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("busy") || lower.contains("locked")
}

fn is_constraint(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("constraint") || lower.contains("unique")
}

fn decode_params(raw: &[u8]) -> Result<Vec<Value>, String> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    if raw.len() < 4 {
        return Err("truncated sql params header".into());
    }
    let count = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
    let mut off = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if off >= raw.len() {
            return Err("truncated sql param tag".into());
        }
        let tag = raw[off];
        off += 1;
        match tag {
            0 => out.push(Value::Null),
            1 => {
                if off + 8 > raw.len() {
                    return Err("truncated sql i64 param".into());
                }
                let v = i64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
                off += 8;
                out.push(Value::Integer(v));
            }
            2 => {
                if off + 8 > raw.len() {
                    return Err("truncated sql f64 param".into());
                }
                let v = f64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
                off += 8;
                out.push(Value::Real(v));
            }
            3 => {
                if off + 4 > raw.len() {
                    return Err("truncated sql text len".into());
                }
                let len = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
                off += 4;
                if off + len > raw.len() {
                    return Err("truncated sql text payload".into());
                }
                let s = String::from_utf8_lossy(&raw[off..off + len]).into_owned();
                off += len;
                out.push(Value::Text(s));
            }
            4 => {
                if off + 4 > raw.len() {
                    return Err("truncated sql blob len".into());
                }
                let len = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
                off += 4;
                if off + len > raw.len() {
                    return Err("truncated sql blob payload".into());
                }
                let b = raw[off..off + len].to_vec();
                off += len;
                out.push(Value::Blob(b));
            }
            other => return Err(format!("unknown sql param tag {other}")),
        }
    }
    Ok(out)
}

fn encode_value(out: &mut Vec<u8>, val: &Value) {
    match val {
        Value::Null => out.push(0),
        Value::Integer(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_le_bytes());
        }
        Value::Real(x) => {
            out.push(2);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Text(s) => {
            out.push(3);
            let b = s.as_bytes();
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
        Value::Blob(b) => {
            out.push(4);
            out.extend_from_slice(&(b.len() as u32).to_le_bytes());
            out.extend_from_slice(b);
        }
    }
}

fn runtime<'a>(caller: &'a mut Caller<'_, HostState>) -> Result<&'a mut Runtime, Error> {
    let slot = &mut caller.data_mut().turso;
    Ok(match slot {
        Some(runtime) => runtime,
        None => slot.insert(Runtime::new()?),
    })
}

pub(super) fn dispatch(
    name: &str,
    caller: &mut Caller<'_, HostState>,
    args: &[Val],
) -> Result<Out, Error> {
    match name {
        "dd_db_submit" => {
            let id = arg_i64(args, 0)?;
            let token = arg_i64(args, 1)?;
            let write = arg_i64(args, 2)? != 0;
            let (ptr, len) = read_slice_arg(args, 3, true)?;
            let input = read_mem(caller, ptr, len)?;
            let notify = super::wake::notifier(caller)?;
            let state = runtime(caller)?;
            let Some(handle) = state.db.handles.remove(&id) else {
                return Ok(Out::Int(-1));
            };
            let mut work = Box::pin(async move {
                // Keep the connection outside the fallible future so an
                // unwind can still roll back and return it to its shard.
                let result = {
                    let mut batch = std::pin::pin!(handle.batch(write, &input));
                    std::future::poll_fn(|cx| {
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            batch.as_mut().poll(cx)
                        }))
                        .map_or_else(|_| Poll::Ready(None), |p| p.map(Some))
                    })
                    .await
                };
                let result = match result {
                    Some(result) => result,
                    None => {
                        if write {
                            let _ = handle.exec("ROLLBACK", &[]).await;
                        }
                        Err("Turso batch panicked".into())
                    }
                };
                Completion {
                    token,
                    id,
                    handle,
                    result,
                }
            });
            // A read satisfied by Turso's page cache usually completes in
            // one poll. Hand the very same future to a background thread if
            // it needs I/O or backoff. Writes always run off the event loop.
            if !write {
                let _guard = state.rt.enter();
                if let Poll::Ready(done) =
                    work.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                {
                    state
                        .tx
                        .try_send(done)
                        .map_err(|_| host_err("Turso completion queue full"))?;
                    return Ok(Out::Int(1));
                }
            }
            let tx = state.tx.clone();
            let rt = state.rt.handle().clone();
            state.rt.spawn_blocking(move || {
                if tx.send(rt.block_on(work)).is_ok() {
                    notify.signal();
                }
            });
            Ok(Out::Int(0))
        }
        "dd_db_poll" => {
            let state = runtime(caller)?;
            let Ok(done) = state.rx.try_recv() else {
                return Ok(Out::Int(-1));
            };
            state.db.handles.insert(done.id, done.handle);
            match done.result {
                Ok(bytes) => {
                    reserve_and_append(caller, arg_u64(args, 0)?, &bytes, true)?;
                    Ok(Out::Int(done.token))
                }
                Err(err) => {
                    state.db.last_error = err;
                    Ok(Out::Int(-2 - done.token))
                }
            }
        }
        "dd_db_open" => {
            let (ptr, len) = read_slice_arg(args, 0, args.len() > 1)?;
            let bytes = read_mem(caller, ptr, len)?;
            let path = String::from_utf8_lossy(&bytes).into_owned();
            let state = runtime(caller)?;
            let id = state.db.open(&state.rt, &path);
            Ok(Out::Int(id))
        }
        "dd_db_exec" | "dd_db_query" => {
            let handle = arg_i64(args, 0)?;
            let (s_ptr, s_len) = read_slice_arg(args, 1, true)?;
            let (p_ptr, p_len) = read_slice_arg(args, 3, true)?;
            let sql_bytes = read_mem(caller, s_ptr, s_len)?;
            let params_bytes = read_mem(caller, p_ptr, p_len)?;
            let sql = String::from_utf8_lossy(&sql_bytes);
            let state = runtime(caller)?;
            state.db.last_error.clear();
            let Some(db) = state.db.handles.get(&handle) else {
                state.db.last_error = format!("invalid db handle {handle}");
                return Ok(Out::Int(-1));
            };
            let rt = state.rt.handle();
            let result = if name == "dd_db_exec" {
                rt.block_on(db.exec(&sql, &params_bytes))
                    .map(|count| (count, Vec::new()))
            } else {
                rt.block_on(db.query(&sql, &params_bytes))
            };
            match result {
                Ok((count, framed)) => {
                    if !framed.is_empty() {
                        reserve_and_append(caller, arg_u64(args, 5)?, &framed, true)?;
                    }
                    Ok(Out::Int(count))
                }
                Err(msg) => {
                    let code = if is_busy_or_locked(&msg) {
                        -2
                    } else if name == "dd_db_exec" && is_constraint(&msg) {
                        -3
                    } else {
                        -1
                    };
                    state.db.last_error = msg;
                    Ok(Out::Int(code))
                }
            }
        }
        "dd_db_checkpoint" => {
            let handle = arg_i64(args, 0)?;
            let state = runtime(caller)?;
            Ok(Out::Int(state.db.checkpoint(&state.rt, handle)))
        }
        "dd_db_last_error" => {
            let header = arg_u64(args, 0)?;
            let err = runtime(caller)?.db.last_error.as_bytes().to_vec();
            reserve_and_append(caller, header, &err, true)?;
            Ok(Out::Void)
        }
        "dd_db_close" => {
            let handle = arg_i64(args, 0)?;
            runtime(caller)?.db.close(handle);
            Ok(Out::Void)
        }

        _ => Err(host_err(format!("unknown Turso import {name}"))),
    }
}
