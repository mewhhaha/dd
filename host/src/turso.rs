//! Local Turso SQL bridge (`env::dd_db_*`) with `busy_timeout`, `synchronous=FULL`,
//! and bounded lock/busy retries per AGENTS.md storage rules.

use super::{
    HostState, Out, arg_i64, arg_u64, host_err, read_mem, read_slice_arg, reserve_and_append,
};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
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
}

impl Runtime {
    fn new() -> Result<Self, Error> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| host_err(format!("Turso runtime init: {e}")))?;
        Ok(Self {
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

    pub fn exec(
        &mut self,
        rt: &tokio::runtime::Runtime,
        handle: i64,
        sql: &str,
        params_raw: &[u8],
    ) -> i64 {
        self.last_error.clear();
        let params = match decode_params(params_raw) {
            Ok(p) => p,
            Err(err) => {
                self.last_error = err;
                return -1;
            }
        };
        let Some(entry) = self.handles.get(&handle) else {
            self.last_error = format!("invalid db handle {handle}");
            return -1;
        };
        let conn = &entry.conn;
        for attempt in 0..MAX_BUSY_ATTEMPTS {
            let res = rt.block_on(async {
                conn.prepare_cached(sql)
                    .await?
                    .execute(params.clone())
                    .await
            });
            match res {
                Ok(changed) => return changed as i64,
                Err(err) => {
                    let msg = err.to_string();
                    if is_busy_or_locked(&msg) && attempt + 1 < MAX_BUSY_ATTEMPTS {
                        std::thread::sleep(Duration::from_millis(
                            BUSY_BACKOFF_BASE_MS * u64::from(attempt + 1),
                        ));
                        continue;
                    }
                    self.last_error = msg.clone();
                    if is_busy_or_locked(&msg) {
                        return -2;
                    }
                    if is_constraint(&msg) {
                        return -3;
                    }
                    return -1;
                }
            }
        }
        -2
    }

    pub fn query(
        &mut self,
        rt: &tokio::runtime::Runtime,
        handle: i64,
        sql: &str,
        params_raw: &[u8],
    ) -> Result<(i64, Vec<u8>), i64> {
        self.last_error.clear();
        let params = match decode_params(params_raw) {
            Ok(p) => p,
            Err(err) => {
                self.last_error = err;
                return Err(-1);
            }
        };
        let Some(entry) = self.handles.get(&handle) else {
            self.last_error = format!("invalid db handle {handle}");
            return Err(-1);
        };
        let conn = &entry.conn;
        for attempt in 0..MAX_BUSY_ATTEMPTS {
            let res = rt.block_on(async {
                let mut rows = conn
                    .prepare_cached(sql)
                    .await?
                    .query(params.clone())
                    .await?;
                let col_count = rows.column_count();
                let mut collected: Vec<Vec<Value>> = Vec::new();
                while let Some(row) = rows.next().await? {
                    let mut vals = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        vals.push(row.get_value(i)?);
                    }
                    collected.push(vals);
                }
                Ok::<_, turso::Error>((col_count, collected))
            });
            match res {
                Ok((col_count, collected)) => {
                    let count = collected.len() as i64;
                    let framed = encode_rows(col_count, &collected);
                    return Ok((count, framed));
                }
                Err(err) => {
                    let msg = err.to_string();
                    if is_busy_or_locked(&msg) && attempt + 1 < MAX_BUSY_ATTEMPTS {
                        std::thread::sleep(Duration::from_millis(
                            BUSY_BACKOFF_BASE_MS * u64::from(attempt + 1),
                        ));
                        continue;
                    }
                    self.last_error = msg.clone();
                    if is_busy_or_locked(&msg) {
                        return Err(-2);
                    }
                    return Err(-1);
                }
            }
        }
        Err(-2)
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

fn encode_rows(col_count: usize, rows: &[Vec<Value>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + rows.len() * 32);
    out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    out.extend_from_slice(&(col_count as u32).to_le_bytes());
    for row in rows {
        for val in row {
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
    }
    out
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
            if name == "dd_db_exec" {
                return Ok(Out::Int(state.db.exec(
                    &state.rt,
                    handle,
                    &sql,
                    &params_bytes,
                )));
            }
            let header = arg_u64(args, 5)?;
            let res = state.db.query(&state.rt, handle, &sql, &params_bytes);
            match res {
                Ok((count, framed)) => {
                    reserve_and_append(caller, header, &framed, true)?;
                    Ok(Out::Int(count))
                }
                Err(code) => Ok(Out::Int(code)),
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
