#[path = "console/format.rs"]
mod format;
use super::*;
use format::Message;
use tokio::sync::broadcast;

/// Longest console message kept, in bytes; the rest is cut and counted.
const MAX_CONSOLE_MESSAGE_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerConsoleLevel {
    Debug,
    Info,
    Warn,
    Error,
}

/// One worker `console` call, formatted.
#[derive(Clone, Debug, Serialize)]
pub struct WorkerConsoleLine {
    pub worker: String,
    /// The runtime request the call ran under; empty outside a request.
    pub request_id: String,
    pub level: WorkerConsoleLevel,
    pub message: String,
}

/// Where an isolate's console output goes besides `tracing`: the
/// subscribers of `RuntimeService::subscribe_console`.
#[derive(Clone)]
pub(crate) struct WorkerConsoleSink(pub(crate) broadcast::Sender<WorkerConsoleLine>);

impl WorkerConsoleSink {
    pub(crate) fn new() -> Self {
        Self(broadcast::channel(1024).0)
    }
}

/// `op_console_write(level, message, indent, request_id)`: logs one console call as a
/// `dd::worker` tracing event and hands it to console subscribers. Deployment
/// validation isolates have no worker and log nothing, so a module's
/// top-level output appears once, when it really loads.
pub(crate) fn op_console_write(
    state: &mut OpState,
    level: u32,
    message: Message,
    indent: String,
    request_id: String,
) {
    mark_worker_snapshot_tainted(state);
    let mut out = ConsoleOutput::default();
    out.append(&indent);
    out.append_output(&message.render(MAX_CONSOLE_MESSAGE_BYTES), &indent);
    emit(state, level, out.finish(), request_id);
}

pub(crate) fn op_console_inspect(
    state: &mut OpState,
    message: Message,
) -> std::result::Result<String, OpError> {
    // Hooks receive the full string inside JS. Respect the isolate's configured
    // heap bound before allocating an expanded host string on its behalf.
    let limit = state
        .try_borrow::<RuntimeExecutionLimits>()
        .map_or(0, |l| l.max_isolate_heap_bytes);
    let out = message.render(if limit == 0 { usize::MAX } else { limit });
    if out.total != out.text.len() {
        return Err(OpError::range_error(
            "Inspected value exceeds the isolate heap limit",
        ));
    }
    Ok(out.text)
}

fn emit(state: &OpState, level: u32, message: String, request_id: String) {
    let Some(WorkerCacheNamespace(worker)) = state.try_borrow::<WorkerCacheNamespace>() else {
        return;
    };
    let level = match level {
        0 => WorkerConsoleLevel::Debug,
        1 => WorkerConsoleLevel::Info,
        2 => WorkerConsoleLevel::Warn,
        _ => WorkerConsoleLevel::Error,
    };
    match level {
        WorkerConsoleLevel::Debug => {
            tracing::debug!(target: "dd::worker", worker = %worker, request_id = %request_id, "{message}")
        }
        WorkerConsoleLevel::Info => {
            tracing::info!(target: "dd::worker", worker = %worker, request_id = %request_id, "{message}")
        }
        WorkerConsoleLevel::Warn => {
            tracing::warn!(target: "dd::worker", worker = %worker, request_id = %request_id, "{message}")
        }
        WorkerConsoleLevel::Error => {
            tracing::error!(target: "dd::worker", worker = %worker, request_id = %request_id, "{message}")
        }
    }
    if let Some(sink) = state.try_borrow::<WorkerConsoleSink>()
        && sink.0.receiver_count() > 0
    {
        let _ = sink.0.send(WorkerConsoleLine {
            worker: worker.clone(),
            request_id,
            level,
            message,
        });
    }
}

#[derive(Deserialize)]
pub(crate) struct ConsoleTable {
    headers: Vec<String>,
    cells: Vec<Vec<Message>>,
    omitted: usize,
}

// Retain a prefix while measuring the full output. Nested multiline groups
// can expand far beyond the byte size of the inspection records.
struct ConsoleOutput {
    text: String,
    total: usize,
    units: usize,
    newlines: usize,
    limit: usize,
}

impl Default for ConsoleOutput {
    fn default() -> Self {
        Self::new(MAX_CONSOLE_MESSAGE_BYTES)
    }
}

impl ConsoleOutput {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            total: 0,
            units: 0,
            newlines: 0,
            limit,
        }
    }

    fn append(&mut self, s: &str) {
        if self.total < self.limit {
            let end = s.floor_char_boundary((self.limit - self.total).min(s.len()));
            self.text.push_str(&s[..end]);
        }
        self.total = self.total.saturating_add(s.len());
        self.units = self.units.saturating_add(s.encode_utf16().count());
        self.newlines = self
            .newlines
            .saturating_add(s.bytes().filter(|&b| b == b'\n').count());
    }

    fn append_output(&mut self, value: &Self, indent: &str) {
        let total = self
            .total
            .saturating_add(value.total)
            .saturating_add(value.newlines.saturating_mul(indent.len()));
        let units = self
            .units
            .saturating_add(value.units)
            .saturating_add(value.newlines.saturating_mul(indent.encode_utf16().count()));
        let newlines = self.newlines.saturating_add(value.newlines);
        if self.total < self.limit {
            if indent.is_empty() {
                self.append(&value.text);
            } else {
                for part in value.text.split_inclusive('\n') {
                    self.append(part);
                    if part.ends_with('\n') {
                        self.append(indent);
                    }
                    if self.total >= self.limit {
                        break;
                    }
                }
            }
        }
        self.total = total;
        self.units = units;
        self.newlines = newlines;
    }

    fn repeat(&mut self, ch: char, count: usize) {
        let fits = self.limit.saturating_sub(self.total) / ch.len_utf8();
        self.text.extend(std::iter::repeat_n(ch, count.min(fits)));
        self.total = self
            .total
            .saturating_add(count.saturating_mul(ch.len_utf8()));
        self.units = self
            .units
            .saturating_add(count.saturating_mul(ch.len_utf16()));
    }
    fn border(&mut self, widths: &[usize], start: char, mid: char, end: char) {
        self.repeat(start, 1);
        for (i, width) in widths.iter().enumerate() {
            if i > 0 {
                self.repeat(mid, 1);
            }
            self.repeat('─', *width);
        }
        self.repeat(end, 1);
    }
    fn row(&mut self, cells: &[ConsoleOutput], widths: &[usize], indent: &str) {
        self.append("│");
        for (cell, width) in cells.iter().zip(widths) {
            self.append(" ");
            self.append_output(cell, indent);
            self.repeat(' ', width.saturating_sub(cell.units + 1));
            self.append("│");
        }
    }
    fn finish(mut self) -> String {
        if self.total > self.text.len() {
            self.text.push_str(&format!(
                "... [{} more bytes]",
                self.total - self.text.len()
            ));
        }
        self.text
    }
}

pub(crate) fn op_console_table(
    state: &mut OpState,
    table: ConsoleTable,
    indent: String,
    request_id: String,
) {
    mark_worker_snapshot_tainted(state);
    let headers: Vec<_> = table
        .headers
        .into_iter()
        .map(|h| Message::Text(h).render(MAX_CONSOLE_MESSAGE_BYTES))
        .collect();
    let mut widths: Vec<_> = headers.iter().map(|v| v.units + 2).collect();
    let cells: Vec<Vec<_>> = table
        .cells
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|m| m.render(MAX_CONSOLE_MESSAGE_BYTES))
                .collect()
        })
        .collect();
    for row in &cells {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.units + 2);
        }
    }
    let mut out = ConsoleOutput::default();
    let newline = |out: &mut ConsoleOutput| {
        out.append("\n");
        out.append(&indent);
    };
    out.append(&indent);
    out.border(&widths, '┌', '┬', '┐');
    newline(&mut out);
    out.row(&headers, &widths, &indent);
    newline(&mut out);
    out.border(&widths, '├', '┼', '┤');
    for row in &cells {
        newline(&mut out);
        out.row(row, &widths, &indent);
    }
    newline(&mut out);
    out.border(&widths, '└', '┴', '┘');
    if table.omitted > 0 {
        newline(&mut out);
        out.append(&format!(
            "... {} more row{}",
            table.omitted,
            if table.omitted > 1 { "s" } else { "" }
        ));
    }
    emit(state, 1, out.finish(), request_id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_messages_are_cut_on_a_char_boundary() {
        let message = "é".repeat(MAX_CONSOLE_MESSAGE_BYTES);
        let mut output = ConsoleOutput::default();
        output.append(&message);
        let cut = output.finish();
        assert!(cut.ends_with(&format!("... [{} more bytes]", MAX_CONSOLE_MESSAGE_BYTES)));
        let mut output = ConsoleOutput::default();
        output.append("short");
        assert_eq!(output.finish(), "short");
    }
}
