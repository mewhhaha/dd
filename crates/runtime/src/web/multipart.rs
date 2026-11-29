//! Multipart/form-data framing. File views share the owned HTTP body.

use super::blob::{Blob, BlobRef, get_blob, insert};
use bytes::Bytes;
use dd_v8::{JsBuffer, OpError, OpState};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 128;

#[derive(Serialize)]
pub(super) struct Part {
    name: String,
    filename: Option<String>,
    mime: String,
    start: usize,
    end: usize,
}

// Delimiters occupy an entire CRLF-terminated line. The closing delimiter may end at EOF.
fn delimiter(body: &[u8], mut offset: usize, marker: &[u8]) -> Option<(usize, usize, bool)> {
    for line in body.get(offset..)?.split_inclusive(|&b| b == b'\n') {
        let start = offset;
        offset += line.len();
        if start != 0 && !body[..start].ends_with(b"\r\n") {
            continue;
        }
        let terminated = line.ends_with(b"\r\n");
        let line = line.strip_suffix(b"\r\n").unwrap_or(line);
        let Some(suffix) = line.strip_prefix(marker) else {
            continue;
        };
        let closing = suffix.starts_with(b"--");
        let padding = suffix.strip_prefix(b"--").unwrap_or(suffix);
        if (terminated || closing) && padding.iter().all(|b| matches!(b, b' ' | b'\t')) {
            return Some((start, offset, closing));
        }
    }
    None
}

fn parse_headers(bytes: &[u8], start: usize, end: usize) -> Result<Option<Part>, OpError> {
    let mut disposition = "";
    let mut mime = "application/octet-stream";
    let headers = String::from_utf8_lossy(bytes);
    let mut count = 0;
    for line in headers.split("\r\n") {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        count += 1;
        if count > MAX_HEADERS {
            return Err(OpError::type_error("Multipart part has too many headers"));
        }
        let value = value.trim_matches([' ', '\t']);
        if !super::mime::token(name) || value.contains(['\0', '\r', '\n']) {
            return Err(OpError::type_error("Invalid multipart header"));
        }
        if name.eq_ignore_ascii_case("content-disposition") {
            disposition = value;
        } else if name.eq_ignore_ascii_case("content-type") && !value.is_empty() {
            mime = value;
        }
    }
    let mut name = None;
    let mut filename = None;
    let mut rest = disposition.split_once(';').map_or("", |(_, tail)| tail);
    while let Some((key, after)) = rest.split_once('=') {
        let value;
        if let Some(quoted) = after.strip_prefix('"') {
            let (before, tail) = quoted.split_once('"').unwrap_or((quoted, ""));
            value = before;
            rest = tail.split_once(';').map_or("", |(_, tail)| tail);
        } else {
            (value, rest) = after.split_once(';').unwrap_or((after, ""));
        }
        if key.trim().eq_ignore_ascii_case("name") {
            name = Some(value);
        } else if key.trim().eq_ignore_ascii_case("filename") {
            filename = Some(value.to_owned());
        }
    }
    Ok(name.map(|name| Part {
        name: name.to_owned(),
        filename,
        mime: mime.to_owned(),
        start,
        end,
    }))
}

fn parse(body: &[u8], boundary: &str) -> Result<Vec<Part>, OpError> {
    if boundary.is_empty() {
        return Err(OpError::type_error(
            "Multipart form data must provide a boundary",
        ));
    }
    let marker = format!("--{boundary}");
    let marker = marker.as_bytes();
    let (_, mut headers, mut closing) = delimiter(body, 0, marker)
        .ok_or_else(|| OpError::type_error("Unable to parse body as form data"))?;
    let mut parts = Vec::new();
    while !closing {
        let remaining = &body[headers..];
        let window = &remaining[..remaining.len().min(MAX_HEADER_BYTES + 2)];
        let Some(length) = window.windows(4).position(|w| w == b"\r\n\r\n") else {
            if remaining.len() > MAX_HEADER_BYTES {
                return Err(OpError::type_error("Multipart part headers are too large"));
            }
            break;
        };
        let start = headers + length + 4;
        let Some((pos, next, last)) = delimiter(body, start, marker) else {
            break;
        };
        if let Some(part) = parse_headers(&remaining[..length], start, start.max(pos - 2))? {
            parts.push(part);
        }
        headers = next;
        closing = last;
    }
    Ok(parts)
}

#[derive(Serialize)]
pub(super) struct Field {
    name: String,
    #[serde(flatten)]
    value: FieldValue,
}

#[derive(Serialize)]
#[serde(untagged)]
enum FieldValue {
    Text {
        text: String,
    },
    File {
        filename: String,
        mime: String,
        file: BlobRef,
    },
}

pub(super) fn op_multipart_parse(
    state: &mut OpState,
    body: JsBuffer,
    boundary: String,
) -> Result<Vec<Field>, OpError> {
    let bytes = Bytes::from(body.into_vec());
    let parts = parse(&bytes, &boundary)?;
    Ok(parts
        .into_iter()
        .map(|part| {
            let view = bytes.slice(part.start..part.end);
            let value = match part.filename {
                Some(filename) => FieldValue::File {
                    filename,
                    mime: part.mime,
                    file: insert(state, Blob::bytes(view)),
                },
                None => FieldValue::Text {
                    text: String::from_utf8_lossy(
                        view.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&view),
                    )
                    .into_owned(),
                },
            };
            Field {
                name: part.name,
                value,
            }
        })
        .collect())
}

#[derive(Deserialize)]
pub(super) struct Entry {
    name: String,
    text: Option<String>,
    filename: Option<String>,
    mime: Option<String>,
    file: Option<String>,
}

#[derive(Serialize)]
pub(super) struct MultipartEncoding {
    boundary: String,
    blob: BlobRef,
}

fn normalize_lines(value: &str) -> String {
    value
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace('\n', "\r\n")
}

fn escaped(value: &str) -> String {
    value
        .replace('\r', "%0D")
        .replace('\n', "%0A")
        .replace('"', "%22")
}

pub(super) fn op_multipart_encode(
    state: &mut OpState,
    entries: Vec<Entry>,
) -> Result<MultipartEncoding, OpError> {
    let boundary = Uuid::new_v4().simple().to_string();
    let mut chunks = Vec::with_capacity(entries.len());
    for entry in entries {
        let name = escaped(&normalize_lines(&entry.name));
        let mut header = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"");
        if let Some(filename) = entry.filename {
            let filename = escaped(&filename);
            let mime = entry
                .mime
                .filter(|m| !m.is_empty())
                .unwrap_or_else(|| "application/octet-stream".into());
            header.push_str(&format!(
                "; filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n"
            ));
            chunks.push(Blob::bytes(header.into()));
            chunks.push(get_blob(
                state,
                &entry
                    .file
                    .ok_or_else(|| OpError::type_error("Missing multipart file"))?,
            )?);
            chunks.push(Blob::bytes(Bytes::from_static(b"\r\n")));
        } else {
            header.push_str("\r\n\r\n");
            header.push_str(&normalize_lines(entry.text.as_deref().unwrap_or_default()));
            header.push_str("\r\n");
            chunks.push(Blob::bytes(header.into()));
        }
    }
    chunks.push(Blob::bytes(format!("--{boundary}--").into()));
    Ok(MultipartEncoding {
        boundary,
        blob: insert(state, Blob::compose(chunks)?),
    })
}
