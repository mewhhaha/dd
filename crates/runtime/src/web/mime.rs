//! Fetch Content-Type extraction for Request and Response body consumers.

use dd_v8::OpState;
use serde::Serialize;
use std::collections::HashSet;

#[derive(Serialize)]
pub(super) struct BodyMime {
    essence: String,
    serialized: String,
    boundary: Option<String>,
}

pub(super) fn token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

// Consume one possibly unterminated HTTP quoted string, unescaping quoted pairs.
fn quoted(input: &str) -> (String, &str) {
    let mut value = String::new();
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => break,
            '\\' => value.push(chars.next().unwrap_or('\\')),
            _ => value.push(c),
        }
    }
    (value, chars.as_str())
}

struct MediaType {
    essence: String,
    params: Vec<(String, String)>,
}

const WHITESPACE: [char; 4] = [' ', '\t', '\r', '\n'];

impl MediaType {
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim_matches(WHITESPACE);
        let (essence, mut rest) = value.split_once(';').unwrap_or((value, ""));
        let (ty, subtype) = essence.trim_end_matches(WHITESPACE).split_once('/')?;
        if !token(ty) || !token(subtype) || essence.trim_end_matches(WHITESPACE) == "*/*" {
            return None;
        }
        let mut params = Vec::new();
        let mut seen = HashSet::new();
        while !rest.is_empty() {
            rest = rest.trim_start_matches(WHITESPACE);
            let Some(index) = rest.find([';', '=']) else {
                break;
            };
            let name = &rest[..index];
            let has_value = rest.as_bytes()[index] == b'=';
            rest = &rest[index + 1..];
            if !has_value {
                continue;
            }
            let value = if let Some(after_quote) = rest.strip_prefix('"') {
                let (value, tail) = quoted(after_quote);
                rest = tail.split_once(';').map_or("", |(_, r)| r);
                value
            } else {
                let (value, tail) = rest.split_once(';').unwrap_or((rest, ""));
                rest = tail;
                let value = value.trim_end_matches(WHITESPACE);
                if value.is_empty() {
                    continue;
                }
                value.to_owned()
            };
            if token(name)
                && value
                    .chars()
                    .all(|c| matches!(c, '\t' | ' '..='~' | '\u{80}'..='\u{ff}'))
            {
                let name = name.to_ascii_lowercase();
                if seen.insert(name.clone()) {
                    params.push((name, value));
                }
            }
        }
        Some(Self {
            essence: format!(
                "{}/{}",
                ty.to_ascii_lowercase(),
                subtype.to_ascii_lowercase()
            ),
            params,
        })
    }

    fn parameter(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, val)| val.as_str())
    }

    fn into_body_mime(self) -> BodyMime {
        let boundary = self.parameter("boundary").map(str::to_owned);
        let mut serialized = self.essence.clone();
        for (name, value) in self.params {
            serialized.push(';');
            serialized.push_str(&name);
            serialized.push('=');
            if token(&value) {
                serialized.push_str(&value);
            } else {
                serialized.push('"');
                for c in value.chars() {
                    if matches!(c, '"' | '\\') {
                        serialized.push('\\');
                    }
                    serialized.push(c);
                }
                serialized.push('"');
            }
        }
        BodyMime {
            essence: self.essence,
            serialized,
            boundary,
        }
    }
}

fn extract(header: &str) -> Option<BodyMime> {
    let mut last: Option<MediaType> = None;
    let mut charset = None;
    let mut in_quote = false;
    let mut escaped = false;
    // Commas separate media types only outside quoted strings.
    for value in header.split(|c| {
        if escaped {
            escaped = false;
        } else if in_quote && c == '\\' {
            escaped = true;
        } else if c == '"' {
            in_quote = !in_quote;
        } else if !in_quote && c == ',' {
            return true;
        }
        false
    }) {
        let Some(mut media) = MediaType::parse(value) else {
            continue;
        };
        if last
            .as_ref()
            .is_none_or(|prior| prior.essence != media.essence)
        {
            charset = media.parameter("charset").map(str::to_owned);
        } else if media.parameter("charset").is_none()
            && let Some(charset) = &charset
        {
            media.params.push(("charset".into(), charset.clone()));
        }
        last = Some(media);
    }
    last.map(MediaType::into_body_mime)
}

pub(super) fn op_body_mime(_state: &mut OpState, header: String) -> Option<BodyMime> {
    extract(&header)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn body_mime_preserves_quoted_parameters_and_fetch_charset() {
        let mime =
            extract(r#"Text/Plain;Charset=utf-8, */*, text/plain;boundary="a,;\"b";BOUNDARY=c"#)
                .unwrap();
        assert_eq!(mime.boundary.as_deref(), Some("a,;\"b"));
        assert_eq!(
            mime.serialized,
            r#"text/plain;boundary="a,;\"b";charset=utf-8"#
        );
        assert!(extract("invalid, */*").is_none());
    }
}
