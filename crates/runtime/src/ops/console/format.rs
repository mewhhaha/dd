//! Postorder inspection records from the guest. Only the guest observes JS
//! properties and calls hooks. Quoting, grouping and line layout happen here.
use super::ConsoleOutput;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum Message {
    Text(String),
    Document(Vec<Token>),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Format {
    Quote(String, usize),
    Key(String),
    Join(usize),
    Group(Group),
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum Token {
    Text(String),
    Format(Format),
}

#[derive(Deserialize)]
pub(crate) struct Group {
    count: usize,
    base: String,
    open: String,
    close: String,
    width: f64,
    reference: usize,
}

fn quote(value: &str, omitted: usize, limit: usize) -> ConsoleOutput {
    let delimiter = if !value.contains('\'') {
        '\''
    } else if !value.contains('"') {
        '"'
    } else if !value.contains('`') && !value.contains("${") {
        '`'
    } else {
        '\''
    };
    let mut out = ConsoleOutput::new(limit);
    let mut buf = [0; 4];
    let delimiter_text = delimiter.encode_utf8(&mut buf);
    out.append(delimiter_text);
    let mut start = 0;
    for (offset, byte) in value.bytes().enumerate() {
        if byte >= 32 && byte != 127 && byte != b'\\' && byte != delimiter as u8 {
            continue;
        }
        out.append(&value[start..offset]);
        match byte {
            8 => out.append("\\b"),
            9 => out.append("\\t"),
            10 => out.append("\\n"),
            11 => out.append("\\v"),
            12 => out.append("\\f"),
            13 => out.append("\\r"),
            b if b == delimiter as u8 || b == b'\\' => {
                out.append("\\");
                out.append(&value[offset..offset + 1]);
            }
            b => out.append(&format!("\\x{b:02x}")),
        }
        start = offset + 1;
    }
    out.append(&value[start..]);
    out.append(delimiter_text);
    if omitted > 0 {
        out.append(&format!(
            "... {omitted} more character{}",
            if omitted == 1 { "" } else { "s" }
        ));
    }
    out
}

fn identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    let start = |b: u8| b.is_ascii_alphabetic() || b == b'_' || b == b'$';
    bytes.next().is_some_and(start) && bytes.all(|b| start(b) || b.is_ascii_digit())
}

impl Group {
    fn render(self, fields: &[ConsoleOutput], limit: usize) -> ConsoleOutput {
        let mut out = ConsoleOutput::new(limit);
        if self.reference != 0 {
            out.append(&format!("<ref *{}> ", self.reference));
        }
        out.append(&self.base);
        if fields.is_empty() && !self.base.is_empty() {
            return out;
        }
        if !self.base.is_empty() {
            out.append(" ");
        }
        out.append(&self.open);
        if !fields.is_empty() {
            let width = self.base.encode_utf16().count()
                + usize::from(!self.base.is_empty())
                + self.open.encode_utf16().count()
                + self.close.encode_utf16().count()
                + fields.iter().map(|f| f.units + 2).sum::<usize>();
            let multiline = width as f64 > self.width
                || self.base.contains('\n')
                || fields.iter().any(|f| f.newlines > 0);
            for (i, field) in fields.iter().enumerate() {
                if i > 0 {
                    out.append(",");
                }
                if multiline {
                    out.append("\n  ");
                    out.append_output(field, "  ");
                } else {
                    out.append(" ");
                    out.append_output(field, "");
                }
            }
            out.append(if multiline { "\n" } else { " " });
        }
        out.append(&self.close);
        out
    }
}

impl Message {
    pub(super) fn render(self, limit: usize) -> ConsoleOutput {
        let literal = |s: &str| {
            let mut out = ConsoleOutput::new(limit);
            out.append(s);
            out
        };
        let join = |fields: &[ConsoleOutput]| {
            let mut out = ConsoleOutput::new(limit);
            for field in fields {
                out.append_output(field, "");
            }
            out
        };
        let tokens = match self {
            Self::Text(text) => return literal(&text),
            Self::Document(tokens) => tokens,
        };
        let mut stack = Vec::<ConsoleOutput>::new();
        for token in tokens {
            let value = match token {
                Token::Text(text) => literal(&text),
                Token::Format(Format::Quote(s, omitted)) => quote(&s, omitted, limit),
                Token::Format(Format::Key(s)) => {
                    if identifier(&s) {
                        literal(&s)
                    } else {
                        quote(&s, 0, limit)
                    }
                }
                Token::Format(Format::Join(n)) => {
                    let start = stack.len().saturating_sub(n);
                    let value = join(&stack[start..]);
                    stack.truncate(start);
                    value
                }
                Token::Format(Format::Group(group)) => {
                    let start = stack.len().saturating_sub(group.count);
                    let value = group.render(&stack[start..], limit);
                    stack.truncate(start);
                    value
                }
            };
            stack.push(value);
        }
        join(&stack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clipping_a_nested_group_preserves_layout_and_exact_utf8_length() {
        let doc = serde_json::json!([
            "é\n".repeat(101),
            { "group": { "count": 1, "base": "", "open": "[", "close": "]", "width": 2, "reference": 0 } },
            { "group": { "count": 1, "base": "", "open": "{", "close": "}", "width": 2, "reference": 0 } }
        ]);
        let render = |limit| {
            serde_json::from_value::<Message>(doc.clone())
                .unwrap()
                .render(limit)
        };
        let full = render(usize::MAX);
        for limit in [0, 1, 7, 8, 9, 31, 127] {
            let short = render(limit);
            assert_eq!(
                short.text,
                full.text[..full.text.floor_char_boundary(limit)]
            );
            assert_eq!(
                (short.total, short.units, short.newlines),
                (full.total, full.units, full.newlines)
            );
        }
    }
}
