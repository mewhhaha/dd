// `TextEncoder`, `TextDecoder`, and forgiving base64, ported from deno_web's
// lib.rs (Copyright 2018-2026 the Deno authors, MIT license). Streaming
// decoders live in the op state behind a numeric handle instead of a
// garbage-collected wrapper; the decoder's JS object frees it.

use crate::ops::HandleTable;
use base64::Engine;
use dd_v8::{JsBuffer, OpError, OpState};
use encoding_rs::{CoderResult, Decoder, DecoderResult, Encoding};

/// Streaming decoders, each with whether it is fatal.
pub(crate) type Decoders = HandleTable<(Decoder, bool)>;

pub(super) fn op_encoding_normalize_label(
    _state: &mut OpState,
    label: String,
) -> Result<String, OpError> {
    let encoding = Encoding::for_label_no_replacement(label.as_bytes()).ok_or_else(|| {
        OpError::range_error(format!(
            "The encoding label provided ('{label}') is invalid."
        ))
    })?;
    Ok(encoding.name().to_lowercase())
}

fn decode(decoder: &mut Decoder, fatal: bool, data: &[u8], last: bool) -> Result<String, OpError> {
    if data.is_empty() && !last {
        // Avoid feeding empty non-final chunks to `encoding_rs`, which clears
        // pending multi-byte lead state in big5/euc-kr/shift_jis (encoding_rs#126).
        return Ok(String::new());
    }
    let max_length = decoder
        .max_utf16_buffer_length(data.len())
        .ok_or_else(|| OpError::range_error("Value too large to decode"))?;
    let mut output = vec![0u16; max_length];
    let written = if fatal {
        let (result, _, written) =
            decoder.decode_to_utf16_without_replacement(data, &mut output, last);
        match result {
            DecoderResult::InputEmpty => written,
            DecoderResult::OutputFull => {
                return Err(OpError::range_error("Provided buffer too small"));
            }
            DecoderResult::Malformed(_, _) => {
                return Err(OpError::type_error("The encoded data is not valid"));
            }
        }
    } else {
        let (result, _, written, _) = decoder.decode_to_utf16(data, &mut output, last);
        match result {
            CoderResult::InputEmpty => written,
            CoderResult::OutputFull => {
                return Err(OpError::range_error("Provided buffer too small"));
            }
        }
    };
    output.truncate(written);
    Ok(String::from_utf16_lossy(&output))
}

fn new_decoder(label: &str, ignore_bom: bool) -> Result<Decoder, OpError> {
    let encoding = Encoding::for_label(label.as_bytes()).ok_or_else(|| {
        OpError::range_error(format!(
            "The encoding label provided ('{label}') is invalid."
        ))
    })?;
    Ok(if ignore_bom {
        encoding.new_decoder_without_bom_handling()
    } else {
        encoding.new_decoder_with_bom_removal()
    })
}

pub(super) fn op_encoding_decode_single(
    _state: &mut OpState,
    data: JsBuffer,
    label: String,
    fatal: bool,
    ignore_bom: bool,
) -> Result<String, OpError> {
    let mut decoder = new_decoder(&label, ignore_bom)?;
    decode(&mut decoder, fatal, &data, true)
}

pub(super) fn op_encoding_new_decoder(
    state: &mut OpState,
    label: String,
    fatal: bool,
    ignore_bom: bool,
) -> Result<u32, OpError> {
    let decoder = new_decoder(&label, ignore_bom)?;
    if !state.has::<Decoders>() {
        state.put(Decoders::default());
    }
    Ok(state.borrow_mut::<Decoders>().insert((decoder, fatal)))
}

/// Decodes a chunk with a streaming decoder; the last chunk (`stream ==
/// false`) frees it.
pub(super) fn op_encoding_decode(
    state: &mut OpState,
    data: JsBuffer,
    handle: u32,
    stream: bool,
) -> Result<String, OpError> {
    let decoders = state
        .try_borrow_mut::<Decoders>()
        .ok_or_else(|| OpError::type_error("TextDecoder state is gone"))?;
    let (decoder, fatal) = decoders
        .get_mut(handle)
        .ok_or_else(|| OpError::type_error("TextDecoder state is gone"))?;
    let result = decode(decoder, *fatal, &data, !stream);
    if !stream || result.is_err() {
        decoders.remove(handle);
    }
    result
}

pub(super) fn op_encoding_drop_decoder(state: &mut OpState, handle: u32) {
    if let Some(decoders) = state.try_borrow_mut::<Decoders>() {
        decoders.remove(handle);
    }
}

fn is_ascii_whitespace(byte: u8) -> bool {
    matches!(byte, b'\t' | b'\n' | 0x0c | b'\r' | b' ')
}

/// <https://infra.spec.whatwg.org/#forgiving-base64-decode>
fn forgiving_base64_decode(input: &str) -> Result<Vec<u8>, OpError> {
    let invalid = || OpError::new("Failed to decode base64");
    let mut data = input
        .bytes()
        .filter(|byte| !is_ascii_whitespace(*byte))
        .collect::<Vec<_>>();
    if data.len() % 4 == 0 {
        if data.ends_with(b"==") {
            data.truncate(data.len() - 2);
        } else if data.ends_with(b"=") {
            data.truncate(data.len() - 1);
        }
    }
    if data.len() % 4 == 1
        || data
            .iter()
            .any(|byte| !(byte.is_ascii_alphanumeric() || *byte == b'+' || *byte == b'/'))
    {
        return Err(invalid());
    }
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true)
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireNone),
    );
    engine.decode(&data).map_err(|_| invalid())
}

/// <https://html.spec.whatwg.org/multipage/webappapis.html#dom-btoa>
pub(super) fn op_base64_btoa(_state: &mut OpState, input: String) -> Result<String, OpError> {
    if input.is_ascii() {
        return Ok(base64::engine::general_purpose::STANDARD.encode(input.as_bytes()));
    }
    let mut bytes = Vec::with_capacity(input.len());
    for ch in input.chars() {
        let code = ch as u32;
        if code > 0xff {
            return Err(OpError::custom(
                "DOMExceptionInvalidCharacterError",
                "btoa input must be Latin1",
            ));
        }
        bytes.push(code as u8);
    }
    Ok(base64::engine::general_purpose::STANDARD.encode(&bytes))
}

/// <https://html.spec.whatwg.org/multipage/webappapis.html#dom-atob>
pub(super) fn op_base64_atob(_state: &mut OpState, input: String) -> Result<String, OpError> {
    let bytes = forgiving_base64_decode(&input).map_err(|_| {
        OpError::custom(
            "DOMExceptionInvalidCharacterError",
            "atob input is not valid base64",
        )
    })?;
    if bytes.is_ascii() {
        // SAFETY: `bytes.is_ascii()` guarantees valid UTF-8.
        return Ok(String::from_utf8(bytes).expect("ascii is valid utf-8"));
    }
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(byte));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::forgiving_base64_decode;

    #[test]
    fn forgiving_base64_follows_the_infra_spec() {
        assert_eq!(forgiving_base64_decode("aGk=").unwrap(), b"hi");
        assert_eq!(forgiving_base64_decode(" aG k ").unwrap(), b"hi");
        assert_eq!(forgiving_base64_decode("aGk").unwrap(), b"hi");
        assert_eq!(forgiving_base64_decode("YQ").unwrap(), b"a");
        assert_eq!(forgiving_base64_decode("YR==").unwrap(), b"a");
        assert!(forgiving_base64_decode("a").is_err());
        assert!(forgiving_base64_decode("a===").is_err());
        assert!(forgiving_base64_decode("a-b_").is_err());
    }
}
