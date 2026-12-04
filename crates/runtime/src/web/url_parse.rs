//! WHATWG URL bindings. A parsed record is owned by the guest and survives a store snapshot.

use dd_v8::{FastSyncValue, JsBuffer, OpError, OpState};
use serde::Serialize;
use url::{Url, form_urlencoded, quirks};

#[derive(Serialize)]
pub(super) struct UrlRecord {
    href: String,
    origin: String,
    protocol: String,
    username: String,
    password: String,
    host: String,
    hostname: String,
    port: String,
    pathname: String,
    search: String,
    hash: String,
}

impl From<Url> for UrlRecord {
    fn from(url: Url) -> Self {
        Self {
            origin: quirks::origin(&url),
            protocol: quirks::protocol(&url).to_owned(),
            username: quirks::username(&url).to_owned(),
            password: quirks::password(&url).to_owned(),
            host: quirks::host(&url).to_owned(),
            hostname: quirks::hostname(&url).to_owned(),
            port: quirks::port(&url).to_owned(),
            pathname: quirks::pathname(&url).to_owned(),
            search: quirks::search(&url).to_owned(),
            hash: quirks::hash(&url).to_owned(),
            href: url.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CanonicalHttpUrlParts {
    pub(crate) p1: usize,
    pub(crate) p2: usize,
    pub(crate) p3: usize,
    pub(crate) p4: usize,
    pub(crate) is_https: bool,
    pub(crate) plain_query: bool,
}

#[inline]
fn is_canonical_ipv4(host: &[u8]) -> bool {
    let mut octets = 0u8;
    let mut i = 0;
    while i < host.len() {
        let start = i;
        let mut val = 0u16;
        while i < host.len() && host[i] != b'.' {
            let c = host[i];
            if !c.is_ascii_digit() {
                return false;
            }
            val = val * 10 + u16::from(c - b'0');
            i += 1;
            if i - start > 3 {
                return false;
            }
        }
        let len = i - start;
        if len == 0 || (len > 1 && host[start] == b'0') || val > 255 {
            return false;
        }
        octets += 1;
        if i == host.len() {
            return octets == 4;
        }
        if octets == 4 {
            return false;
        }
        i += 1; // skip '.'
    }
    false
}

#[inline]
fn is_canonical_ascii_domain(host: &[u8]) -> bool {
    if host.is_empty() || host[0] == b'.' || host[host.len() - 1] == b'.' {
        return false;
    }
    let mut label_start = 0;
    for (i, &c) in host.iter().enumerate() {
        if c == b'.' {
            let label = &host[label_start..i];
            if label.is_empty() || label.starts_with(b"xn--") {
                return false;
            }
            label_start = i + 1;
        } else if !matches!(c, b'a'..=b'z' | b'0'..=b'9' | b'-') {
            return false;
        }
    }
    let last = &host[label_start..];
    !last.is_empty() && !last.starts_with(b"xn--") && last[0].is_ascii_lowercase()
}

/// Zero-allocation scanner for canonical ASCII `http(s)://` URLs up to 1023
/// bytes (no userinfo, no dot-segments, no default port, no empty `?`/`#`).
/// Every accepted URL satisfies `Url::parse(input).as_str() == input` with
/// identical component boundaries.
pub(crate) fn scan_canonical_http_url_fast(input: &str) -> Option<CanonicalHttpUrlParts> {
    let b = input.as_bytes();
    let len = b.len();
    if !(9..=1023).contains(&len) {
        return None;
    }
    let (is_https, host_start) = if b.starts_with(b"http://") {
        (false, 7)
    } else if b.starts_with(b"https://") {
        (true, 8)
    } else {
        return None;
    };

    let mut i = host_start;
    while i < len && b[i] != b'/' && b[i] != b':' {
        i += 1;
    }
    let p1 = i;
    if p1 == host_start || p1 >= len {
        return None;
    }
    let host = &b[host_start..p1];
    if host != b"127.0.0.1" && !is_canonical_ascii_domain(host) && !is_canonical_ipv4(host) {
        return None;
    }

    let p2 = if b[p1] == b':' {
        let port_start = p1 + 1;
        let mut j = port_start;
        let mut port = 0u32;
        while j < len && b[j] != b'/' {
            let c = b[j];
            if !c.is_ascii_digit() {
                return None;
            }
            port = port * 10 + u32::from(c - b'0');
            j += 1;
            if j - port_start > 5 {
                return None;
            }
        }
        let port_len = j - port_start;
        if j >= len
            || port_len == 0
            || (port_len > 1 && b[port_start] == b'0')
            || port > 65535
            || (!is_https && port == 80)
            || (is_https && port == 443)
        {
            return None;
        }
        j
    } else {
        p1
    };

    // Path starts at b[p2] == b'/'.
    i = p2 + 1;
    while i < len && b[i] != b'?' && b[i] != b'#' {
        let c = b[i];
        if c == b'.' && b[i - 1] == b'/' {
            return None;
        }
        if !matches!(
            c,
            b'a'..=b'z'
                | b'A'..=b'Z'
                | b'0'..=b'9'
                | b'/'
                | b'-'
                | b'_'
                | b'.'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
        ) {
            return None;
        }
        i += 1;
    }
    let p3 = i;

    let mut plain_query = true;
    let p4 = if p3 < len && b[p3] == b'?' {
        let mut j = p3 + 1;
        while j < len && b[j] != b'#' {
            let c = b[j];
            if !(0x21..=0x7e).contains(&c) || matches!(c, b'"' | b'#' | b'\'' | b'<' | b'>') {
                return None;
            }
            if c == b'%' || c == b'+' {
                plain_query = false;
            }
            j += 1;
        }
        if j == p3 + 1 {
            return None;
        }
        j
    } else {
        p3
    };

    if p4 < len && b[p4] == b'#' {
        if p4 + 1 == len {
            return None;
        }
        for &c in &b[p4 + 1..] {
            if !(0x21..=0x7e).contains(&c) || matches!(c, b'"' | b'<' | b'>' | b'`') {
                return None;
            }
        }
    }

    Some(CanonicalHttpUrlParts {
        p1,
        p2,
        p3,
        p4,
        is_https,
        plain_query,
    })
}

/// Packs canonical ASCII `http(s)` URL boundaries (<= 1023 bytes) into a
/// 42-bit exact IEEE-754 integer:
/// - bit 0: `plain_query` (query contains neither `%` nor `+`)
/// - bit 1: `is_https` (`0` = `http:`, `1` = `https:`)
/// - bits 2..12: `p2` (host end / pathname start)
/// - bits 12..22: `p3` (pathname end / search start)
/// - bits 22..32: `p4` (search end / hash start)
/// - bits 32..42: `p1` (hostname end)
#[inline]
fn pack_url_parts(parts: CanonicalHttpUrlParts) -> f64 {
    let low: u32 = u32::from(parts.plain_query)
        | (u32::from(parts.is_https) << 1)
        | ((parts.p2 as u32) << 2)
        | ((parts.p3 as u32) << 12)
        | ((parts.p4 as u32) << 22);
    let packed: u64 = ((parts.p1 as u64) << 32) | u64::from(low);
    packed as f64
}

/// Fast borrowed parse for canonical ASCII `http(s)` URLs (<= 1023 bytes)
/// without userinfo or empty query/fragment delimiters. Returns a 42-bit
/// packed `f64` carrying all component offsets and `plain_query`, avoiding
/// string/JSON allocation and eager URL component slicing.
pub(super) fn url_parse_fast(_state: &mut OpState, input: &str) -> Option<FastSyncValue> {
    if let Some(parts) = scan_canonical_http_url_fast(input) {
        return Some(FastSyncValue::F64(pack_url_parts(parts)));
    }
    if input.len() > 1023 || !input.is_ascii() {
        return None;
    }
    let url = Url::parse(input).ok()?;
    if url.as_str() != input
        || !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query() == Some("")
        || url.fragment() == Some("")
    {
        return None;
    }
    let is_https = url.scheme().len() == 5;
    let host_start = if is_https { 8 } else { 7 };
    let p1 = host_start + quirks::hostname(&url).len();
    let p2 = host_start + quirks::host(&url).len();
    let p3 = p2 + quirks::pathname(&url).len();
    let p4 = p3 + quirks::search(&url).len();
    let hash_len = quirks::hash(&url).len();
    if p4 + hash_len != input.len() {
        return None;
    }
    let plain_query = !url
        .query()
        .is_some_and(|q| q.bytes().any(|c| c == b'%' || c == b'+'));
    Some(FastSyncValue::F64(pack_url_parts(CanonicalHttpUrlParts {
        p1,
        p2,
        p3,
        p4,
        is_https,
        plain_query,
    })))
}

/// Modes 0 and 1 parse absolute and relative URLs. The other modes update a component.
pub(super) fn op_url_record(
    _state: &mut OpState,
    mode: u32,
    href: String,
    arg: String,
) -> Option<UrlRecord> {
    let url = if mode == 1 {
        Url::parse(&arg).ok()?.join(&href).ok()?
    } else {
        let mut url = Url::parse(&href).ok()?;
        match mode {
            0 => {}
            2 => quirks::set_hash(&mut url, &arg),
            3 => quirks::set_host(&mut url, &arg).ok()?,
            4 => quirks::set_hostname(&mut url, &arg).ok()?,
            5 => quirks::set_password(&mut url, &arg).ok()?,
            6 => quirks::set_pathname(&mut url, &arg),
            7 => quirks::set_port(&mut url, &arg).ok()?,
            8 => quirks::set_protocol(&mut url, &arg).ok()?,
            9 => quirks::set_search(&mut url, &arg),
            10 => quirks::set_username(&mut url, &arg).ok()?,
            _ => return None,
        }
        url
    };
    Some(url.into())
}

pub(super) fn op_request_url(_state: &mut OpState, href: String) -> Result<String, OpError> {
    Url::parse(&href)
        .map(Into::into)
        .map_err(|_| OpError::type_error(format!("Invalid URL: '{href}'")))
}

/// `op_url_parse_search_params(string)` or `op_url_parse_search_params(null, bytes)`
pub(super) fn op_url_parse_search_params(
    _state: &mut OpState,
    text: Option<String>,
    bytes: Option<JsBuffer>,
) -> Result<Vec<(String, String)>, OpError> {
    let input = if let Some(s) = text {
        s.into_bytes()
    } else if let Some(b) = bytes {
        b.into_vec()
    } else {
        return Err(OpError::type_error("invalid parameters"));
    };
    Ok(form_urlencoded::parse(&input)
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect())
}

pub(super) fn op_url_stringify_search_params(
    _state: &mut OpState,
    pairs: Vec<(String, String)>,
) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unpack_js_style(packed: f64) -> (usize, usize, usize, usize, bool, bool) {
        assert!(packed >= 0.0 && packed < (1u64 << 53) as f64);
        let bits = packed as u64;
        let low = (bits & 0xffff_ffff) as u32;
        let plain_query = (low & 1) == 1;
        let is_https = ((low >> 1) & 1) == 1;
        let p2 = ((low >> 2) & 1023) as usize;
        let p3 = ((low >> 12) & 1023) as usize;
        let p4 = ((low >> 22) & 1023) as usize;
        let p1 = (packed / 4_294_967_296.0).floor() as usize;
        (p1, p2, p3, p4, is_https, plain_query)
    }

    #[test]
    fn canonical_http_url_fast_matches_rust_url_and_packs_cleanly() {
        let fast_cases = [
            ("http://127.0.0.1/", true),
            ("http://127.0.0.1:8080/kv-read-sharded?k=123", true),
            ("https://example.com/a/b.html?x=1&y=2#sec", true),
            ("https://api-1.internal:8443/v1/items?k=a+b", false),
            ("http://localhost:0/test?q=%20", false),
            ("http://10.0.0.1:65535/p", true),
            ("http://0.0.0.0/", true),
            ("http://255.255.255.255:1/x?a=b=c", true),
            ("http://a.b1/path/with/file.js", true),
        ];
        for (input, expected_plain) in fast_cases {
            let parts = scan_canonical_http_url_fast(input)
                .unwrap_or_else(|| panic!("expected fast scan to accept {input}"));
            let url = Url::parse(input).expect("Url::parse must succeed");
            assert_eq!(
                url.as_str(),
                input,
                "fast scan accepted non-canonical {input}"
            );

            let packed = pack_url_parts(parts);
            let (p1, p2, p3, p4, is_https, plain_query) = unpack_js_style(packed);
            let host_start = if is_https { 8 } else { 7 };
            assert_eq!(
                is_https,
                url.scheme() == "https",
                "scheme mismatch for {input}"
            );
            assert_eq!(
                plain_query, expected_plain,
                "plain_query mismatch for {input}"
            );
            assert_eq!(&input[host_start..p1], quirks::hostname(&url));
            assert_eq!(&input[host_start..p2], quirks::host(&url));
            assert_eq!(&input[p2..p3], quirks::pathname(&url));
            assert_eq!(&input[p3..p4], quirks::search(&url));
            assert_eq!(&input[p4..], quirks::hash(&url));
        }

        // Non-canonical or special URLs must be rejected by the zero-alloc scanner.
        let rejected = [
            "http://example.com",
            "http://example.com:80/",
            "https://example.com:443/",
            "http://example.com:080/",
            "http://example.com:65536/",
            "http://example.com:/",
            "http://127.1/",
            "http://0177.0.0.1/",
            "http://127.0.0.01/",
            "http://foo.123/",
            "http://EXAMPLE.COM/",
            "http://xn--bcher-kva.example/",
            "http://user@example.com/",
            "http://[::1]:8080/a",
            "http://example.com/a/../b",
            "http://example.com/a/./b",
            "http://example.com/.well-known",
            "http://example.com/a\\b",
            "http://example.com/a%20b",
            "http://example.com/items?",
            "http://example.com/items#",
            "http://example.com/items?a='b'",
            "ftp://example.com/",
        ];
        for input in rejected {
            assert!(
                scan_canonical_http_url_fast(input).is_none(),
                "fast scan should reject {input}"
            );
        }

        // Length > 1023 must reject cleanly.
        let long = format!("http://example.com/{}", "a".repeat(1010));
        assert!(scan_canonical_http_url_fast(&long).is_none());
    }
}
