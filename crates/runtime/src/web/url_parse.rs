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

/// Fast borrowed parse for canonical ASCII `http(s)` URLs without userinfo or
/// empty query/fragment delimiters. Returns 5 UTF-16 slice offsets into `input`
/// (`[proto_end, hostname_end, host_end, path_end, search_end]`), avoiding JSON
/// serialization and eager allocation of unused URL components.
pub(super) fn url_parse_fast(_state: &mut OpState, input: &str) -> Option<FastSyncValue> {
    if input.len() > 4096 || !input.is_ascii() {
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
    let proto_end = url.scheme().len() + 1;
    let host_start = proto_end + 2;
    let hostname_end = host_start + quirks::hostname(&url).len();
    let host_end = host_start + quirks::host(&url).len();
    let path_end = host_end + quirks::pathname(&url).len();
    let search_end = path_end + quirks::search(&url).len();
    let hash_len = quirks::hash(&url).len();
    if search_end + hash_len != input.len() {
        return None;
    }
    Some(FastSyncValue::Text(vec![
        proto_end as u16,
        hostname_end as u16,
        host_end as u16,
        path_end as u16,
        search_end as u16,
    ]))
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
