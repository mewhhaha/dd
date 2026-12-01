//! Fetch header-list operations shared by Request, Response and Headers.

use dd_v8::{OpError, OpState};
use std::collections::HashMap;

type List = Vec<(String, String)>;

// A null result lets the guest reuse an already normalized header list.
pub(super) fn op_normalize_headers(
    _state: &mut OpState,
    mut list: List,
) -> Result<Option<List>, OpError> {
    let changed = normalize_headers(&mut list)?;
    Ok(changed.then_some(list))
}

pub(crate) fn normalize_headers(list: &mut List) -> Result<bool, OpError> {
    let mut changed = false;
    // HeaderMap already gives HTTP field names in lowercase. They still need
    // validation and value trimming, without building a spelling map.
    let mut spellings = list
        .iter()
        .any(|(name, _)| name.bytes().any(|byte| byte.is_ascii_uppercase()))
        .then(HashMap::new);
    for (name, value) in list {
        if !super::mime::token(name) {
            return Err(OpError::type_error(format!(
                "Invalid header name: \"{name}\""
            )));
        }
        let trimmed = value.trim_matches([' ', '\t', '\n', '\r']);
        if trimmed.bytes().any(|b| matches!(b, b'\n' | b'\r' | 0))
            || (!trimmed.is_ascii() && trimmed.chars().any(|ch| u32::from(ch) > 255))
        {
            return Err(OpError::type_error(format!(
                "Invalid header value: \"{value}\""
            )));
        }
        if trimmed.len() != value.len() {
            *value = trimmed.to_owned();
            changed = true;
        }
        if let Some(spellings) = &mut spellings {
            let first = spellings
                .entry(name.to_ascii_lowercase())
                .or_insert_with(|| name.clone());
            if name != first {
                name.clone_from(first);
                changed = true;
            }
        }
    }
    Ok(changed)
}

pub(super) fn op_sorted_headers(_state: &mut OpState, list: List) -> List {
    sorted_headers(list)
}

/// Produce the Fetch sort-and-combine order for iteration or the HTTP response.
pub(crate) fn sorted_headers(mut list: List) -> List {
    if list.len() <= 1 {
        if let Some((name, _)) = list.first_mut()
            && name.bytes().any(|b| b.is_ascii_uppercase())
        {
            name.make_ascii_lowercase();
        }
        return list;
    }
    for (name, _) in &mut list {
        name.make_ascii_lowercase();
    }
    list.sort_by(|a, b| a.0.cmp(&b.0));
    list.dedup_by(|next, previous| {
        if next.0 != previous.0 || next.0 == "set-cookie" {
            return false;
        }
        previous.1.push_str(", ");
        previous.1.push_str(&next.1);
        true
    });
    list
}

pub(super) fn op_request_method(_state: &mut OpState, method: String) -> Result<String, OpError> {
    if !super::mime::token(&method) {
        return Err(OpError::type_error("Method is not valid"));
    }
    let upper = method.to_ascii_uppercase();
    match upper.as_str() {
        "CONNECT" | "TRACE" | "TRACK" => Err(OpError::type_error("Method is forbidden")),
        "DELETE" | "GET" | "HEAD" | "OPTIONS" | "POST" | "PUT" => Ok(upper),
        _ => Ok(method),
    }
}
