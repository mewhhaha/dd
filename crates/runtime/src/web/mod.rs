//! Worker Web API bindings and their native operations.

use dd_v8::{FastSyncOp, OpDecl, op_sync};

mod blob;
mod crypto;
mod encoding;
mod headers;
mod mime;
mod multipart;
mod streams;
mod url_parse;
mod urlpattern;

macro_rules! ext_scripts {
    ($($path:literal),* $(,)?) => {
        /// The web layer's scripts, precompiled into the AOT snapshot bundle
        /// and loaded on first use by `core.loadExtScript(specifier)`.
        pub(crate) const EXT_SCRIPTS: &[(&str, &str)] =
            &[$((concat!("ext:", $path), include_str!(concat!("../../js/", $path)))),*];
    };
}

include!("scripts.rs");

pub(crate) fn ops() -> Vec<OpDecl> {
    vec![
        OpDecl::builtin_js("op_load_ext_script"),
        op_sync!(op_url_record).with_fast_sync(FastSyncOp::Str(url_parse_fast)),
        op_sync!(op_request_url),
        op_sync!(op_request_method),
        op_sync!(op_url_parse_search_params),
        op_sync!(op_url_stringify_search_params),
        op_sync!(op_urlpattern_parse),
        op_sync!(op_urlpattern_process_match_input),
        op_sync!(op_encoding_normalize_label),
        OpDecl::builtin_js("op_encoding_decode_utf8"),
        op_sync!(op_encoding_decode_single),
        op_sync!(op_encoding_new_decoder),
        op_sync!(op_encoding_decode),
        op_sync!(op_encoding_drop_decoder),
        OpDecl::builtin_js("op_encoding_encode_into"),
        op_sync!(op_base64_atob),
        op_sync!(op_base64_btoa),
        op_sync!(op_blob_create_part),
        op_sync!(op_blob_read_range),
        op_sync!(op_blob_remove_part),
        op_sync!(op_blob_compose),
        op_sync!(op_blob_take_http_body),
        op_sync!(op_blob_slice),
        op_sync!(op_blob_create_object_url),
        op_sync!(op_blob_resolve_object_url),
        op_sync!(op_blob_revoke_object_url),
        op_sync!(op_blob_read_reference),
        op_sync!(op_blob_byte_range),
        op_sync!(op_body_mime),
        op_sync!(op_multipart_parse),
        op_sync!(op_multipart_encode),
        op_sync!(op_normalize_headers),
        op_sync!(op_sorted_headers),
        op_sync!(op_stream_buffer_push),
        op_sync!(op_stream_buffer_read),
        op_sync!(op_stream_buffer_drop),
    ]
    .into_iter()
    .chain(crypto::ops())
    .collect()
}

use blob::object_url::*;
use blob::*;
pub(crate) use blob::{BlobStore, get_blob};
pub(crate) use crypto::CryptoKeys;
pub(crate) use encoding::Decoders;
use encoding::*;
pub(crate) use headers::{normalize_headers, sorted_headers};
use headers::{op_normalize_headers, op_request_method, op_sorted_headers};
use mime::*;
use multipart::*;
pub(crate) use streams::StreamBuffers;
use streams::*;
pub(crate) use url_parse::scan_canonical_http_url_fast;
use url_parse::*;
use urlpattern::*;
