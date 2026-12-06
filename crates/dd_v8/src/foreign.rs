//! Host imports used by both online compilation and the embedded kernel image.
use scriptw_ir::foreign::{
    ForeignDeclarationError, ForeignFunctionDeclaration, ForeignModuleDeclaration,
    ForeignModuleRegistry, ForeignResultType as ResultType, ForeignValueType,
};

use ForeignValueType::{Number, StringUtf16};

/// Direct op imports. The first parameter (the op ID) is implicit here.
/// The kernel and Rust register their adapters from these same shapes.
pub(crate) const DIRECT_OPS: &[(&str, &[ForeignValueType])] = &[
    ("call_sync_0", &[]),
    ("call_sync_u32", &[Number]),
    ("call_sync_u32_2", &[Number, Number]),
    ("call_sync_text", &[StringUtf16]),
    ("call_sync_str2", &[StringUtf16, StringUtf16]),
    ("call_sync_u32_str", &[Number, StringUtf16]),
    ("call_sync_u32_str_str", &[Number, StringUtf16, StringUtf16]),
    ("call_sync_u32_4", &[Number, Number, Number, Number]),
    (
        "call_sync_str3_u32_2",
        &[StringUtf16, StringUtf16, StringUtf16, Number, Number],
    ),
    (
        "call_sync_u32_6_str",
        &[Number, Number, Number, Number, Number, Number, StringUtf16],
    ),
    ("start_async_u32", &[Number]),
    ("start_async_u32_2", &[Number, Number]),
    ("start_async_str2", &[StringUtf16, StringUtf16]),
    ("start_async_u32_str2", &[Number, StringUtf16, StringUtf16]),
    ("start_async_str3", &[StringUtf16, StringUtf16, StringUtf16]),
    ("start_async_str2_u32", &[StringUtf16, StringUtf16, Number]),
    (
        "start_async_str3_u32",
        &[StringUtf16, StringUtf16, StringUtf16, Number],
    ),
    (
        "start_async_u32_2_str2_u32",
        &[Number, Number, StringUtf16, StringUtf16, Number],
    ),
    (
        "start_async_str3_u32_2",
        &[StringUtf16, StringUtf16, StringUtf16, Number, Number],
    ),
    (
        "start_async_str3_u32_4",
        &[
            StringUtf16,
            StringUtf16,
            StringUtf16,
            Number,
            Number,
            Number,
            Number,
        ],
    ),
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FastResultType {
    Number,
    Bool,
    NumberPair,
    Text,
}

impl FastResultType {
    pub(crate) fn abi(self) -> ResultType {
        match self {
            Self::Number | Self::Bool => ResultType::Number,
            Self::NumberPair => ResultType::NumberPair,
            Self::Text => ResultType::StringUtf16,
        }
    }
}

/// Borrowed sync imports. The op ID precedes the arguments in each shape.
pub(crate) const FAST_OPS: &[(&str, &[ForeignValueType], FastResultType)] = &[
    ("call_sync_fast_0", &[], FastResultType::NumberPair),
    (
        "call_sync_fast_str2",
        &[StringUtf16, StringUtf16],
        FastResultType::Text,
    ),
    (
        "call_sync_fast_u32_str2",
        &[Number, StringUtf16, StringUtf16],
        FastResultType::Number,
    ),
    (
        "call_sync_fast_u32_str",
        &[Number, StringUtf16],
        FastResultType::Text,
    ),
    ("call_sync_fast_u32", &[Number], FastResultType::Number),
    (
        "call_sync_fast_str3_u32_2",
        &[StringUtf16, StringUtf16, StringUtf16, Number, Number],
        FastResultType::Number,
    ),
    (
        "call_sync_fast_u32_5",
        &[Number, Number, Number, Number, Number],
        FastResultType::Bool,
    ),
    ("call_sync_fast_str", &[StringUtf16], FastResultType::Number),
    ("call_sync_fast_0_text", &[], FastResultType::Text),
];

pub(crate) fn registry() -> Result<ForeignModuleRegistry, ForeignDeclarationError> {
    use ForeignValueType::Bytes;

    let signatures: &[(&str, &[ForeignValueType], ResultType)] = &[
        ("call_sync", &[Number, Bytes], ResultType::Bytes),
        ("start_async", &[Number, Bytes], ResultType::Bytes),
        (
            "call_sync_str",
            &[Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str",
            &[Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "call_sync_resp_inline",
            &[
                Number,
                Number,
                Number,
                Number,
                Number,
                StringUtf16,
                StringUtf16,
                Number,
            ],
            ResultType::NumberPair,
        ),
        (
            "call_sync_resp_inline_done",
            &[
                Number,
                Number,
                Number,
                Number,
                Number,
                StringUtf16,
                StringUtf16,
            ],
            ResultType::Number,
        ),
        (
            "call_sync_resp_inline_bytes",
            &[
                Number,
                Number,
                Number,
                Number,
                Number,
                StringUtf16,
                Bytes,
                Number,
            ],
            ResultType::NumberPair,
        ),
        (
            "call_sync_resp_inline_known_text",
            &[
                Number,
                Number,
                Number,
                Number,
                Number,
                Number,
                StringUtf16,
                Number,
            ],
            ResultType::NumberPair,
        ),
        (
            "call_sync_resp_inline_known_text_done",
            &[Number, Number, Number, Number, Number, Number, StringUtf16],
            ResultType::Number,
        ),
        ("utf8_encode", &[StringUtf16], ResultType::Bytes),
        (
            "utf8_encode_into",
            &[StringUtf16, Number],
            ResultType::Bytes,
        ),
        ("utf8_decode", &[Bytes, Number], ResultType::StringUtf16),
        (
            "load_module",
            &[StringUtf16, StringUtf16, StringUtf16],
            ResultType::Bytes,
        ),
        ("wasm_op", &[Number, Bytes], ResultType::Bytes),
        ("wasm_shared_buffer", &[Number], ResultType::SharedBuffer),
        ("wasm_memory_buffer", &[Number], ResultType::MemoryBuffer),
        ("inspector_op", &[Number, Bytes], ResultType::Bytes),
    ];
    let mut functions = Vec::with_capacity(signatures.len());
    for &(name, params, result) in signatures {
        functions.push(ForeignFunctionDeclaration::new(
            name,
            "dd",
            name,
            params.to_vec(),
            result,
        )?);
    }
    for &(name, args) in DIRECT_OPS {
        let params = std::iter::once(Number)
            .chain(args.iter().copied())
            .collect();
        functions.push(ForeignFunctionDeclaration::new(
            name,
            "dd",
            name,
            params,
            ResultType::StringUtf16,
        )?);
    }
    for &(name, args, result) in FAST_OPS {
        let params = std::iter::once(Number)
            .chain(args.iter().copied())
            .collect();
        functions.push(ForeignFunctionDeclaration::new(
            name,
            "dd",
            name,
            params,
            result.abi(),
        )?);
    }
    ForeignModuleRegistry::new(vec![ForeignModuleDeclaration::new("dd:host", functions)?])
}
