//! Host imports used by both online compilation and the embedded kernel image.
use scriptw_ir::foreign::{
    ForeignDeclarationError, ForeignFunctionDeclaration, ForeignModuleDeclaration,
    ForeignModuleRegistry, ForeignResultType as ResultType, ForeignValueType,
};

pub(crate) fn registry() -> Result<ForeignModuleRegistry, ForeignDeclarationError> {
    use ForeignValueType::{Bytes, Number, StringUtf16};

    let signatures: &[(&str, &[ForeignValueType], ResultType)] = &[
        ("call_sync", &[Number, Bytes], ResultType::Bytes),
        ("start_async", &[Number, Bytes], ResultType::Bytes),
        (
            "call_sync_str",
            &[Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "call_sync_text",
            &[Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str",
            &[Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        ("call_sync_0", &[Number], ResultType::StringUtf16),
        ("call_sync_u32", &[Number, Number], ResultType::StringUtf16),
        (
            "call_sync_u32_str",
            &[Number, Number, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "call_sync_u32_str_str",
            &[Number, Number, StringUtf16, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "call_sync_u32_4",
            &[Number, Number, Number, Number, Number],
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
            ResultType::StringUtf16,
        ),
        (
            "start_async_u32",
            &[Number, Number],
            ResultType::StringUtf16,
        ),
        (
            "start_async_u32_2",
            &[Number, Number, Number],
            ResultType::StringUtf16,
        ),
        (
            "start_async_u32_str2",
            &[Number, Number, StringUtf16, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str2",
            &[Number, StringUtf16, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str2_u32",
            &[Number, StringUtf16, StringUtf16, Number],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str3",
            &[Number, StringUtf16, StringUtf16, StringUtf16],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str3_u32",
            &[Number, StringUtf16, StringUtf16, StringUtf16, Number],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str3_u32_2",
            &[
                Number,
                StringUtf16,
                StringUtf16,
                StringUtf16,
                Number,
                Number,
            ],
            ResultType::StringUtf16,
        ),
        (
            "start_async_str3_u32_4",
            &[
                Number,
                StringUtf16,
                StringUtf16,
                StringUtf16,
                Number,
                Number,
                Number,
                Number,
            ],
            ResultType::StringUtf16,
        ),
        (
            "start_async_u32_2_str2_u32",
            &[Number, Number, Number, StringUtf16, StringUtf16, Number],
            ResultType::StringUtf16,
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
    ForeignModuleRegistry::new(vec![ForeignModuleDeclaration::new("dd:host", functions)?])
}
