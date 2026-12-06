//! Host functions callable from JavaScript.
//!
//! An op is a plain Rust function. Sync ops take `&mut OpState` (or
//! `Rc<RefCell<OpState>>`) first and async ops take `Rc<RefCell<OpState>>`
//! first; every other argument and the return value convert through serde
//! (see [`crate::serde_v8`]). A return of `()` is `undefined`, and an `Err`
//! (of any error convertible to [`OpError`]) throws (sync) or rejects (async).

use crate::serde_v8::{self, WireValue};
use crate::state::OpState;
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::any::TypeId;
use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;

pub(crate) type SyncOpFn =
    Box<dyn Fn(&Rc<RefCell<OpState>>, &[WireValue]) -> Result<WireValue, OpError>>;

pub(crate) type AsyncOpFn = Box<
    dyn Fn(
        &Rc<RefCell<OpState>>,
        &[WireValue],
    ) -> Result<Pin<Box<dyn Future<Output = Result<WireValue, OpError>>>>, OpError>,
>;

pub(crate) type RawBufferOpFn =
    Box<dyn Fn(&Rc<RefCell<OpState>>, &mut RawBuffer) -> Result<WireValue, OpError>>;

/// A JavaScript `ArrayBuffer` / `ArrayBufferView` argument passed to an [`op_raw!`]
/// handler, supporting both read-only inspection ([`crate::builtins::buffer_bytes`])
/// and in-place writes back into the exact view range
/// ([`crate::builtins::with_buffer_mut`], [`crate::builtins::write_u32s`]).
#[derive(Debug, Default)]
pub struct RawBuffer {
    bytes: Option<Vec<u8>>,
    dirty: bool,
}

impl RawBuffer {
    pub(crate) fn from_bytes(bytes: Option<Vec<u8>>) -> Self {
        Self {
            bytes,
            dirty: false,
        }
    }

    pub(crate) fn bytes(&self) -> Option<&[u8]> {
        self.bytes.as_deref()
    }

    pub(crate) fn bytes_mut(&mut self) -> Option<&mut [u8]> {
        if self.bytes.is_some() {
            self.dirty = true;
        }
        self.bytes.as_deref_mut()
    }

    pub(crate) fn take_writeback(self) -> Option<Vec<u8>> {
        if self.dirty { self.bytes } else { None }
    }
}

pub(crate) enum OpKind {
    Sync(SyncOpFn),
    Async(AsyncOpFn),
    /// Handled directly inside `kernel.mjs` (pure JS builtin or wrapped op).
    BuiltinJs,
    /// Raw buffer op taking a single `ArrayBuffer` / `ArrayBufferView` with
    /// optional in-place writeback into the exact view slice.
    RawBuffer(RawBufferOpFn),
}

/// Headers carried by an admitted inline HTTP response.
#[derive(Debug)]
pub enum InlineResponseHeaders {
    KnownContentType(&'static str),
    Custom(Vec<(String, String)>),
}

impl InlineResponseHeaders {
    pub fn into_vec(self) -> Vec<(String, String)> {
        match self {
            Self::KnownContentType(value) => vec![("content-type".to_owned(), value.to_owned())],
            Self::Custom(headers) => headers,
        }
    }
}

impl PartialEq for InlineResponseHeaders {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::KnownContentType(a), Self::KnownContentType(b)) => a == b,
            (Self::Custom(a), Self::Custom(b)) => a == b,
            (Self::KnownContentType(ct), Self::Custom(headers))
            | (Self::Custom(headers), Self::KnownContentType(ct)) => {
                matches!(headers.as_slice(), [(name, value)] if name == "content-type" && value == ct)
            }
        }
    }
}

impl Eq for InlineResponseHeaders {}

/// An admitted inline HTTP response with its body ready to transfer to the host.
pub struct InlineResponse {
    pub completion_handle: u32,
    pub request_context_handle: u32,
    pub memory_scope_handle: u32,
    pub status: u16,
    pub headers: InlineResponseHeaders,
    pub body: Vec<u8>,
    pub finish_wait_until: bool,
    pub done_only: bool,
}

type InlineResponseFn = fn(&mut OpState, InlineResponse) -> Option<(u64, f64)>;

/// Result of a borrowed sync handler. Returning `None` lets the caller use
/// the regular op with its normal argument decoding and error handling.
pub enum FastSyncValue {
    Text(Vec<u16>),
    Number(u32),
    F64(f64),
    NumberPair([f64; 2]),
    Bool(bool),
    Null,
    Undefined,
}

impl FastSyncValue {
    pub fn text(text: &str) -> Self {
        let units = if text.is_ascii() {
            text.bytes().map(u16::from).collect()
        } else {
            let mut units = Vec::with_capacity(text.len());
            units.extend(text.encode_utf16());
            units
        };
        Self::Text(units)
    }
}

type FastResult = Option<FastSyncValue>;

/// Borrowed sync signatures supported by the host ABI.
#[derive(Clone, Copy)]
pub enum FastSyncOp {
    NumberPair(fn(&mut OpState) -> FastResult),
    Str2(fn(&mut OpState, &str, &str) -> FastResult),
    U32Str2(fn(&mut OpState, u32, &str, &str) -> FastResult),
    U32Str(fn(&mut OpState, u32, &str) -> FastResult),
    U32(fn(&mut OpState, u32) -> FastResult),
    Str3U32x2(fn(&mut OpState, &str, &str, &str, u32, u32) -> FastResult),
    U32x5(fn(&mut OpState, u32, u32, u32, u32, u32) -> FastResult),
    Str(fn(&mut OpState, &str) -> FastResult),
    Text0(fn(&mut OpState) -> FastResult),
}

impl FastSyncOp {
    pub(crate) fn shape(self) -> usize {
        match self {
            Self::NumberPair(_) => 0,
            Self::Str2(_) => 1,
            Self::U32Str2(_) => 2,
            Self::U32Str(_) => 3,
            Self::U32(_) => 4,
            Self::Str3U32x2(_) => 5,
            Self::U32x5(_) => 6,
            Self::Str(_) => 7,
            Self::Text0(_) => 8,
        }
    }
}

pub struct OpDecl {
    pub(crate) name: &'static str,
    pub(crate) kind: OpKind,
    pub(crate) fast_sync: Option<FastSyncOp>,
    pub(crate) inline_response: Option<InlineResponseFn>,
    pub(crate) defer_byte_result: bool,
}

impl OpDecl {
    pub fn sync<Args>(name: &'static str, op: impl SyncOp<Args>) -> Self {
        Self {
            name,
            kind: OpKind::Sync(op.into_handler(name)),
            fast_sync: None,
            inline_response: None,
            defer_byte_result: false,
        }
    }

    pub fn async_op<Args>(name: &'static str, op: impl AsyncOp<Args>) -> Self {
        Self {
            name,
            kind: OpKind::Async(op.into_handler(name)),
            fast_sync: None,
            inline_response: None,
            defer_byte_result: false,
        }
    }

    /// Declares a handle-based byte read that settles directly into a guest buffer.
    pub fn async_byte_read<Fut>(
        name: &'static str,
        op: impl Fn(Rc<RefCell<OpState>>, u32) -> Fut + 'static,
    ) -> Self
    where
        Fut: Future<Output = Result<Option<Bytes>, OpError>> + 'static,
    {
        let handler = move |state: &Rc<RefCell<OpState>>, args: &[WireValue]| {
            let handle =
                u32::from_wire(get_arg(args, 0)).map_err(|error| arg_error(name, 0, error))?;
            let result = op(Rc::clone(state), handle);
            let future: Pin<Box<dyn Future<Output = Result<WireValue, OpError>>>> = Box::pin(
                async move { Ok(result.await?.map_or(WireValue::Null, WireValue::Bytes)) },
            );
            Ok(future)
        };
        Self {
            name,
            kind: OpKind::Async(Box::new(handler)),
            fast_sync: None,
            inline_response: None,
            defer_byte_result: true,
        }
    }

    /// Use an owned response handler when the argument shape allows direct transfer.
    pub fn with_inline_response(mut self, handler: InlineResponseFn) -> Self {
        self.inline_response = Some(handler);
        self
    }

    /// Declares an op whose implementation lives in the Scriptw JS host kernel.
    pub fn builtin_js(name: &'static str) -> Self {
        Self {
            name,
            kind: OpKind::BuiltinJs,
            fast_sync: None,
            inline_response: None,
            defer_byte_result: false,
        }
    }

    /// Declares a raw buffer op receiving `&mut RawBuffer` (supporting both byte
    /// reads and in-place writes bounded strictly to the view slice).
    pub fn raw_buffer<R, M>(
        name: &'static str,
        op: impl Fn(&mut OpState, &mut RawBuffer) -> R + 'static,
    ) -> Self
    where
        R: OpResult<M>,
        M: 'static,
    {
        Self {
            name,
            kind: OpKind::RawBuffer(Box::new(move |state, buf| {
                op(&mut state.borrow_mut(), buf).into_wire()
            })),
            fast_sync: None,
            inline_response: None,
            defer_byte_result: false,
        }
    }

    pub fn with_fast_sync(mut self, handler: FastSyncOp) -> Self {
        assert!(matches!(self.kind, OpKind::Sync(_)));
        self.fast_sync = Some(handler);
        self
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub(crate) fn is_async(&self) -> bool {
        matches!(self.kind, OpKind::Async(_))
    }

    pub(crate) fn is_builtin_js(&self) -> bool {
        matches!(self.kind, OpKind::BuiltinJs)
    }

    pub(crate) fn is_raw_buffer(&self) -> bool {
        matches!(self.kind, OpKind::RawBuffer(_))
    }
}

/// Declares a sync op named after the function.
#[macro_export]
macro_rules! op_sync {
    ($op:ident) => {
        $crate::OpDecl::sync(stringify!($op), $op)
    };
}

/// Declares an async op named after the function.
#[macro_export]
macro_rules! op_async {
    ($op:ident) => {
        $crate::OpDecl::async_op(stringify!($op), $op)
    };
}

/// Declares a raw buffer op named after the function.
#[macro_export]
macro_rules! op_raw {
    ($op:ident) => {
        $crate::OpDecl::raw_buffer(stringify!($op), $op)
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpErrorClass {
    Error,
    TypeError,
    RangeError,
    /// A class JavaScript registered a builder for with
    /// `op_register_error_builder` (e.g. `DOMExceptionOperationError`).
    Custom(&'static str),
}

/// An error an op throws into JavaScript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpError {
    class: OpErrorClass,
    message: String,
}

impl OpError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            class: OpErrorClass::Error,
            message: message.into(),
        }
    }

    pub fn type_error(message: impl Into<String>) -> Self {
        Self {
            class: OpErrorClass::TypeError,
            message: message.into(),
        }
    }

    pub fn range_error(message: impl Into<String>) -> Self {
        Self {
            class: OpErrorClass::RangeError,
            message: message.into(),
        }
    }

    pub fn custom(class: &'static str, message: impl Into<String>) -> Self {
        Self {
            class: OpErrorClass::Custom(class),
            message: message.into(),
        }
    }

    pub fn class(&self) -> OpErrorClass {
        self.class
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for OpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for OpError {}

impl From<String> for OpError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<&str> for OpError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

impl From<serde_v8::Error> for OpError {
    fn from(error: serde_v8::Error) -> Self {
        Self::type_error(error.to_string())
    }
}

/// An op argument deserialized from JS wire data.
pub trait FromV8: Sized {
    fn from_wire(value: &WireValue) -> Result<Self, OpError>;
}

impl<T: DeserializeOwned> FromV8 for T {
    fn from_wire(value: &WireValue) -> Result<Self, OpError> {
        Ok(serde_v8::from_wire(value)?)
    }
}

/// An op's return value. `Marker` tells plain values from `Result`s.
pub trait OpResult<Marker>: 'static {
    fn into_wire(self) -> Result<WireValue, OpError>;
}

#[doc(hidden)]
pub struct Value;

#[doc(hidden)]
pub struct Fallible;

impl<T: Serialize + 'static> OpResult<Value> for T {
    fn into_wire(self) -> Result<WireValue, OpError> {
        if TypeId::of::<T>() == TypeId::of::<()>() {
            return Ok(WireValue::Undefined);
        }
        Ok(serde_v8::to_wire(&self)?)
    }
}

impl<T: Serialize + 'static, E: Into<OpError> + 'static> OpResult<Fallible> for Result<T, E> {
    fn into_wire(self) -> Result<WireValue, OpError> {
        OpResult::<Value>::into_wire(self.map_err(Into::into)?)
    }
}

/// Bytes copied out of an `ArrayBuffer` or view passed to an op.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JsBuffer(Vec<u8>);

impl From<Vec<u8>> for JsBuffer {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl JsBuffer {
    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }
}

impl std::ops::Deref for JsBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl AsRef<[u8]> for JsBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl<'de> serde::Deserialize<'de> for JsBuffer {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;

        impl<'de> serde::de::Visitor<'de> for BytesVisitor {
            type Value = JsBuffer;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an ArrayBuffer or ArrayBufferView")
            }

            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> Result<JsBuffer, E> {
                Ok(JsBuffer(bytes))
            }

            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<JsBuffer, E> {
                Ok(JsBuffer(bytes.to_vec()))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<JsBuffer, A::Error> {
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1 << 20));
                while let Some(byte) = seq.next_element::<u8>()? {
                    bytes.push(byte);
                }
                Ok(JsBuffer(bytes))
            }
        }

        deserializer.deserialize_byte_buf(BytesVisitor)
    }
}

fn arg_error(op: &str, index: usize, error: OpError) -> OpError {
    OpError::type_error(format!("{op}: argument {}: {}", index + 1, error.message))
}

fn get_arg(args: &[WireValue], index: usize) -> &WireValue {
    args.get(index).unwrap_or(&WireValue::Undefined)
}

/// Marks sync ops that take `&mut OpState`.
#[doc(hidden)]
pub struct ExclusiveState;

/// Marks sync ops that take the shared `Rc<RefCell<OpState>>`.
#[doc(hidden)]
pub struct SharedState;

pub trait SyncOp<Args>: 'static {
    fn into_handler(self, name: &'static str) -> SyncOpFn;
}

pub trait AsyncOp<Args>: 'static {
    fn into_handler(self, name: &'static str) -> AsyncOpFn;
}

macro_rules! impl_ops {
    ($($arg:ident),*) => {
        impl<F, R, M, $($arg,)*> SyncOp<(ExclusiveState, M, R, $($arg,)*)> for F
        where
            F: Fn(&mut OpState, $($arg),*) -> R + 'static,
            R: OpResult<M>,
            M: 'static,
            $($arg: FromV8,)*
        {
            #[allow(non_snake_case, unused_mut, unused_variables, unused_assignments)]
            fn into_handler(self, name: &'static str) -> SyncOpFn {
                let _marker = PhantomData::<M>;
                Box::new(move |op_state, args| {
                    let mut index = 0usize;
                    $(
                        let $arg = <$arg as FromV8>::from_wire(get_arg(args, index))
                            .map_err(|e| arg_error(name, index, e))?;
                        index += 1;
                    )*
                    let result = (self)(&mut op_state.borrow_mut(), $($arg),*);
                    result.into_wire()
                })
            }
        }

        impl<F, R, M, $($arg,)*> SyncOp<(SharedState, M, R, $($arg,)*)> for F
        where
            F: Fn(Rc<RefCell<OpState>>, $($arg),*) -> R + 'static,
            R: OpResult<M>,
            M: 'static,
            $($arg: FromV8,)*
        {
            #[allow(non_snake_case, unused_mut, unused_variables, unused_assignments)]
            fn into_handler(self, name: &'static str) -> SyncOpFn {
                let _marker = PhantomData::<M>;
                Box::new(move |op_state, args| {
                    let mut index = 0usize;
                    $(
                        let $arg = <$arg as FromV8>::from_wire(get_arg(args, index))
                            .map_err(|e| arg_error(name, index, e))?;
                        index += 1;
                    )*
                    let result = (self)(Rc::clone(op_state), $($arg),*);
                    result.into_wire()
                })
            }
        }

        impl<F, Fut, R, M, $($arg,)*> AsyncOp<(Fut, M, R, $($arg,)*)> for F
        where
            F: Fn(Rc<RefCell<OpState>>, $($arg),*) -> Fut + 'static,
            Fut: Future<Output = R> + 'static,
            R: OpResult<M>,
            M: 'static,
            $($arg: FromV8,)*
        {
            #[allow(non_snake_case, unused_mut, unused_variables, unused_assignments)]
            fn into_handler(self, name: &'static str) -> AsyncOpFn {
                let _marker = PhantomData::<M>;
                Box::new(move |op_state, args| {
                    let mut index = 0usize;
                    $(
                        let $arg = <$arg as FromV8>::from_wire(get_arg(args, index))
                            .map_err(|e| arg_error(name, index, e))?;
                        index += 1;
                    )*
                    let fut = (self)(Rc::clone(op_state), $($arg),*);
                    Ok(Box::pin(async move { fut.await.into_wire() }))
                })
            }
        }
    };
}

impl_ops!();
impl_ops!(A1);
impl_ops!(A1, A2);
impl_ops!(A1, A2, A3);
impl_ops!(A1, A2, A3, A4);
impl_ops!(A1, A2, A3, A4, A5);
impl_ops!(A1, A2, A3, A4, A5, A6);
impl_ops!(A1, A2, A3, A4, A5, A6, A7);
impl_ops!(A1, A2, A3, A4, A5, A6, A7, A8);
impl_ops!(A1, A2, A3, A4, A5, A6, A7, A8, A9);
impl_ops!(A1, A2, A3, A4, A5, A6, A7, A8, A9, A10);
