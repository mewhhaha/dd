//! ES modules: AST-based parsing (`boa_parser` / `boa_ast`), dependency graph
//! loading through [`ModuleLoader`], import attributes (`json`, `text`, `bytes`),
//! `import.meta`, live getter-backed exports, and dynamic `import()`.

use crate::error::Error;
#[cfg(feature = "js-compiler")]
use crate::inspector::InspectorCore;
#[cfg(feature = "js-compiler")]
use crate::instrument;
use crate::serde_v8::WireValue;
#[cfg(feature = "js-compiler")]
use boa_ast::declaration::{ExportDeclaration, ImportKind, ModuleRequest, ReExportKind};
#[cfg(feature = "js-compiler")]
use boa_ast::operations::bound_names;
#[cfg(feature = "js-compiler")]
use boa_ast::scope::Scope;
#[cfg(feature = "js-compiler")]
use boa_ast::{ModuleItem, ModuleItemSourceSyntax};
#[cfg(feature = "js-compiler")]
use boa_interner::Interner;
#[cfg(feature = "js-compiler")]
use boa_parser::{Parser, Source};
use std::collections::HashMap;
#[cfg(feature = "js-compiler")]
use std::collections::VecDeque;
use std::fmt;
#[cfg(feature = "js-compiler")]
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
#[cfg(feature = "js-compiler")]
use std::sync::{LazyLock, Mutex};

#[cfg(feature = "js-compiler")]
mod worker_projection;

pub type ModuleId = usize;

/// What a module evaluates to, chosen by the import's `type` attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ModuleType {
    JavaScript,
    /// `with { type: "json" }`: the parsed JSON as the default export.
    Json,
    /// `with { type: "text" }`: the source as a string default export.
    Text,
    /// `with { type: "bytes" }`: the source as a `Uint8Array` default export.
    Bytes,
}

impl ModuleType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::JavaScript => "javascript",
            Self::Json => "json",
            Self::Text => "text",
            Self::Bytes => "bytes",
        }
    }

    pub(crate) fn from_attr(attr: &str) -> Result<Self, String> {
        match attr {
            "" | "javascript" => Ok(Self::JavaScript),
            "json" => Ok(Self::Json),
            "text" => Ok(Self::Text),
            "bytes" => Ok(Self::Bytes),
            other => Err(format!("unsupported module type \"{other}\"")),
        }
    }

    pub(crate) fn kind_code(self) -> i32 {
        match self {
            Self::JavaScript => 0,
            Self::Json => 1,
            Self::Text => 2,
            Self::Bytes => 3,
        }
    }

    pub(crate) fn from_kind_code(code: u8) -> Result<Self, Error> {
        match code {
            0 => Ok(Self::JavaScript),
            1 => Ok(Self::Json),
            2 => Ok(Self::Text),
            3 => Ok(Self::Bytes),
            other => Err(Error::new(format!("invalid module kind code {other}"))),
        }
    }
}

impl fmt::Display for ModuleType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub enum ModuleCode {
    String(String),
    Bytes(Arc<[u8]>),
}

pub struct ModuleSource {
    pub module_type: ModuleType,
    pub code: ModuleCode,
}

impl ModuleSource {
    pub fn new(module_type: ModuleType, code: ModuleCode) -> Self {
        Self { module_type, code }
    }
}

pub trait ModuleLoader {
    /// Resolves `specifier`, imported by the module named `referrer`, to the
    /// name of the module it refers to.
    fn resolve(&self, specifier: &str, referrer: &str) -> Result<String, String>;

    /// Loads the module named `name` for an import that requested
    /// `requested_type`.
    fn load(&self, name: &str, requested_type: ModuleType) -> Result<ModuleSource, String>;
}

/// A loader for runtimes that load no modules.
pub struct NoModules;

impl ModuleLoader for NoModules {
    fn resolve(&self, specifier: &str, _referrer: &str) -> Result<String, String> {
        Err(format!("module loading is not supported: {specifier}"))
    }

    fn load(&self, name: &str, _requested_type: ModuleType) -> Result<ModuleSource, String> {
        Err(format!("module loading is not supported: {name}"))
    }
}

#[derive(Clone, PartialEq)]
pub(crate) enum CompiledPayload {
    String(Arc<str>),
    Bytes(Vec<u8>),
}

#[derive(Clone)]
pub(crate) struct ModuleRecord {
    pub(crate) id: ModuleId,
    pub(crate) name: String,
    pub(crate) module_type: ModuleType,
    pub(crate) is_main: bool,
    pub(crate) payload: CompiledPayload,
    // Installation-only evidence. The guest binds it to a weak callable key.
    pub(crate) fetch_projection_source: Option<Arc<str>>,
    pub(crate) dep_ids: Vec<ModuleId>,
    pub(crate) registered_in_js: bool,
}

impl ModuleRecord {
    pub(crate) fn deps_json(&self) -> String {
        let mut s = String::from("[");
        for (i, id) in self.dep_ids.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&id.to_string());
        }
        s.push(']');
        s
    }

    pub(crate) fn to_wire(&self) -> WireValue {
        let payload = match &self.payload {
            CompiledPayload::String(s) => WireValue::String(s.to_string()),
            CompiledPayload::Bytes(b) => WireValue::Bytes(bytes::Bytes::copy_from_slice(b)),
        };
        WireValue::Object(vec![
            ("id".to_string(), WireValue::I32(self.id as i32)),
            ("name".to_string(), WireValue::String(self.name.clone())),
            (
                "kind".to_string(),
                WireValue::I32(self.module_type.kind_code()),
            ),
            ("isMain".to_string(), WireValue::Bool(self.is_main)),
            ("payload".to_string(), payload),
            ("depsJson".to_string(), WireValue::String(self.deps_json())),
        ])
    }
}

#[derive(Clone, Default)]
pub(crate) struct ModuleMap {
    pub(crate) modules: Vec<ModuleRecord>,
    pub(crate) ids: HashMap<(String, ModuleType), ModuleId>,
    pub(crate) main: Option<ModuleId>,
}

impl ModuleMap {
    pub(crate) fn is_empty(&self) -> bool {
        self.modules.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn unregistered_graph(&self, root: ModuleId) -> Vec<ModuleId> {
        let mut pending = vec![root];
        let mut seen = vec![false; self.modules.len()];
        let mut unregistered = Vec::new();
        while let Some(id) = pending.pop() {
            let record = &self.modules[id];
            if record.registered_in_js || std::mem::replace(&mut seen[id], true) {
                continue;
            }
            unregistered.push(id);
            pending.extend(record.dep_ids.iter().rev().copied());
        }
        unregistered
    }

    pub(crate) fn encode_bytes(&self, out: &mut Vec<u8>) {
        match self.main {
            None => out.push(0),
            Some(id) => {
                out.push(1);
                out.extend_from_slice(&(id as u32).to_le_bytes());
            }
        }
        out.extend_from_slice(&(self.modules.len() as u32).to_le_bytes());
        for rec in &self.modules {
            out.extend_from_slice(&(rec.id as u32).to_le_bytes());
            let nb = rec.name.as_bytes();
            out.extend_from_slice(&(nb.len() as u32).to_le_bytes());
            out.extend_from_slice(nb);
            out.push(rec.module_type.kind_code() as u8);
            out.push(u8::from(rec.is_main));
            out.push(u8::from(rec.registered_in_js));
            match &rec.payload {
                CompiledPayload::String(s) => {
                    out.push(0);
                    let sb = s.as_bytes();
                    out.extend_from_slice(&(sb.len() as u32).to_le_bytes());
                    out.extend_from_slice(sb);
                }
                CompiledPayload::Bytes(b) => {
                    out.push(1);
                    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    out.extend_from_slice(b);
                }
            }
            out.extend_from_slice(&(rec.dep_ids.len() as u32).to_le_bytes());
            for &dep in &rec.dep_ids {
                out.extend_from_slice(&(dep as u32).to_le_bytes());
            }
        }
    }

    pub(crate) fn decode_bytes(buf: &[u8], pos: &mut usize) -> Result<Self, Error> {
        fn read_exact<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], Error> {
            let end = pos
                .checked_add(n)
                .ok_or_else(|| Error::new("hibernated ModuleMap read overflow"))?;
            if end > buf.len() {
                return Err(Error::new("hibernated ModuleMap unexpected EOF"));
            }
            let slice = &buf[*pos..end];
            *pos = end;
            Ok(slice)
        }
        fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32, Error> {
            Ok(u32::from_le_bytes(
                read_exact(buf, pos, 4)?.try_into().unwrap(),
            ))
        }
        fn read_str<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a str, Error> {
            let len = read_u32(buf, pos)? as usize;
            let raw = read_exact(buf, pos, len)?;
            std::str::from_utf8(raw)
                .map_err(|_| Error::new("hibernated ModuleMap contains invalid UTF-8"))
        }

        let main = match read_exact(buf, pos, 1)?[0] {
            0 => None,
            1 => Some(read_u32(buf, pos)? as ModuleId),
            other => {
                return Err(Error::new(format!(
                    "hibernated ModuleMap invalid main tag {other}"
                )));
            }
        };
        let count = read_u32(buf, pos)? as usize;
        if count.saturating_mul(16) > buf.len().saturating_sub(*pos) {
            return Err(Error::new(
                "hibernated ModuleMap count exceeds remaining bytes",
            ));
        }
        let mut modules = Vec::with_capacity(count);
        let mut ids = HashMap::with_capacity(count);
        for expected_id in 0..count {
            let id = read_u32(buf, pos)? as ModuleId;
            if id != expected_id {
                return Err(Error::new(format!(
                    "hibernated ModuleMap id mismatch: expected {expected_id}, got {id}"
                )));
            }
            let name = read_str(buf, pos)?.to_owned();
            let module_type = ModuleType::from_kind_code(read_exact(buf, pos, 1)?[0])?;
            let is_main = match read_exact(buf, pos, 1)?[0] {
                0 => false,
                1 => true,
                other => {
                    return Err(Error::new(format!(
                        "hibernated ModuleMap invalid is_main flag {other}"
                    )));
                }
            };
            let registered_in_js = match read_exact(buf, pos, 1)?[0] {
                0 => false,
                1 => true,
                other => {
                    return Err(Error::new(format!(
                        "hibernated ModuleMap invalid registered_in_js flag {other}"
                    )));
                }
            };
            let payload = match read_exact(buf, pos, 1)?[0] {
                0 => CompiledPayload::String(read_str(buf, pos)?.into()),
                1 => {
                    let len = read_u32(buf, pos)? as usize;
                    CompiledPayload::Bytes(read_exact(buf, pos, len)?.to_vec())
                }
                other => {
                    return Err(Error::new(format!(
                        "hibernated ModuleMap invalid payload tag {other}"
                    )));
                }
            };
            let dep_count = read_u32(buf, pos)? as usize;
            if dep_count.saturating_mul(4) > buf.len().saturating_sub(*pos) {
                return Err(Error::new(
                    "hibernated ModuleMap dep_ids count exceeds remaining bytes",
                ));
            }
            let mut dep_ids = Vec::with_capacity(dep_count);
            for _ in 0..dep_count {
                let dep = read_u32(buf, pos)? as ModuleId;
                if dep >= count {
                    return Err(Error::new(format!(
                        "hibernated ModuleMap dep id {dep} out of range ({count})"
                    )));
                }
                dep_ids.push(dep);
            }
            ids.insert((name.clone(), module_type), id);
            modules.push(ModuleRecord {
                id,
                name,
                module_type,
                is_main,
                payload,
                fetch_projection_source: None,
                dep_ids,
                registered_in_js,
            });
        }
        if let Some(m) = main
            && m >= count
        {
            return Err(Error::new(format!(
                "hibernated ModuleMap main id {m} out of range ({count})"
            )));
        }
        Ok(Self { modules, ids, main })
    }
}

#[cfg(feature = "js-compiler")]
pub(crate) struct ParsedJsModule {
    pub(crate) requests: Vec<(String, ModuleType)>,
    transformed_body: Arc<str>,
    pub(crate) fetch_projection_source: Option<Arc<str>>,
}

#[cfg(feature = "js-compiler")]
const MAX_TRANSFORM_ENTRIES: usize = 128;
#[cfg(feature = "js-compiler")]
const MAX_TRANSFORM_CACHE_BYTES: usize = 16 * 1024 * 1024;
#[cfg(feature = "js-compiler")]
const MAX_TRANSFORM_ENTRY_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_FETCH_PROJECTION_SOURCE_BYTES: usize = 8 * 1024;

#[cfg(feature = "js-compiler")]
struct CachedTransform {
    name: Box<str>,
    source: Box<str>,
    parsed: Arc<ParsedJsModule>,
    bytes: usize,
}

#[cfg(feature = "js-compiler")]
#[derive(Default)]
struct TransformCache {
    entries: HashMap<u64, CachedTransform>,
    insertion_order: VecDeque<u64>,
    bytes: usize,
}

#[cfg(feature = "js-compiler")]
static TRANSFORM_KEYS: LazyLock<RandomState> = LazyLock::new(RandomState::new);
#[cfg(feature = "js-compiler")]
static TRANSFORMS: LazyLock<Mutex<TransformCache>> = LazyLock::new(Mutex::default);

/// Reuse immutable factory source and unresolved imports across Stores. Each
/// Store still resolves dependencies with its own loader and evaluates the
/// module independently. Inspector transforms register Store-local scripts.
#[cfg(feature = "js-compiler")]
fn cached_js_transform(
    name: &str,
    source: &str,
    inspector: Option<&InspectorCore>,
) -> Result<Arc<ParsedJsModule>, Error> {
    if inspector.is_some() || name.len().saturating_add(source.len()) > MAX_TRANSFORM_ENTRY_BYTES {
        return transform_js_module(name, source, inspector).map(Arc::new);
    }
    let key = TRANSFORM_KEYS.hash_one((name, source));
    if let Some(entry) = TRANSFORMS
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .entries
        .get(&key)
        .filter(|entry| entry.name.as_ref() == name && entry.source.as_ref() == source)
    {
        return Ok(Arc::clone(&entry.parsed));
    }

    // Parsing may run concurrently for unrelated sources, outside the cache lock.
    let parsed = Arc::new(transform_js_module(name, source, None)?);
    let bytes = parsed.requests.iter().fold(
        name.len()
            .saturating_add(source.len())
            .saturating_add(parsed.transformed_body.len())
            .saturating_add(
                parsed
                    .fetch_projection_source
                    .as_deref()
                    .map_or(0, str::len),
            )
            .saturating_add(size_of::<CachedTransform>())
            .saturating_add(
                parsed
                    .requests
                    .capacity()
                    .saturating_mul(size_of::<(String, ModuleType)>()),
            ),
        |bytes, (specifier, _)| bytes.saturating_add(specifier.capacity()),
    );
    if bytes <= MAX_TRANSFORM_ENTRY_BYTES {
        let mut cache = TRANSFORMS.lock().unwrap_or_else(|err| err.into_inner());
        // A hash collision never substitutes a different module's transform.
        if !cache.entries.contains_key(&key) {
            while cache.entries.len() >= MAX_TRANSFORM_ENTRIES
                || cache.bytes + bytes > MAX_TRANSFORM_CACHE_BYTES
            {
                let oldest = cache
                    .insertion_order
                    .pop_front()
                    .expect("cache has entries");
                cache.bytes -= cache
                    .entries
                    .remove(&oldest)
                    .expect("cache has oldest entry")
                    .bytes;
            }
            cache.entries.insert(
                key,
                CachedTransform {
                    name: name.into(),
                    source: source.into(),
                    parsed: Arc::clone(&parsed),
                    bytes,
                },
            );
            cache.insertion_order.push_back(key);
            cache.bytes += bytes;
        }
    }
    Ok(parsed)
}

#[cfg(feature = "js-compiler")]
fn code_utf8<'a>(name: &str, code: &'a ModuleCode) -> Result<&'a str, Error> {
    match code {
        ModuleCode::String(s) => Ok(s),
        ModuleCode::Bytes(bytes) => std::str::from_utf8(bytes)
            .map_err(|_| Error::new(format!("module is not valid UTF-8: {name}"))),
    }
}

#[cfg(feature = "js-compiler")]
fn extract_request_type(
    req: &ModuleRequest,
    interner: &Interner,
    referrer: &str,
) -> Result<ModuleType, Error> {
    for attr in req.attributes() {
        let key = interner.resolve_expect(attr.key()).to_string();
        if key == "type" {
            let val = interner.resolve_expect(attr.value()).to_string();
            return ModuleType::from_attr(&val)
                .map_err(|e| Error::new(format!("{e} imported by {referrer}")));
        }
    }
    Ok(ModuleType::JavaScript)
}

#[cfg(feature = "js-compiler")]
fn js_str_lit(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Parses an ES module with `boa_parser` and transforms it into a strict async
/// module factory body accepting `(__dd_imp, __dd_exp, __dd_exp_star, __dd_meta, __dd_dyn_import)`.
#[cfg(feature = "js-compiler")]
fn transform_js_module(
    name: &str,
    source: &str,
    inspector: Option<&InspectorCore>,
) -> Result<ParsedJsModule, Error> {
    let mut interner = Interner::new();
    let scope = Scope::new_global();
    let mut parser = Parser::new(Source::from_bytes(source));
    let module = parser
        .parse_module(&scope, &mut interner)
        .map_err(|err| Error::new(format!("Uncaught SyntaxError: {err}")))?;

    // Map UTF-16 code unit index -> UTF-8 byte offset in `source`.
    let mut u16_to_byte = Vec::with_capacity(source.encode_utf16().count() + 1);
    for (byte_idx, ch) in source.char_indices() {
        let n = ch.len_utf16();
        for _ in 0..n {
            u16_to_byte.push(byte_idx);
        }
    }
    u16_to_byte.push(source.len());

    let to_byte = |pos: usize| -> usize {
        u16_to_byte
            .get(pos)
            .copied()
            .unwrap_or(source.len())
            .min(source.len())
    };

    let fetch_projection_source = if inspector.is_none() {
        worker_projection::projectable_fetch_source(&module, &interner)
            .and_then(|span| source.get(to_byte(span.start().pos())..to_byte(span.end().pos())))
            .filter(|text| !text.is_empty() && text.len() <= MAX_FETCH_PROJECTION_SOURCE_BYTES)
            .map(Arc::from)
    } else {
        None
    };

    let mut requests: Vec<(String, ModuleType)> = Vec::new();
    let mut req_indices: HashMap<(String, ModuleType), usize> = HashMap::new();
    let mut add_request = |req: &ModuleRequest, interner: &Interner| -> Result<usize, Error> {
        let spec = interner.resolve_expect(req.specifier().sym()).to_string();
        let req_ty = extract_request_type(req, interner, name)?;
        let key = (spec.clone(), req_ty);
        if let Some(&idx) = req_indices.get(&key) {
            return Ok(idx);
        }
        let idx = requests.len();
        requests.push((spec, req_ty));
        req_indices.insert(key, idx);
        Ok(idx)
    };

    // Edits to apply to `source` as `(byte_start, byte_end, replacement)`.
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut import_prelude = String::new();
    let mut hoisted_exports = String::new();
    let mut epilogue_exports = String::new();

    let items = module.items().items();
    let syntaxes = module.items().source_syntax();
    debug_assert_eq!(items.len(), syntaxes.len());

    let erase_span = |start: usize, end: usize| -> String {
        let slice = &source[start..end];
        let mut out = String::with_capacity(slice.len());
        for ch in slice.chars() {
            if ch == '\n' || ch == '\r' {
                out.push(ch);
            } else {
                out.push(' ');
            }
        }
        out
    };

    for (item, syntax) in items.iter().zip(syntaxes.iter()) {
        match item {
            ModuleItem::ImportDeclaration(import_decl) => {
                let dep_idx = add_request(import_decl.request(), &interner)?;
                if let Some(def) = import_decl.default() {
                    let local = interner.resolve_expect(def.sym()).to_string();
                    import_prelude
                        .push_str(&format!("const {local} = __dd_imp({dep_idx}).default;\n"));
                }
                match import_decl.kind() {
                    ImportKind::DefaultOrUnnamed => {}
                    ImportKind::Namespaced { binding } => {
                        let local = interner.resolve_expect(binding.sym()).to_string();
                        import_prelude.push_str(&format!("const {local} = __dd_imp({dep_idx});\n"));
                    }
                    ImportKind::Named { names } => {
                        for spec in names.iter() {
                            let local = interner.resolve_expect(spec.binding().sym()).to_string();
                            let export_name =
                                interner.resolve_expect(spec.export_name()).to_string();
                            import_prelude.push_str(&format!(
                                "const {local} = __dd_imp({dep_idx})[{}];\n",
                                js_str_lit(&export_name)
                            ));
                        }
                    }
                }
                if let ModuleItemSourceSyntax::Declaration(span) = syntax {
                    let s = to_byte(span.start().pos());
                    let e = to_byte(span.end().pos());
                    edits.push((s, e, erase_span(s, e)));
                }
            }
            ModuleItem::ExportDeclaration(export_decl) => match export_decl.as_ref() {
                ExportDeclaration::ReExport { kind, request } => {
                    let dep_idx = add_request(request.module_request(), &interner)?;
                    match kind {
                        ReExportKind::Namespaced { name: None } => {
                            hoisted_exports.push_str(&format!("__dd_exp_star({dep_idx});\n"));
                        }
                        ReExportKind::Namespaced { name: Some(alias) } => {
                            let alias_s = interner.resolve_expect(*alias).to_string();
                            hoisted_exports.push_str(&format!(
                                "__dd_exp({}, () => __dd_imp({dep_idx}));\n",
                                js_str_lit(&alias_s)
                            ));
                        }
                        ReExportKind::Named { names } => {
                            for spec in names.iter() {
                                let exported = interner.resolve_expect(spec.alias()).to_string();
                                let imported =
                                    interner.resolve_expect(spec.private_name()).to_string();
                                hoisted_exports.push_str(&format!(
                                    "__dd_exp({}, () => __dd_imp({dep_idx})[{}]);\n",
                                    js_str_lit(&exported),
                                    js_str_lit(&imported)
                                ));
                            }
                        }
                    }
                    if let ModuleItemSourceSyntax::Declaration(span) = syntax {
                        let s = to_byte(span.start().pos());
                        let e = to_byte(span.end().pos());
                        edits.push((s, e, erase_span(s, e)));
                    }
                }
                ExportDeclaration::List(specs) => {
                    for spec in specs.iter() {
                        let exported = interner.resolve_expect(spec.alias()).to_string();
                        let local = interner.resolve_expect(spec.private_name()).to_string();
                        epilogue_exports.push_str(&format!(
                            "__dd_exp({}, () => {local});\n",
                            js_str_lit(&exported)
                        ));
                    }
                    if let ModuleItemSourceSyntax::Declaration(span) = syntax {
                        let s = to_byte(span.start().pos());
                        let e = to_byte(span.end().pos());
                        edits.push((s, e, erase_span(s, e)));
                    }
                }
                ExportDeclaration::VarStatement(var_decl) => {
                    for sym in bound_names(var_decl) {
                        let id = interner.resolve_expect(sym).to_string();
                        epilogue_exports
                            .push_str(&format!("__dd_exp({}, () => {id});\n", js_str_lit(&id)));
                    }
                    if let ModuleItemSourceSyntax::ExportKeyword(span) = syntax {
                        let s = to_byte(span.start().pos());
                        let e = to_byte(span.end().pos());
                        edits.push((s, e, erase_span(s, e)));
                    }
                }
                ExportDeclaration::Declaration(decl) => {
                    for sym in bound_names(decl) {
                        let id = interner.resolve_expect(sym).to_string();
                        epilogue_exports
                            .push_str(&format!("__dd_exp({}, () => {id});\n", js_str_lit(&id)));
                    }
                    if let ModuleItemSourceSyntax::ExportKeyword(span) = syntax {
                        let s = to_byte(span.start().pos());
                        let e = to_byte(span.end().pos());
                        edits.push((s, e, erase_span(s, e)));
                    }
                }
                ExportDeclaration::DefaultFunctionDeclaration(f) => {
                    let fname = interner.resolve_expect(f.name().sym()).to_string();
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        if fname == "default" {
                            edits.push((s, e, "const __dd_default = ".to_string()));
                            epilogue_exports
                                .push_str("__dd_exp(\"default\", () => __dd_default);\n");
                        } else {
                            edits.push((s, e, erase_span(s, e)));
                            hoisted_exports
                                .push_str(&format!("__dd_exp(\"default\", () => {fname});\n"));
                        }
                    }
                }
                ExportDeclaration::DefaultAsyncFunctionDeclaration(f) => {
                    let fname = interner.resolve_expect(f.name().sym()).to_string();
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        if fname == "default" {
                            edits.push((s, e, "const __dd_default = ".to_string()));
                            epilogue_exports
                                .push_str("__dd_exp(\"default\", () => __dd_default);\n");
                        } else {
                            edits.push((s, e, erase_span(s, e)));
                            hoisted_exports
                                .push_str(&format!("__dd_exp(\"default\", () => {fname});\n"));
                        }
                    }
                }
                ExportDeclaration::DefaultGeneratorDeclaration(f) => {
                    let fname = interner.resolve_expect(f.name().sym()).to_string();
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        if fname == "default" {
                            edits.push((s, e, "const __dd_default = ".to_string()));
                            epilogue_exports
                                .push_str("__dd_exp(\"default\", () => __dd_default);\n");
                        } else {
                            edits.push((s, e, erase_span(s, e)));
                            hoisted_exports
                                .push_str(&format!("__dd_exp(\"default\", () => {fname});\n"));
                        }
                    }
                }
                ExportDeclaration::DefaultAsyncGeneratorDeclaration(f) => {
                    let fname = interner.resolve_expect(f.name().sym()).to_string();
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        if fname == "default" {
                            edits.push((s, e, "const __dd_default = ".to_string()));
                            epilogue_exports
                                .push_str("__dd_exp(\"default\", () => __dd_default);\n");
                        } else {
                            edits.push((s, e, erase_span(s, e)));
                            hoisted_exports
                                .push_str(&format!("__dd_exp(\"default\", () => {fname});\n"));
                        }
                    }
                }
                ExportDeclaration::DefaultClassDeclaration(c) => {
                    let cname = interner.resolve_expect(c.name().sym()).to_string();
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        if cname == "default" {
                            edits.push((s, e, "const __dd_default = ".to_string()));
                            epilogue_exports
                                .push_str("__dd_exp(\"default\", () => __dd_default);\n");
                        } else {
                            edits.push((s, e, erase_span(s, e)));
                            epilogue_exports
                                .push_str(&format!("__dd_exp(\"default\", () => {cname});\n"));
                        }
                    }
                }
                ExportDeclaration::DefaultAssignmentExpression(_) => {
                    if let ModuleItemSourceSyntax::DefaultExport { keywords, .. } = syntax {
                        let s = to_byte(keywords.start().pos());
                        let e = to_byte(keywords.end().pos());
                        edits.push((s, e, "const __dd_default = ".to_string()));
                        epilogue_exports.push_str("__dd_exp(\"default\", () => __dd_default);\n");
                    }
                }
            },
            ModuleItem::StatementListItem(_) => {}
        }
    }

    edits.sort_by_key(|(s, _, _)| *s);
    let mut rewritten = String::with_capacity(source.len() + 256);
    let mut cursor = 0usize;
    for (s, e, rep) in edits {
        if s >= cursor && e <= source.len() {
            rewritten.push_str(&source[cursor..s]);
            rewritten.push_str(&rep);
            cursor = e;
        }
    }
    rewritten.push_str(&source[cursor..]);

    // Rewrite `import.meta` and dynamic `import(` outside string/comment literals.
    let rewritten = rewrite_import_meta_and_dynamic_import(&rewritten);
    // When DevTools inspector is enabled, register the module script and instrument
    // `<rewritten>` BEFORE prepending import/hoisted lines so every statement gets
    // its exact original 0-based line number!
    let rewritten = if let Some(insp) = inspector {
        let script_id = insp.register_script(name, source);
        instrument::instrument_js(script_id, &rewritten)
    } else {
        rewritten
    };

    let mut body = String::with_capacity(
        rewritten.len()
            + import_prelude.len()
            + hoisted_exports.len()
            + epilogue_exports.len()
            + 64,
    );
    body.push_str("\"use strict\";\n");
    body.push_str(&import_prelude);
    body.push_str(&hoisted_exports);
    body.push_str(&rewritten);
    body.push('\n');
    body.push_str(&epilogue_exports);

    Ok(ParsedJsModule {
        requests,
        transformed_body: body.into(),
        fetch_projection_source,
    })
}

#[cfg(feature = "js-compiler")]
fn skip_js_escape(src: &str, i: usize) -> usize {
    let next = i + 1;
    if next >= src.len() {
        return src.len();
    }
    next + src[next..].chars().next().map_or(0, char::len_utf8)
}

#[cfg(feature = "js-compiler")]
fn scan_template_chunk(
    src: &str,
    i: &mut usize,
    out: &mut String,
    brace_depth: &mut usize,
    tmpl_brace_stack: &mut Vec<usize>,
) -> bool {
    let bytes = src.as_bytes();
    let len = bytes.len();
    let chunk_start = *i;
    while *i < len {
        if bytes[*i] == b'\\' {
            *i = skip_js_escape(src, *i);
        } else if bytes[*i] == b'`' {
            *i += 1;
            out.push_str(&src[chunk_start..*i]);
            return false;
        } else if bytes[*i] == b'$' && *i + 1 < len && bytes[*i + 1] == b'{' {
            *i += 2;
            out.push_str(&src[chunk_start..*i]);
            *brace_depth += 1;
            tmpl_brace_stack.push(*brace_depth);
            return true;
        } else {
            *i += 1;
        }
    }
    out.push_str(&src[chunk_start..*i]);
    false
}

/// Rewrites `import.meta` (when `rewrite_import_meta` is true) and dynamic
/// `import(` calls while skipping comments, strings, regexes, and arbitrarily
/// nested template literals.
#[cfg(feature = "js-compiler")]
fn rewrite_import_expressions(src: &str, rewrite_import_meta: bool) -> (String, bool) {
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len + 32);
    let mut i = 0usize;
    let mut replaced = false;
    let mut allows_regex = true;
    let mut brace_depth = 0usize;
    let mut tmpl_brace_stack: Vec<usize> = Vec::new();

    let is_id_start = |b: u8| b.is_ascii_alphabetic() || b == b'_' || b == b'$';
    let is_id_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

    while i < len {
        let b = bytes[i];
        // Whitespace preserves `allows_regex`.
        if b.is_ascii_whitespace() {
            let start = i;
            i += 1;
            while i < len && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            out.push_str(&src[start..i]);
            continue;
        }
        // Line comment
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            let start = i;
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&src[start..i]);
            continue;
        }
        // Block comment
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            out.push_str(&src[start..i]);
            continue;
        }
        // Regex literal
        if b == b'/' && allows_regex {
            let start = i;
            i += 1;
            let mut in_class = false;
            while i < len {
                let c = bytes[i];
                if c == b'\\' {
                    i = skip_js_escape(src, i);
                } else if c == b'[' {
                    in_class = true;
                    i += 1;
                } else if c == b']' {
                    in_class = false;
                    i += 1;
                } else if c == b'/' && !in_class {
                    i += 1;
                    while i < len && bytes[i].is_ascii_alphabetic() {
                        i += 1;
                    }
                    break;
                } else if c == b'\n' || c == b'\r' {
                    break;
                } else {
                    i += 1;
                }
            }
            out.push_str(&src[start..i]);
            allows_regex = false;
            continue;
        }
        // String literals (' or ")
        if b == b'\'' || b == b'"' {
            let quote = b;
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i = skip_js_escape(src, i);
                } else if bytes[i] == quote {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            out.push_str(&src[start..i]);
            allows_regex = false;
            continue;
        }
        // Template literal opening
        if b == b'`' {
            out.push('`');
            i += 1;
            allows_regex = scan_template_chunk(
                src,
                &mut i,
                &mut out,
                &mut brace_depth,
                &mut tmpl_brace_stack,
            );
            continue;
        }
        // Braces (with template `${...}` resumption)
        if b == b'{' {
            brace_depth += 1;
            out.push('{');
            i += 1;
            allows_regex = true;
            continue;
        }
        if b == b'}' {
            out.push('}');
            i += 1;
            if tmpl_brace_stack.last().copied() == Some(brace_depth) {
                tmpl_brace_stack.pop();
                brace_depth = brace_depth.saturating_sub(1);
                allows_regex = scan_template_chunk(
                    src,
                    &mut i,
                    &mut out,
                    &mut brace_depth,
                    &mut tmpl_brace_stack,
                );
            } else {
                brace_depth = brace_depth.saturating_sub(1);
                allows_regex = false;
            }
            continue;
        }
        // Identifier / keyword
        if is_id_start(b) {
            let after_dot = out.trim_end().ends_with('.');
            let start = i;
            i += 1;
            while i < len && is_id_byte(bytes[i]) {
                i += 1;
            }
            let word = &src[start..i];
            if word == "import" && !after_dot {
                let mut j = i;
                while j < len && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if rewrite_import_meta && j < len && bytes[j] == b'.' {
                    let mut k = j + 1;
                    while k < len && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    if bytes[k..].starts_with(b"meta")
                        && (k + 4 == len || !is_id_byte(bytes[k + 4]))
                    {
                        out.push_str("__dd_meta");
                        i = k + 4;
                        replaced = true;
                        allows_regex = false;
                        continue;
                    }
                }
                if j < len && bytes[j] == b'(' {
                    out.push_str("__dd_dyn_import");
                    replaced = true;
                    allows_regex = false;
                    continue;
                }
            }
            out.push_str(word);
            allows_regex = !after_dot
                && matches!(
                    word,
                    "return"
                        | "throw"
                        | "case"
                        | "in"
                        | "of"
                        | "instanceof"
                        | "typeof"
                        | "void"
                        | "delete"
                        | "new"
                        | "yield"
                        | "await"
                        | "else"
                        | "do"
                );
            continue;
        }

        // `++` / `--` can be postfix before `/` (division).
        if (b == b'+' || b == b'-') && i + 1 < len && bytes[i + 1] == b {
            out.push(b as char);
            out.push(b as char);
            i += 2;
            allows_regex = false;
            continue;
        }

        let ch = src[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
        allows_regex = matches!(
            ch,
            '(' | '['
                | ';'
                | ','
                | ':'
                | '?'
                | '='
                | '!'
                | '&'
                | '|'
                | '^'
                | '~'
                | '+'
                | '-'
                | '*'
                | '%'
                | '<'
                | '>'
                | '/'
        );
    }
    (out, replaced)
}

/// Rewrites `import.meta` -> `__dd_meta` and `import(` -> `__dd_dyn_import(`
/// while skipping string literals, template text, regex literals, and JS comments.
#[cfg(feature = "js-compiler")]
fn rewrite_import_meta_and_dynamic_import(src: &str) -> String {
    rewrite_import_expressions(src, true).0
}

/// Rewrites dynamic `import(` calls inside a classic script to `__dd_dyn_import(`.
/// Returns `None` when the script contains no dynamic `import(` calls.
#[cfg(feature = "js-compiler")]
pub(crate) fn rewrite_script_dynamic_import(src: &str) -> Option<String> {
    if !src.contains("import") {
        return None;
    }
    let (out, replaced) = rewrite_import_expressions(src, false);
    if replaced { Some(out) } else { None }
}

/// Loads `name` and every static dependency recursively into `modules`,
/// returning `(root_id, newly_added_module_ids)`.
#[cfg(feature = "js-compiler")]
pub(crate) fn load_graph(
    modules: &mut ModuleMap,
    loader: &dyn ModuleLoader,
    name: &str,
    module_type: ModuleType,
    code: Option<ModuleCode>,
    main: bool,
    inspector: Option<&InspectorCore>,
) -> Result<(ModuleId, Vec<ModuleId>), Error> {
    let mut newly_added = Vec::new();
    let root = load_recursive(
        modules,
        loader,
        name,
        module_type,
        code,
        main,
        inspector,
        &mut newly_added,
    )?;
    Ok((root, newly_added))
}

#[cfg(feature = "js-compiler")]
#[allow(clippy::too_many_arguments)]
fn load_recursive(
    modules: &mut ModuleMap,
    loader: &dyn ModuleLoader,
    name: &str,
    module_type: ModuleType,
    code: Option<ModuleCode>,
    main: bool,
    inspector: Option<&InspectorCore>,
    newly_added: &mut Vec<ModuleId>,
) -> Result<ModuleId, Error> {
    if let Some(&id) = modules.ids.get(&(name.to_string(), module_type)) {
        if main {
            if modules.main.is_some_and(|existing| existing != id) {
                return Err(Error::new(format!(
                    "a main module is already loaded; cannot load {name} as main"
                )));
            }
            modules.main = Some(id);
            modules.modules[id].is_main = true;
        }
        return Ok(id);
    }

    let (payload, parsed) = load_module_payload(loader, name, module_type, code, inspector)?;

    let id = modules.modules.len();
    if main {
        if modules.main.is_some_and(|existing| existing != id) {
            return Err(Error::new(format!(
                "a main module is already loaded; cannot load {name} as main"
            )));
        }
        modules.main = Some(id);
    }
    modules.modules.push(ModuleRecord {
        id,
        name: name.to_string(),
        module_type,
        is_main: main,
        payload,
        fetch_projection_source: parsed
            .as_ref()
            .and_then(|entry| entry.fetch_projection_source.clone()),
        dep_ids: Vec::new(),
        registered_in_js: false,
    });
    modules.ids.insert((name.to_string(), module_type), id);
    newly_added.push(id);

    let requests = parsed
        .as_ref()
        .map_or(&[][..], |entry| entry.requests.as_slice());
    let mut dep_ids = Vec::with_capacity(requests.len());
    for (specifier, req_type) in requests {
        let resolved = loader.resolve(specifier, name).map_err(Error::new)?;
        let child_id = load_recursive(
            modules,
            loader,
            &resolved,
            *req_type,
            None,
            false,
            inspector,
            newly_added,
        )?;
        dep_ids.push(child_id);
    }
    modules.modules[id].dep_ids = dep_ids;
    Ok(id)
}

#[cfg(feature = "js-compiler")]
pub(crate) fn load_module_payload(
    loader: &dyn ModuleLoader,
    name: &str,
    module_type: ModuleType,
    code: Option<ModuleCode>,
    inspector: Option<&InspectorCore>,
) -> Result<(CompiledPayload, Option<Arc<ParsedJsModule>>), Error> {
    let code = match code {
        Some(c) => c,
        None => {
            let source = loader.load(name, module_type).map_err(Error::new)?;
            if source.module_type != module_type {
                return Err(Error::new(format!(
                    "requested module type {module_type} does not match {} module: {name}",
                    source.module_type
                )));
            }
            source.code
        }
    };

    Ok(match module_type {
        ModuleType::JavaScript => {
            let text = code_utf8(name, &code)?;
            let parsed = cached_js_transform(name, text, inspector)?;
            (
                CompiledPayload::String(Arc::clone(&parsed.transformed_body)),
                Some(parsed),
            )
        }
        ModuleType::Json | ModuleType::Text => {
            let text = code_utf8(name, &code)?;
            (CompiledPayload::String(text.into()), None)
        }
        ModuleType::Bytes => {
            let bytes = match code {
                ModuleCode::String(s) => s.into_bytes(),
                ModuleCode::Bytes(b) => b.to_vec(),
            };
            (CompiledPayload::Bytes(bytes), None)
        }
    })
}

#[cfg(all(test, feature = "js-compiler"))]
mod tests {
    use super::{rewrite_import_meta_and_dynamic_import, rewrite_script_dynamic_import};

    #[test]
    fn rewriter_preserves_nested_and_consecutive_template_literals() {
        let src = r#"const html = `<div>${a}</div><div>${t.role===`admin`?`<a href="/audit">Audit trail</a>`:``}</div>`; const pair = tag`first``second`;"#;
        assert_eq!(rewrite_import_meta_and_dynamic_import(src), src);
    }

    #[test]
    fn rewriter_handles_imports_in_nested_templates_and_skips_regexes() {
        let src = r#"const re = /[`'"]import(/g; const u = `${`nested ${import.meta.url}`} ${import("./x.js")}`; const s = `import("./literal.js")`;"#;
        let expected = r#"const re = /[`'"]import(/g; const u = `${`nested ${__dd_meta.url}`} ${__dd_dyn_import("./x.js")}`; const s = `import("./literal.js")`;"#;
        assert_eq!(rewrite_import_meta_and_dynamic_import(src), expected);
        assert_eq!(
            rewrite_script_dynamic_import(src).as_deref(),
            Some(
                r#"const re = /[`'"]import(/g; const u = `${`nested ${import.meta.url}`} ${__dd_dyn_import("./x.js")}`; const s = `import("./literal.js")`;"#
            )
        );
    }
}
