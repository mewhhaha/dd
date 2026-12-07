use common::{PlatformError, Result};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// Filename of the precompiled bootstrap bundle.
pub const BOOTSTRAP_ASSET_FILENAME: &str = "bootstrap.wtmn";
/// Filename of the Scriptw native runtime image.
pub const RUNTIME_NATIVE_ASSET_FILENAME: &str = "scriptw-runtime.so";
/// Filename of the Scriptw Intl data pack.
pub const INTL_DATA_ASSET_FILENAME: &str = "intl-data.pack";

pub(crate) const PRECOMPILED_BOOTSTRAP_SHA256: &[u8; 32] =
    include_bytes!(concat!(env!("OUT_DIR"), "/dd_bootstrap.sha256"));
const PRECOMPILED_BOOTSTRAP_FILE_SHA256: &[u8; 32] =
    include_bytes!(concat!(env!("OUT_DIR"), "/dd_bootstrap.wtmn.sha256"));

#[cfg(feature = "embed-bootstrap")]
static PRECOMPILED_BOOTSTRAP_ZSTD: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/dd_bootstrap.wtmn.zst"));
#[cfg(feature = "embed-bootstrap")]
const PRECOMPILED_BOOTSTRAP_FILE_LEN: u64 = u64::from_le_bytes(*include_bytes!(concat!(
    env!("OUT_DIR"),
    "/dd_bootstrap.wtmn.len"
)));
#[cfg(feature = "embed-bootstrap")]
static EMBEDDED_BOOTSTRAP_FALLBACK: OnceLock<&'static [u8]> = OnceLock::new();

static ASSETS_DIR: OnceLock<PathBuf> = OnceLock::new();
static ASSETS_CONFIG_LOCK: Mutex<()> = Mutex::new(());

/// Selects the process-wide companion asset directory before runtime startup.
/// Repeating the call with the same path succeeds.
pub fn configure_external_assets_dir(dir: impl AsRef<Path>) -> Result<()> {
    configure_external_assets_dir_inner(dir.as_ref(), true)
}

fn configure_external_assets_dir_inner(dir: &Path, require_bootstrap: bool) -> Result<()> {
    // Scriptw's Intl path can only be set once. Serialize validation and
    // configuration, and publish the directory after both paths are set.
    let _guard = ASSETS_CONFIG_LOCK
        .lock()
        .map_err(|_| PlatformError::internal("external assets configuration lock is poisoned"))?;
    if let Some(configured) = ASSETS_DIR.get() {
        if configured.as_os_str() == dir.as_os_str() {
            return Ok(());
        }
        return Err(PlatformError::internal(format!(
            "external assets directory is already configured as {}; cannot change it to {}",
            configured.display(),
            dir.display(),
        )));
    }

    #[cfg(not(feature = "embed-bootstrap"))]
    if require_bootstrap {
        require_asset_file(dir.join(BOOTSTRAP_ASSET_FILENAME))?;
    }
    #[cfg(feature = "embed-bootstrap")]
    let _ = require_bootstrap;
    #[cfg(feature = "external-assets")]
    {
        let native_path = require_asset_file(dir.join(RUNTIME_NATIVE_ASSET_FILENAME))?;
        let intl_path = require_asset_file(dir.join(INTL_DATA_ASSET_FILENAME))?;
        dd_v8::configure_external_native_path(native_path).map_err(PlatformError::internal)?;
        dd_v8::configure_external_intl_data_path(intl_path).map_err(PlatformError::internal)?;
    }

    ASSETS_DIR
        .set(dir.to_path_buf())
        .expect("assets directory already set under configuration lock");
    Ok(())
}

#[cfg(any(not(feature = "embed-bootstrap"), feature = "external-assets"))]
fn exe_assets_dir() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    Some(exe.parent()?.join("assets"))
}

#[cfg(any(not(feature = "embed-bootstrap"), feature = "external-assets"))]
fn require_asset_file(path: PathBuf) -> Result<PathBuf> {
    if path.is_file() {
        return Ok(path);
    }
    let mut message = format!(
        "required runtime asset {} is missing or is not a regular file; \
         place the matching build asset there or correct --assets-dir / DD_ASSETS_DIR",
        path.display(),
    );
    if path
        .file_name()
        .is_some_and(|name| name == BOOTSTRAP_ASSET_FILENAME)
    {
        message.push_str(" / DD_BOOTSTRAP_PATH");
    }
    Err(PlatformError::internal(message))
}

pub(crate) fn register_bootstrap_bundle() -> Result<()> {
    #[cfg(not(feature = "embed-bootstrap"))]
    if PRECOMPILED_BOOTSTRAP_FILE_SHA256 == &[0; 32] {
        return Err(PlatformError::internal(
            "precompiled bootstrap was skipped during the build; rebuild for the host target with \
             DD_SKIP_PRECOMPILE_BOOTSTRAP unset",
        ));
    }

    #[cfg(not(feature = "embed-bootstrap"))]
    let explicit_bootstrap_override =
        ASSETS_DIR.get().is_none() && std::env::var_os("DD_BOOTSTRAP_PATH").is_some();

    #[cfg(not(feature = "embed-bootstrap"))]
    // Resolve the bootstrap override before auto-discovery selects a directory.
    let bootstrap_path = ASSETS_DIR
        .get()
        .map(|dir| dir.join(BOOTSTRAP_ASSET_FILENAME))
        .or_else(|| std::env::var_os("DD_BOOTSTRAP_PATH").map(PathBuf::from))
        .or_else(|| {
            std::env::var_os("DD_ASSETS_DIR")
                .map(|dir| PathBuf::from(dir).join(BOOTSTRAP_ASSET_FILENAME))
        })
        .or_else(|| exe_assets_dir().map(|dir| dir.join(BOOTSTRAP_ASSET_FILENAME)))
        .ok_or_else(|| {
            PlatformError::internal(
                "could not find bootstrap.wtmn; set --assets-dir or DD_ASSETS_DIR to the assets \
                 directory, or set DD_BOOTSTRAP_PATH to the bootstrap file",
            )
        })?;

    #[cfg(any(not(feature = "embed-bootstrap"), feature = "external-assets"))]
    if ASSETS_DIR.get().is_none()
        && let Some(dir) = std::env::var_os("DD_ASSETS_DIR")
            .map(PathBuf::from)
            .or_else(|| exe_assets_dir().filter(|dir| dir.is_dir()))
    {
        #[cfg(not(feature = "embed-bootstrap"))]
        let require_bootstrap = !explicit_bootstrap_override;
        #[cfg(feature = "embed-bootstrap")]
        let require_bootstrap = false;
        configure_external_assets_dir_inner(&dir, require_bootstrap)?;
    }

    #[cfg(feature = "embed-bootstrap")]
    {
        debug_assert_eq!(
            PRECOMPILED_BOOTSTRAP_ZSTD.is_empty(),
            PRECOMPILED_BOOTSTRAP_FILE_SHA256 == &[0; 32],
        );
        if PRECOMPILED_BOOTSTRAP_ZSTD.is_empty()
            || dd_v8::has_precompiled_bundle(*PRECOMPILED_BOOTSTRAP_SHA256)
        {
            return Ok(());
        }
        if let Some(cached_path) = materialize_embedded_bootstrap_file() {
            // SAFETY: `cached_path` holds the verified decompressed output of
            // `build.rs`'s `precompile_snapshot_bundle` for this exact build,
            // and `dd_v8` re-verifies its open file descriptor against
            // `PRECOMPILED_BOOTSTRAP_FILE_SHA256` before mapping it read-only.
            unsafe {
                dd_v8::register_precompiled_bundle_file(
                    *PRECOMPILED_BOOTSTRAP_SHA256,
                    cached_path,
                    *PRECOMPILED_BOOTSTRAP_FILE_SHA256,
                );
            }
        } else {
            let bytes = decompressed_embedded_bootstrap_fallback()?;
            // SAFETY: `bytes` are the verified decompressed output of `build.rs`'s
            // `precompile_snapshot_bundle` for this exact build.
            unsafe {
                dd_v8::register_precompiled_bundle(*PRECOMPILED_BOOTSTRAP_SHA256, bytes);
            }
        }
    }
    #[cfg(not(feature = "embed-bootstrap"))]
    {
        // SAFETY: `bootstrap_path` is verified against the build-embedded
        // `PRECOMPILED_BOOTSTRAP_FILE_SHA256` digest on the opened file before
        // mapping, and companion deployment assets are read-only while running.
        unsafe {
            dd_v8::register_precompiled_bundle_file(
                *PRECOMPILED_BOOTSTRAP_SHA256,
                require_asset_file(bootstrap_path)?,
                *PRECOMPILED_BOOTSTRAP_FILE_SHA256,
            );
        }
    }
    Ok(())
}

#[cfg(feature = "embed-bootstrap")]
fn sha256_hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(feature = "embed-bootstrap")]
fn embedded_bootstrap_cache_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME").filter(|v| !v.is_empty()) {
        roots.push(PathBuf::from(xdg).join("dd").join("bootstrap"));
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        roots.push(
            PathBuf::from(home)
                .join(".cache")
                .join("dd")
                .join("bootstrap"),
        );
    }
    #[cfg(target_os = "linux")]
    if let Ok(meta) = std::fs::metadata("/proc/self") {
        use std::os::unix::fs::MetadataExt;
        roots.push(
            std::env::temp_dir()
                .join(format!("dd-bootstrap-cache-{}", meta.uid()))
                .join("bootstrap"),
        );
    }
    #[cfg(not(target_os = "linux"))]
    roots.push(std::env::temp_dir().join("dd-bootstrap-cache"));
    roots
}

#[cfg(feature = "embed-bootstrap")]
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "cache path is not a regular directory",
            ));
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            if let Ok(self_meta) = std::fs::metadata("/proc/self")
                && meta.uid() != self_meta.uid()
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "cache directory is owned by another user",
                ));
            }
        }
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?;
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path)?;
    }
    Ok(())
}

#[cfg(feature = "embed-bootstrap")]
fn cached_bootstrap_looks_valid(path: &Path) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink()
        || !meta.is_file()
        || meta.len() != PRECOMPILED_BOOTSTRAP_FILE_LEN
        || meta.len() == 0
    {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(self_meta) = std::fs::metadata("/proc/self")
            && meta.uid() != self_meta.uid()
        {
            return false;
        }
    }
    true
}

#[cfg(feature = "embed-bootstrap")]
fn materialize_embedded_bootstrap_file() -> Option<PathBuf> {
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);
    let digest_hex = sha256_hex(PRECOMPILED_BOOTSTRAP_FILE_SHA256);

    for root in embedded_bootstrap_cache_roots() {
        let dir = root.join(&digest_hex);
        if ensure_private_dir(&dir).is_err() {
            continue;
        }
        let target = dir.join(BOOTSTRAP_ASSET_FILENAME);
        if cached_bootstrap_looks_valid(&target) {
            return Some(target);
        }

        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let temp_path = dir.join(format!(
            ".{BOOTSTRAP_ASSET_FILENAME}.{}.{seq}.tmp",
            std::process::id()
        ));
        let Ok(temp_file) = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
        else {
            continue;
        };

        struct HashingWriter<W> {
            inner: W,
            hasher: Sha256,
        }
        impl<W: Write> Write for HashingWriter<W> {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                let n = self.inner.write(buf)?;
                self.hasher.update(&buf[..n]);
                Ok(n)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.inner.flush()
            }
        }

        let mut writer = HashingWriter {
            inner: std::io::BufWriter::with_capacity(256 * 1024, temp_file),
            hasher: Sha256::new(),
        };
        let decode_ok = zstd::stream::copy_decode(PRECOMPILED_BOOTSTRAP_ZSTD, &mut writer)
            .and_then(|()| writer.flush())
            .is_ok();
        let HashingWriter { inner, hasher } = writer;
        drop(inner);
        let actual = hasher.finalize();

        if !decode_ok || actual.as_slice() != PRECOMPILED_BOOTSTRAP_FILE_SHA256 {
            let _ = std::fs::remove_file(&temp_path);
            continue;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o444));
        }
        if std::fs::rename(&temp_path, &target).is_ok() {
            return Some(target);
        }
        let _ = std::fs::remove_file(&temp_path);
        if cached_bootstrap_looks_valid(&target) {
            return Some(target);
        }
    }
    None
}

#[cfg(feature = "embed-bootstrap")]
fn decompressed_embedded_bootstrap_fallback() -> Result<&'static [u8]> {
    if let Some(&bytes) = EMBEDDED_BOOTSTRAP_FALLBACK.get() {
        return Ok(bytes);
    }
    use sha2::{Digest, Sha256};
    let decoded = zstd::stream::decode_all(PRECOMPILED_BOOTSTRAP_ZSTD).map_err(|error| {
        PlatformError::internal(format!("failed to decompress embedded bootstrap: {error}"))
    })?;
    if Sha256::digest(&decoded).as_slice() != PRECOMPILED_BOOTSTRAP_FILE_SHA256 {
        return Err(PlatformError::internal(
            "decompressed embedded bootstrap failed SHA-256 verification",
        ));
    }
    let leaked: &'static [u8] = Box::leak(decoded.into_boxed_slice());
    let _ = EMBEDDED_BOOTSTRAP_FALLBACK.set(leaked);
    Ok(EMBEDDED_BOOTSTRAP_FALLBACK.get().copied().unwrap_or(leaked))
}
