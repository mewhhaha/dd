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
#[repr(C, align(65536))]
struct PageAligned<T: ?Sized>(T);

#[cfg(feature = "embed-bootstrap")]
static PRECOMPILED_BOOTSTRAP_STORAGE: PageAligned<
    [u8; include_bytes!(concat!(env!("OUT_DIR"), "/dd_bootstrap.wtmn")).len()],
> = PageAligned(*include_bytes!(concat!(
    env!("OUT_DIR"),
    "/dd_bootstrap.wtmn"
)));
#[cfg(feature = "embed-bootstrap")]
const PRECOMPILED_BOOTSTRAP_BYTES: &[u8] = &PRECOMPILED_BOOTSTRAP_STORAGE.0;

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
            PRECOMPILED_BOOTSTRAP_BYTES.is_empty(),
            PRECOMPILED_BOOTSTRAP_FILE_SHA256 == &[0; 32],
        );
        // SAFETY: `PRECOMPILED_BOOTSTRAP_BYTES` is embedded from `build.rs`'s
        // `precompile_snapshot_bundle` output for this exact build.
        unsafe {
            dd_v8::register_precompiled_bundle(
                *PRECOMPILED_BOOTSTRAP_SHA256,
                PRECOMPILED_BOOTSTRAP_BYTES,
            );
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
