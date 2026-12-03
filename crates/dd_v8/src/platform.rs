//! Process-wide runtime setup (Scriptw + wtime x64 AOT).

use std::sync::{Once, OnceLock};

static INIT: Once = Once::new();
static ALLOCATOR_INIT: Once = Once::new();
static USER_FLAGS: OnceLock<Vec<String>> = OnceLock::new();

/// Configures Linux glibc malloc thresholds once per process to avoid retaining
/// multi-megabyte temporary deploy/compile buffers and per-thread 64 MiB arenas.
/// Call early in `main()` before spawning worker threads.
pub fn configure_process_allocator() {
    ALLOCATOR_INIT.call_once(|| {
        #[cfg(target_os = "linux")]
        {
            const PR_SET_THP_DISABLE: std::ffi::c_int = 41;

            unsafe extern "C" {
                fn prctl(option: std::ffi::c_int, ...) -> std::ffi::c_int;
            }

            // Prevent Transparent Huge Page (2 MiB) inflation on sparse anonymous
            // Wasm/GC/stack reservations.
            // SAFETY: `PR_SET_THP_DISABLE` with flag 1 is a valid process-scoped prctl.
            unsafe {
                let _ = prctl(PR_SET_THP_DISABLE, 1usize, 0usize, 0usize, 0usize);
            }
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            const M_TRIM_THRESHOLD: std::ffi::c_int = -1;
            const M_MMAP_THRESHOLD: std::ffi::c_int = -3;
            const M_ARENA_MAX: std::ffi::c_int = -8;
            const THRESHOLD_BYTES: std::ffi::c_int = 128 * 1024;
            let default_arena_max = std::thread::available_parallelism()
                .map_or(8, |n| n.get().clamp(4, 16))
                as std::ffi::c_int;

            unsafe extern "C" {
                fn mallopt(param: std::ffi::c_int, value: std::ffi::c_int) -> std::ffi::c_int;
            }

            // SAFETY: glibc `mallopt` is safe to invoke with valid tuning keys.
            unsafe {
                let _ = mallopt(M_MMAP_THRESHOLD, THRESHOLD_BYTES);
                let _ = mallopt(M_TRIM_THRESHOLD, THRESHOLD_BYTES);
                if std::env::var_os("MALLOC_ARENA_MAX").is_none()
                    && std::env::var_os("GLIBC_TUNABLES").is_none()
                {
                    let _ = mallopt(M_ARENA_MAX, default_arena_max);
                }
            }
        }
    });
}

/// Records optional engine flags. Must run before the first isolate is created;
/// a later call with the same flags is a no-op and a call with different flags
/// is an error.
pub fn set_flags(flags: &[String]) -> Result<(), String> {
    let normalized = flags
        .iter()
        .map(|flag| flag.trim())
        .filter(|flag| !flag.is_empty())
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    if INIT.is_completed() && !normalized.is_empty() && USER_FLAGS.get() != Some(&normalized) {
        return Err(format!(
            "engine flags {normalized:?} must be set before the first isolate is created"
        ));
    }
    if let Some(existing) = USER_FLAGS.get() {
        if existing != &normalized {
            return Err(format!(
                "engine flags were already initialized as {existing:?}; cannot reinitialize with {normalized:?}"
            ));
        }
        return Ok(());
    }
    let _ = USER_FLAGS.set(normalized);
    Ok(())
}

/// Initializes process-wide Scriptw compilation job count once per process.
pub fn init() {
    configure_process_allocator();
    INIT.call_once(|| {
        // Default to bounded single-job compilation unless configured earlier.
        let _ = scriptw_engine::configure_compilation_jobs(1);
    });
}
