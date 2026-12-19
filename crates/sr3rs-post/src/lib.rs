use anyhow::{anyhow, Context, Result};
use sr3rs_core::posting::{FilePostEvent, PostingService};
use std::ffi::{c_char, c_int, CStr};
use std::path::PathBuf;
use std::ptr;
use std::sync::{Mutex, PoisonError};
use tokio::runtime::{Builder, Runtime};

const STATUS_OK: c_int = 0;
const STATUS_INVALID_ARGUMENT: c_int = 1;
const STATUS_OPERATION_FAILED: c_int = 2;
const STATUS_PANIC: c_int = 3;

/// Opaque public handle. Keep every Rust-specific field behind this pointer.
pub struct Sr3Poster {
    runtime: Runtime,
    service: Mutex<PostingService>,
}

fn lock_error<T>(error: PoisonError<T>) -> anyhow::Error {
    anyhow!("poster session lock is poisoned: {error}")
}

fn config_name_from_c(value: *const c_char) -> Result<String> {
    if value.is_null() {
        return std::env::var("SR_POST_CONFIG").context("config_name is null and SR_POST_CONFIG is unset");
    }

    // SAFETY: the C API contract requires a valid, NUL-terminated string.
    let value = unsafe { CStr::from_ptr(value) };
    value.to_str().map(str::to_owned).context("config_name is not valid UTF-8")
}

fn path_from_c(value: *const c_char, name: &str) -> Result<PathBuf> {
    if value.is_null() {
        return Err(anyhow!("{name} is null"));
    }

    // SAFETY: the C API contract requires a valid, NUL-terminated string.
    let bytes = unsafe { CStr::from_ptr(value) }.to_bytes();
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Ok(PathBuf::from(std::ffi::OsStr::from_bytes(bytes)))
    }
    #[cfg(not(unix))]
    {
        let value = std::str::from_utf8(bytes).with_context(|| format!("{name} is not valid UTF-8"))?;
        Ok(PathBuf::from(value))
    }
}

unsafe fn write_error(buffer: *mut c_char, capacity: usize, message: &str) {
    if buffer.is_null() || capacity == 0 {
        return;
    }
    let bytes = message.as_bytes();
    let copied = bytes.len().min(capacity - 1);
    // SAFETY: caller provides a writable buffer of `capacity` bytes.
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast::<u8>(), copied);
        *buffer.add(copied) = 0;
    }
}

fn make_poster(config_name: &str) -> Result<Sr3Poster> {
    let runtime = Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("creating poster async runtime")?;
    let service = runtime.block_on(PostingService::open(config_name))?;
    Ok(Sr3Poster {
        runtime,
        service: Mutex::new(service),
    })
}

fn map_error(error: &anyhow::Error, buffer: *mut c_char, capacity: usize) -> c_int {
    // SAFETY: error-buffer validity is the caller's responsibility per the C API.
    unsafe { write_error(buffer, capacity, &format!("{error:#}")) };
    STATUS_OPERATION_FAILED
}

#[no_mangle]
pub extern "C" fn sr3_poster_abi_version() -> u32 {
    1
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_open(
    config_name: *const c_char,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> *mut Sr3Poster {
    let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let config_name = config_name_from_c(config_name)?;
        make_poster(&config_name)
    }));

    match opened {
        Ok(Ok(poster)) => Box::into_raw(Box::new(poster)),
        Ok(Err(error)) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, &format!("{error:#}")) };
            ptr::null_mut()
        }
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while opening poster") };
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_post(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    poster_post_impl(poster, path, operation, error_buffer, error_buffer_capacity, false)
}

#[no_mangle]
/// Submit a file event without applying interval suppression or exit deferral.
///
/// # Safety
/// `poster` must be a live handle from `sr3_poster_open`; `path` must be a
/// valid NUL-terminated string; the optional error buffer must be writable for
/// `error_buffer_capacity` bytes.
pub unsafe extern "C" fn sr3_poster_post_immediate(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    poster_post_impl(poster, path, operation, error_buffer, error_buffer_capacity, true)
}

fn poster_post_impl(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
    immediate: bool,
) -> c_int {
    if poster.is_null() {
        // SAFETY: caller owns this output buffer.
        unsafe { write_error(error_buffer, error_buffer_capacity, "poster is null") };
        return STATUS_INVALID_ARGUMENT;
    }
    let event = match operation {
        0 => FilePostEvent::Announce,
        1 => FilePostEvent::RemoveFile,
        2 => FilePostEvent::RemoveDirectory,
        _ => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "unknown post operation") };
            return STATUS_INVALID_ARGUMENT;
        }
    };

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr3_poster_open.
        let poster = unsafe { &*poster };
        let path = path_from_c(path, "path")?;
        let mut service = poster.service.lock().map_err(lock_error)?;
        if immediate {
            poster.runtime.block_on(service.post_immediate(&path, event))?;
        } else {
            poster.runtime.block_on(service.post(&path, event))?;
        }
        Ok::<(), anyhow::Error>(())
    }));

    match result {
        Ok(Ok(())) => STATUS_OK,
        Ok(Err(error)) => map_error(&error, error_buffer, error_buffer_capacity),
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while posting") };
            STATUS_PANIC
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_rename(
    poster: *mut Sr3Poster,
    old_path: *const c_char,
    new_path: *const c_char,
    is_link: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    if poster.is_null() {
        // SAFETY: caller owns this output buffer.
        unsafe { write_error(error_buffer, error_buffer_capacity, "poster is null") };
        return STATUS_INVALID_ARGUMENT;
    }

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr3_poster_open.
        let poster = unsafe { &*poster };
        let old_path = path_from_c(old_path, "old_path")?;
        let new_path = path_from_c(new_path, "new_path")?;
        let mut service = poster.service.lock().map_err(lock_error)?;
        poster.runtime.block_on(service.rename(&old_path, &new_path, is_link != 0))?;
        Ok::<(), anyhow::Error>(())
    }));

    match result {
        Ok(Ok(())) => STATUS_OK,
        Ok(Err(error)) => map_error(&error, error_buffer, error_buffer_capacity),
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while posting rename") };
            STATUS_PANIC
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_flush(
    poster: *mut Sr3Poster,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    if poster.is_null() {
        // SAFETY: caller owns this output buffer.
        unsafe { write_error(error_buffer, error_buffer_capacity, "poster is null") };
        return STATUS_INVALID_ARGUMENT;
    }

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr3_poster_open.
        let poster = unsafe { &*poster };
        let mut service = poster.service.lock().map_err(lock_error)?;
        poster.runtime.block_on(service.flush())?;
        Ok::<(), anyhow::Error>(())
    }));

    match result {
        Ok(Ok(())) => STATUS_OK,
        Ok(Err(error)) => map_error(&error, error_buffer, error_buffer_capacity),
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while flushing poster") };
            STATUS_PANIC
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_skip_parent_open_files(poster: *const Sr3Poster) -> c_int {
    if poster.is_null() {
        return -1;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr3_poster_open.
        let poster = unsafe { &*poster };
        poster.service.lock().map(|service| service.skip_parent_open_files())
    }));
    match result {
        Ok(Ok(true)) => 1,
        Ok(Ok(false)) => 0,
        _ => -1,
    }
}

#[no_mangle]
/// Read shim-specific filename coalescing settings from the poster config.
///
/// # Safety
/// `poster` must be a live poster handle, and both output pointers must be
/// writable for one `u64` and one `c_int`, respectively.
pub unsafe extern "C" fn sr3_poster_shim_settings(
    poster: *const Sr3Poster,
    min_interval_nanos: *mut u64,
    defer_to_exit: *mut c_int,
) -> c_int {
    if poster.is_null() || min_interval_nanos.is_null() || defer_to_exit.is_null() {
        return STATUS_INVALID_ARGUMENT;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle and writable output pointers.
        let poster = unsafe { &*poster };
        let service = poster.service.lock().map_err(lock_error)?;
        // SAFETY: both output pointers were checked non-null and are provided by the caller.
        unsafe {
            *min_interval_nanos = service.shim_post_min_interval().as_nanos().min(u64::MAX as u128) as u64;
            *defer_to_exit = c_int::from(service.shim_defer_to_exit());
        }
        Ok::<(), anyhow::Error>(())
    }));
    match result {
        Ok(Ok(())) => STATUS_OK,
        _ => STATUS_OPERATION_FAILED,
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr3_poster_close(poster: *mut Sr3Poster) {
    if poster.is_null() {
        return;
    }

    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr3_poster_open exactly once.
        let poster = unsafe { Box::from_raw(poster) };
        if let Ok(mut service) = poster.service.lock() {
            poster.runtime.block_on(service.close());
        };
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn c_header_operation_values_match_the_rust_enum_contract() {
        assert_eq!(STATUS_OK, 0);
        assert_eq!(STATUS_INVALID_ARGUMENT, 1);
        assert_eq!(STATUS_OPERATION_FAILED, 2);
        assert_eq!(STATUS_PANIC, 3);
    }

    #[test]
    fn null_config_uses_sr_post_config() {
        let original = std::env::var_os("SR_POST_CONFIG");
        std::env::set_var("SR_POST_CONFIG", "sample-post");
        assert_eq!(config_name_from_c(ptr::null()).unwrap(), "sample-post");

        match original {
            Some(value) => std::env::set_var("SR_POST_CONFIG", value),
            None => std::env::remove_var("SR_POST_CONFIG"),
        }
    }
}
