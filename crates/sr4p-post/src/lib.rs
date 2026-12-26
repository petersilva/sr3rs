use anyhow::{anyhow, Context, Result};
use sr4p_core::posting::{FilePostEvent, PostingService};
use std::ffi::{c_char, c_int, CStr};
use std::path::PathBuf;
use std::ptr;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

const STATUS_OK: c_int = 0;
const STATUS_INVALID_ARGUMENT: c_int = 1;
const STATUS_OPERATION_FAILED: c_int = 2;
const STATUS_PANIC: c_int = 3;

/// Opaque public handle. Keep every Rust-specific field behind this pointer.
pub struct Sr3Poster {
    requests: Sender<PosterRequest>,
    worker: Mutex<Option<JoinHandle<()>>>,
    skip_parent_open_files: bool,
    min_post_interval: std::time::Duration,
    defer_to_exit: bool,
}

enum PosterRequest {
    Post {
        path: PathBuf,
        event: FilePostEvent,
        immediate: bool,
        reply: SyncSender<Result<usize>>,
    },
    Rename {
        old_path: PathBuf,
        new_path: PathBuf,
        is_link: bool,
        reply: SyncSender<Result<usize>>,
    },
    Flush {
        reply: SyncSender<Result<usize>>,
    },
    Close {
        reply: SyncSender<()>,
    },
}

type ShimBypassFn = extern "C" fn();

#[derive(Clone, Copy, Default)]
struct ShimBypassCallbacks {
    enter: Option<ShimBypassFn>,
    leave: Option<ShimBypassFn>,
}

impl ShimBypassCallbacks {
    fn load() -> Self {
        let enter = load_shim_bypass_symbol(b"sr4p_shim_poster_worker_enter\0");
        let leave = load_shim_bypass_symbol(b"sr4p_shim_poster_worker_leave\0");
        match (enter, leave) {
            (Some(enter), Some(leave)) => Self {
                enter: Some(enter),
                leave: Some(leave),
            },
            _ => Self::default(),
        }
    }

    fn enter_worker(self) -> Option<ShimWorkerBypass> {
        let enter = self.enter?;
        let leave = self.leave?;
        enter();
        Some(ShimWorkerBypass { leave })
    }
}

struct ShimWorkerBypass {
    leave: ShimBypassFn,
}

fn shim_debug(message: &str) {
    if std::env::var("SR_SHIMDEBUG")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0)
        > 0
    {
        eprintln!("SR4P_POSTER_DEBUG {message}");
    }
}

impl Drop for ShimWorkerBypass {
    fn drop(&mut self) {
        (self.leave)();
    }
}

fn reserve_closed_standard_fds() {
    const DEV_NULL: &[u8] = b"/dev/null\0";
    for fd in libc::STDIN_FILENO..=libc::STDERR_FILENO {
        // SAFETY: F_GETFD does not require a third argument.
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } != -1 {
            continue;
        }

        // The poster runtime owns descriptors in the host process. Keep a
        // closed stdio slot from being allocated to its reactor (the program
        // may later close stdio as part of normal shutdown).
        // SAFETY: DEV_NULL is NUL-terminated and open takes no mode argument
        // without O_CREAT.
        let opened = unsafe { libc::open(DEV_NULL.as_ptr().cast(), libc::O_RDWR | libc::O_CLOEXEC) };
        if opened >= 0 && opened != fd {
            // SAFETY: opened is a descriptor returned by the preceding open.
            unsafe {
                libc::close(opened);
            }
        }
    }
}

fn load_shim_bypass_symbol(name: &'static [u8]) -> Option<ShimBypassFn> {
    let name = CStr::from_bytes_with_nul(name).ok()?;
    // SAFETY: the name is NUL-terminated; RTLD_DEFAULT searches already-loaded
    // objects for the optional Rust interposer callbacks.
    let address = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
    if address.is_null() {
        return None;
    }
    // SAFETY: the shim exports these exact C function signatures.
    Some(unsafe { std::mem::transmute_copy(&address) })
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
    let (request_tx, request_rx) = mpsc::channel();
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let config_name = config_name.to_owned();
    let shim_bypass = ShimBypassCallbacks::load();
    let worker = thread::Builder::new()
        .name("sr4p-poster".to_owned())
        .spawn(move || poster_worker(config_name, request_rx, ready_tx, shim_bypass))
        .context("spawning poster worker")?;
    let (skip_parent_open_files, min_post_interval, defer_to_exit) =
        ready_rx.recv().context("poster worker stopped before initialization")??;
    Ok(Sr3Poster {
        requests: request_tx,
        worker: Mutex::new(Some(worker)),
        skip_parent_open_files,
        min_post_interval,
        defer_to_exit,
    })
}

fn poster_worker(
    config_name: String,
    requests: Receiver<PosterRequest>,
    ready: SyncSender<Result<(bool, std::time::Duration, bool)>>,
    shim_bypass: ShimBypassCallbacks,
) {
    let _shim_bypass = shim_bypass.enter_worker();
    shim_debug(&format!("worker starting for config {config_name}"));
    reserve_closed_standard_fds();
    let runtime = match Builder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(error.into()));
            return;
        }
    };
    shim_debug("async runtime ready; opening posting service");
    let mut service = match runtime.block_on(PostingService::open(&config_name)) {
        Ok(service) => service,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    shim_debug("posting service opened");
    let settings = (
        service.skip_parent_open_files(),
        service.shim_post_min_interval(),
        service.shim_defer_to_exit(),
    );
    if ready.send(Ok(settings)).is_err() {
        close_service(&runtime, &mut service);
        drop(service);
        runtime.shutdown_timeout(Duration::from_millis(50));
        return;
    }

    let mut received_close = false;
    while let Ok(request) = requests.recv() {
        match request {
            PosterRequest::Post {
                path,
                event,
                immediate,
                reply,
            } => {
                let result = if immediate {
                    runtime.block_on(service.post_immediate(&path, event))
                } else {
                    runtime.block_on(service.post(&path, event))
                };
                let _ = reply.send(result);
            }
            PosterRequest::Rename {
                old_path,
                new_path,
                is_link,
                reply,
            } => {
                let result = runtime.block_on(service.rename(&old_path, &new_path, is_link));
                let _ = reply.send(result);
            }
            PosterRequest::Flush { reply } => {
                let result = runtime.block_on(service.flush());
                let _ = reply.send(result);
            }
            PosterRequest::Close { reply } => {
                close_service(&runtime, &mut service);
                let _ = reply.send(());
                received_close = true;
                break;
            }
        }
    }
    if !received_close {
        close_service(&runtime, &mut service);
    }
    drop(service);
    runtime.shutdown_timeout(Duration::from_millis(50));
}

fn close_service(runtime: &Runtime, service: &mut PostingService) {
    shim_debug("closing posting service");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async { tokio::time::timeout(Duration::from_millis(50), service.close()).await })
    }));
    match result {
        Ok(Ok(())) => shim_debug("posting service closed"),
        Ok(Err(_)) => shim_debug("posting service close timed out"),
        Err(_) => shim_debug("posting service close panicked"),
    }
}

fn send_request<T>(requests: &Sender<PosterRequest>, make: impl FnOnce(SyncSender<Result<T>>) -> PosterRequest) -> Result<T> {
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    requests.send(make(reply_tx)).context("poster worker is unavailable")?;
    reply_rx.recv().context("poster worker dropped its response")?
}

impl Sr3Poster {
    fn close_worker(&self) {
        let Some(worker) = self.worker.lock().ok().and_then(|mut worker| worker.take()) else {
            return;
        };
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self.requests.send(PosterRequest::Close { reply: reply_tx }).is_ok() {
            let _ = reply_rx.recv();
        }
        let _ = worker.join();
    }
}

impl Drop for Sr3Poster {
    fn drop(&mut self) {
        self.close_worker();
    }
}

fn map_error(error: &anyhow::Error, buffer: *mut c_char, capacity: usize) -> c_int {
    // SAFETY: error-buffer validity is the caller's responsibility per the C API.
    unsafe { write_error(buffer, capacity, &format!("{error:#}")) };
    STATUS_OPERATION_FAILED
}

#[no_mangle]
pub extern "C" fn sr4p_poster_abi_version() -> u32 {
    1
}

#[no_mangle]
pub unsafe extern "C" fn sr4p_poster_open(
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
pub unsafe extern "C" fn sr4p_poster_post(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    poster_post_impl(
        poster,
        path,
        operation,
        error_buffer,
        error_buffer_capacity,
        false,
        ptr::null_mut(),
    )
}

#[no_mangle]
/// Submit a file event without applying interval suppression or exit deferral.
///
/// # Safety
/// `poster` must be a live handle from `sr4p_poster_open`; `path` must be a
/// valid NUL-terminated string; the optional error buffer must be writable for
/// `error_buffer_capacity` bytes; `published_messages` must be writable.
pub unsafe extern "C" fn sr4p_poster_post_immediate(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
    published_messages: *mut usize,
) -> c_int {
    if published_messages.is_null() {
        return STATUS_INVALID_ARGUMENT;
    }
    poster_post_impl(
        poster,
        path,
        operation,
        error_buffer,
        error_buffer_capacity,
        true,
        published_messages,
    )
}

fn poster_post_impl(
    poster: *mut Sr3Poster,
    path: *const c_char,
    operation: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
    immediate: bool,
    published_messages: *mut usize,
) -> c_int {
    if !published_messages.is_null() {
        // SAFETY: the caller provided a writable count output pointer.
        unsafe { *published_messages = 0 };
    }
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
        // SAFETY: caller must pass a live handle returned by sr4p_poster_open.
        let poster = unsafe { &*poster };
        let path = path_from_c(path, "path")?;
        send_request(&poster.requests, |reply| PosterRequest::Post {
            path,
            event,
            immediate,
            reply,
        })
    }));

    match result {
        Ok(Ok(count)) => {
            if !published_messages.is_null() {
                // SAFETY: the caller supplied a writable count output pointer.
                unsafe { *published_messages = count };
            }
            STATUS_OK
        }
        Ok(Err(error)) => map_error(&error, error_buffer, error_buffer_capacity),
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while posting") };
            STATUS_PANIC
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr4p_poster_rename(
    poster: *mut Sr3Poster,
    old_path: *const c_char,
    new_path: *const c_char,
    is_link: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
) -> c_int {
    poster_rename_impl(
        poster,
        old_path,
        new_path,
        is_link,
        error_buffer,
        error_buffer_capacity,
        ptr::null_mut(),
    )
}

#[no_mangle]
/// Post a rename or hard-link event and return its accepted message count.
///
/// # Safety
/// `poster` must be a live handle; both paths must be valid NUL-terminated
/// strings; the error buffer and `published_messages` must be writable.
pub unsafe extern "C" fn sr4p_poster_rename_report(
    poster: *mut Sr3Poster,
    old_path: *const c_char,
    new_path: *const c_char,
    is_link: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
    published_messages: *mut usize,
) -> c_int {
    if published_messages.is_null() {
        return STATUS_INVALID_ARGUMENT;
    }
    poster_rename_impl(
        poster,
        old_path,
        new_path,
        is_link,
        error_buffer,
        error_buffer_capacity,
        published_messages,
    )
}

fn poster_rename_impl(
    poster: *mut Sr3Poster,
    old_path: *const c_char,
    new_path: *const c_char,
    is_link: c_int,
    error_buffer: *mut c_char,
    error_buffer_capacity: usize,
    published_messages: *mut usize,
) -> c_int {
    if !published_messages.is_null() {
        // SAFETY: the caller provided a writable count output pointer.
        unsafe { *published_messages = 0 };
    }
    if poster.is_null() {
        // SAFETY: caller owns this output buffer.
        unsafe { write_error(error_buffer, error_buffer_capacity, "poster is null") };
        return STATUS_INVALID_ARGUMENT;
    }

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr4p_poster_open.
        let poster = unsafe { &*poster };
        let old_path = path_from_c(old_path, "old_path")?;
        let new_path = path_from_c(new_path, "new_path")?;
        send_request(&poster.requests, |reply| PosterRequest::Rename {
            old_path,
            new_path,
            is_link: is_link != 0,
            reply,
        })
    }));

    match result {
        Ok(Ok(count)) => {
            if !published_messages.is_null() {
                // SAFETY: the caller supplied a writable count output pointer.
                unsafe { *published_messages = count };
            }
            STATUS_OK
        }
        Ok(Err(error)) => map_error(&error, error_buffer, error_buffer_capacity),
        Err(_) => {
            // SAFETY: caller owns this output buffer.
            unsafe { write_error(error_buffer, error_buffer_capacity, "panic while posting rename") };
            STATUS_PANIC
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr4p_poster_flush(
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
        // SAFETY: caller must pass a live handle returned by sr4p_poster_open.
        let poster = unsafe { &*poster };
        send_request(&poster.requests, |reply| PosterRequest::Flush { reply })?;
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
pub unsafe extern "C" fn sr4p_poster_skip_parent_open_files(poster: *const Sr3Poster) -> c_int {
    if poster.is_null() {
        return -1;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr4p_poster_open.
        let poster = unsafe { &*poster };
        Ok::<bool, anyhow::Error>(poster.skip_parent_open_files)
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
pub unsafe extern "C" fn sr4p_poster_shim_settings(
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
        // SAFETY: both output pointers were checked non-null and are provided by the caller.
        unsafe {
            *min_interval_nanos = poster.min_post_interval.as_nanos().min(u64::MAX as u128) as u64;
            *defer_to_exit = c_int::from(poster.defer_to_exit);
        }
        Ok::<(), anyhow::Error>(())
    }));
    match result {
        Ok(Ok(())) => STATUS_OK,
        _ => STATUS_OPERATION_FAILED,
    }
}

#[no_mangle]
pub unsafe extern "C" fn sr4p_poster_close(poster: *mut Sr3Poster) {
    if poster.is_null() {
        return;
    }

    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller must pass a live handle returned by sr4p_poster_open exactly once.
        let poster = unsafe { Box::from_raw(poster) };
        poster.close_worker();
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
