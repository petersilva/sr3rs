#![cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]

use libc::{c_char, c_int, c_long, c_uint, c_void, mode_t, off_t, size_t, ssize_t};
use std::cell::Cell;
use std::collections::HashSet;
use std::ffi::{CStr, CString, OsStr};
use std::mem;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const ANNOUNCE: c_int = 0;
const REMOVE_FILE: c_int = 1;
const REMOVE_DIRECTORY: c_int = 2;
const ERROR_CAPACITY: usize = 512;
const POSTER_ABI_VERSION: u32 = 1;
// Debounce fast unlink/create and symlink/rename syscall sequences; distinct
// from shim_post_minterval, which suppresses repeated advertisements over a
// much longer interval.
const EVENT_COALESCE_WINDOW: Duration = Duration::from_millis(50);

#[repr(C)]
struct Sr3Poster {
    _opaque: [u8; 0],
}

type PosterAbiVersionFn = unsafe extern "C" fn() -> u32;
type PosterOpenFn = unsafe extern "C" fn(*const c_char, *mut c_char, size_t) -> *mut Sr3Poster;
type PosterPostFn = unsafe extern "C" fn(*mut Sr3Poster, *const c_char, c_int, *mut c_char, size_t, *mut size_t) -> c_int;
type PosterRenameFn =
    unsafe extern "C" fn(*mut Sr3Poster, *const c_char, *const c_char, c_int, *mut c_char, size_t, *mut size_t) -> c_int;
type PosterFlushFn = unsafe extern "C" fn(*mut Sr3Poster, *mut c_char, size_t) -> c_int;
type PosterSkipParentFn = unsafe extern "C" fn(*const Sr3Poster) -> c_int;
type PosterSettingsFn = unsafe extern "C" fn(*const Sr3Poster, *mut u64, *mut c_int) -> c_int;
type PosterCloseFn = unsafe extern "C" fn(*mut Sr3Poster);

struct PosterApi {
    _library_handle: usize,
    abi_version: PosterAbiVersionFn,
    open: PosterOpenFn,
    post_immediate: PosterPostFn,
    rename: PosterRenameFn,
    flush: PosterFlushFn,
    skip_parent_open_files: PosterSkipParentFn,
    shim_settings: PosterSettingsFn,
    close: PosterCloseFn,
}

static POSTER_API: OnceLock<Option<PosterApi>> = OnceLock::new();

thread_local! {
    /// Internal filesystem work (poster setup, `/proc` inspection, and shutdown)
    /// must call the real libc operations without recursively posting itself.
    static BYPASS_DEPTH: Cell<u32> = const { Cell::new(0) };
}

struct BypassGuard;

impl BypassGuard {
    fn enter() -> Self {
        BYPASS_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
        Self
    }

    fn active() -> bool {
        BYPASS_DEPTH.with(|depth| depth.get() != 0)
    }
}

impl Drop for BypassGuard {
    fn drop(&mut self) {
        BYPASS_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

#[no_mangle]
pub extern "C" fn sr4p_shim_poster_worker_enter() {
    BYPASS_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
}

#[no_mangle]
pub extern "C" fn sr4p_shim_poster_worker_leave() {
    BYPASS_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
}

struct Remembered {
    path: PathBuf,
    last: Instant,
    clean: bool,
    rmflags: c_int,
}

#[derive(Clone, Debug)]
struct PendingPathEvent {
    path: PathBuf,
    rmflags: c_int,
    deadline: Instant,
}

#[derive(Default)]
struct PendingEvents {
    events: Vec<PendingPathEvent>,
    shutdown: bool,
}

impl PendingEvents {
    fn schedule(&mut self, path: PathBuf, rmflags: c_int, deadline: Instant) {
        self.events.retain(|event| event.path != path);
        self.events.push(PendingPathEvent { path, rmflags, deadline });
    }

    fn cancel_path(&mut self, path: &Path) -> bool {
        let before = self.events.len();
        self.events.retain(|event| event.path != path);
        self.events.len() != before
    }

    fn take_link_for_rename(&mut self, path: &Path) -> bool {
        let Some(index) = self
            .events
            .iter()
            .position(|event| event.path == path && event.rmflags == ANNOUNCE)
        else {
            return false;
        };
        self.events.remove(index);
        true
    }

    fn take_expired(&mut self, now: Instant) -> Vec<PendingPathEvent> {
        let mut expired = Vec::new();
        let mut pending = Vec::with_capacity(self.events.len());
        for event in self.events.drain(..) {
            if event.deadline <= now {
                expired.push(event);
            } else {
                pending.push(event);
            }
        }
        self.events = pending;
        expired
    }
}

struct EventCoalescer {
    pending: Mutex<PendingEvents>,
    changed: Condvar,
    worker: Mutex<Option<JoinHandle<()>>>,
}

static EVENT_COALESCER: OnceLock<EventCoalescer> = OnceLock::new();

fn event_coalescer() -> &'static EventCoalescer {
    EVENT_COALESCER.get_or_init(|| EventCoalescer {
        pending: Mutex::new(PendingEvents::default()),
        changed: Condvar::new(),
        worker: Mutex::new(None),
    })
}

#[derive(Default)]
struct ShimState {
    initialized: bool,
    disabled: bool,
    poster: usize,
    skip_parent_open_files: bool,
    parent_files: HashSet<PathBuf>,
    duped_fds: Vec<(c_int, c_int)>,
    remembered: Vec<Remembered>,
    min_interval: Duration,
    defer_to_exit: bool,
    cleanup_registered: bool,
    cleanup_ran: bool,
}

static STATE: OnceLock<Mutex<ShimState>> = OnceLock::new();

fn state() -> &'static Mutex<ShimState> {
    STATE.get_or_init(|| Mutex::new(ShimState::default()))
}

fn lock_state() -> MutexGuard<'static, ShimState> {
    state().lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn setup_exit() {
    let should_register = {
        let mut state = lock_state();
        if state.cleanup_registered {
            false
        } else {
            state.cleanup_registered = true;
            true
        }
    };
    if should_register {
        // SAFETY: the callback has C ABI, does not unwind, and is registered once.
        unsafe {
            libc::atexit(shim_exit_cleanup);
        }
    }
}

fn c_path(path: *const c_char) -> Option<PathBuf> {
    if path.is_null() {
        return None;
    }
    // SAFETY: libc entry points require their pathname arguments to be valid,
    // NUL-terminated strings for the duration of the call.
    let bytes = unsafe { CStr::from_ptr(path) }.to_bytes();
    Some(PathBuf::from(OsStr::from_bytes(bytes)))
}

fn path_cstring(path: &Path) -> Option<CString> {
    CString::new(path.as_os_str().as_bytes()).ok()
}

fn resolve_poster_config(name: &OsStr) -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME").ok_or_else(|| "HOME is not set".to_string())?;
    resolve_poster_config_under(&PathBuf::from(home).join(".config").join("sr4p"), name)
}

fn resolve_poster_config_under(config_root: &Path, name: &OsStr) -> Result<PathBuf, String> {
    let text = name.as_bytes();
    let requested = PathBuf::from(name);
    if text.is_empty()
        || text.contains(&b'\\')
        || text.contains(&0)
        || requested.is_absolute()
        || !requested
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        return Err("SR_POST_CONFIG must be a basename or config-root-relative path".to_string());
    }
    let root = config_root.to_path_buf();
    let root_real = std::fs::canonicalize(&root).map_err(|e| format!("{}: {e}", root.display()))?;
    let mut candidates = Vec::new();
    if requested.components().count() > 1 {
        candidates.push(root.join(&requested));
        if requested.extension().is_none() {
            candidates.push(root.join(format!("{}.conf", requested.to_string_lossy())));
        }
    } else {
        for dir in ["post", "cpost", ""] {
            let parent = if dir.is_empty() { root.clone() } else { root.join(dir) };
            candidates.push(parent.join(&requested));
            if requested.extension().is_none() {
                candidates.push(parent.join(format!("{}.conf", requested.to_string_lossy())));
            }
        }
    }

    for candidate in candidates {
        if !candidate.is_file() {
            continue;
        }
        let canonical = std::fs::canonicalize(&candidate).map_err(|e| format!("{}: {e}", candidate.display()))?;
        if canonical.starts_with(&root_real) {
            return Ok(canonical);
        }
    }
    Err(format!("poster config {:?} was not found under {}", name, root.display()))
}

fn parent_open_files() -> HashSet<PathBuf> {
    let mut paths = HashSet::new();
    let parent_fd_dir = PathBuf::from(format!("/proc/{}/fd", unsafe { libc::getppid() }));
    let Ok(entries) = std::fs::read_dir(parent_fd_dir) else {
        return paths;
    };
    for entry in entries.flatten() {
        let Ok(path) = std::fs::read_link(entry.path()) else {
            continue;
        };
        if !path.is_absolute() || path.starts_with("/dev") || path.starts_with("/proc") {
            continue;
        }
        paths.insert(path);
    }
    paths
}

fn load_poster_symbol<T: Copy>(handle: *mut c_void, name: &str) -> Option<T> {
    let name = CString::new(name).ok()?;
    // SAFETY: the symbol name is NUL-terminated and `handle` is a live dlopen handle.
    let address = unsafe { libc::dlsym(handle, name.as_ptr()) };
    if address.is_null() {
        return None;
    }
    // SAFETY: callers request the exact C function-pointer type for each ABI symbol.
    Some(unsafe { mem::transmute_copy::<*mut c_void, T>(&address) })
}

fn poster_api() -> Option<&'static PosterApi> {
    POSTER_API
        .get_or_init(|| {
            let _bypass = BypassGuard::enter();
            let mut handle = ptr::null_mut();
            for name in ["libsr4p_post.so.0", "libsr4p_post.so"] {
                let name = CString::new(name).expect("static library name has no NUL bytes");
                // SAFETY: valid library name; the handle is retained for process lifetime.
                handle = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
                if !handle.is_null() {
                    break;
                }
            }
            if handle.is_null() {
                return None;
            }

            let api = PosterApi {
                _library_handle: handle as usize,
                abi_version: load_poster_symbol(handle, "sr4p_poster_abi_version")?,
                open: load_poster_symbol(handle, "sr4p_poster_open")?,
                post_immediate: load_poster_symbol(handle, "sr4p_poster_post_immediate")?,
                rename: load_poster_symbol(handle, "sr4p_poster_rename_report")?,
                flush: load_poster_symbol(handle, "sr4p_poster_flush")?,
                skip_parent_open_files: load_poster_symbol(handle, "sr4p_poster_skip_parent_open_files")?,
                shim_settings: load_poster_symbol(handle, "sr4p_poster_shim_settings")?,
                close: load_poster_symbol(handle, "sr4p_poster_close")?,
            };
            // SAFETY: the loaded function pointer has the exact public ABI signature.
            if unsafe { (api.abi_version)() } != POSTER_ABI_VERSION {
                return None;
            }
            Some(api)
        })
        .as_ref()
}

fn initialize() {
    let _bypass = BypassGuard::enter();
    setup_exit();
    let mut state = lock_state();
    if state.initialized {
        return;
    }
    state.min_interval = Duration::from_secs(5);

    let Some(config_name) = std::env::var_os("SR_POST_CONFIG") else {
        return;
    };
    state.initialized = true;
    let config_path = match resolve_poster_config(&config_name) {
        Ok(path) => path,
        Err(error) => {
            state.disabled = true;
            eprintln!("sr4p-shim: {error}");
            return;
        }
    };
    let Some(config_name) = config_path.file_name() else {
        state.disabled = true;
        eprintln!("sr4p-shim: resolved poster config has no basename");
        return;
    };
    let Ok(config_c) = CString::new(config_name.as_bytes()) else {
        state.disabled = true;
        eprintln!("sr4p-shim: poster config basename contains NUL");
        return;
    };
    shim_debug("loading poster ABI");
    let Some(api) = poster_api() else {
        state.disabled = true;
        eprintln!("sr4p-shim: cannot load a compatible libsr4p_post.so.0");
        return;
    };

    shim_debug("opening poster session");
    let mut error = [0 as c_char; ERROR_CAPACITY];
    // SAFETY: the config string and writable error buffer remain valid for the call.
    let poster = unsafe { (api.open)(config_c.as_ptr(), error.as_mut_ptr(), error.len()) };
    if poster.is_null() {
        state.disabled = true;
        eprintln!("sr4p-shim: cannot open poster: {}", error_string(&error));
        return;
    }
    shim_debug("poster session opened");
    state.poster = poster as usize;
    // SAFETY: `poster` is a live handle returned by sr4p_poster_open and both
    // output pointers point to initialized writable storage.
    unsafe {
        let mut interval_nanos = 5_000_000_000_u64;
        let mut defer = 0;
        if (api.shim_settings)(poster, &mut interval_nanos, &mut defer) == 0 {
            state.min_interval = Duration::from_nanos(interval_nanos);
            state.defer_to_exit = defer != 0;
        }
        state.skip_parent_open_files = (api.skip_parent_open_files)(poster) > 0;
    }
    if state.skip_parent_open_files {
        state.parent_files = parent_open_files();
    }
}

fn error_string(buffer: &[c_char]) -> String {
    // SAFETY: the initialized error buffer is NUL-terminated by the poster ABI.
    unsafe { CStr::from_ptr(buffer.as_ptr()) }.to_string_lossy().into_owned()
}

fn fd_path(fd: c_int) -> Option<PathBuf> {
    let target = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?;
    if !target.is_absolute() {
        return None;
    }
    std::fs::canonicalize(target).ok()
}

fn is_internal_path(path: &Path) -> bool {
    path.starts_with("/dev") || path.starts_with("/proc")
}

fn absolute_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        return path.to_path_buf();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(path))
        .unwrap_or_else(|_| path.to_path_buf())
}

fn is_remembered_or_parent(path: &Path, rmflags: c_int) -> bool {
    initialize();
    let mut state = lock_state();
    if state.disabled || state.poster == 0 {
        return true;
    }
    if state.skip_parent_open_files && state.parent_files.contains(path) {
        return true;
    }

    let now = Instant::now();
    let min_interval = state.min_interval;
    let defer_to_exit = state.defer_to_exit;
    if let Some(item) = state.remembered.iter_mut().find(|item| item.path == path) {
        if now.duration_since(item.last) < min_interval {
            item.clean = false;
            item.rmflags = rmflags;
            return true;
        }
        item.last = now;
        item.rmflags = rmflags;
        item.clean = !defer_to_exit;
        return false;
    }
    state.remembered.push(Remembered {
        path: path.to_path_buf(),
        last: now,
        clean: !defer_to_exit,
        rmflags,
    });
    false
}

fn ensure_event_coalescer_worker() -> bool {
    let coalescer = event_coalescer();
    let mut worker = coalescer.worker.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if worker.is_some() {
        return true;
    }
    if coalescer
        .pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .shutdown
    {
        return false;
    }

    match thread::Builder::new().name("sr4p-shim-events".to_string()).spawn(|| {
        let _bypass = BypassGuard::enter();
        event_coalescer_worker();
    }) {
        Ok(handle) => {
            *worker = Some(handle);
            true
        }
        Err(error) => {
            eprintln!("sr4p-shim: cannot start event coalescer: {error}");
            false
        }
    }
}

fn queue_path_event(path: PathBuf, rmflags: c_int) -> bool {
    if !ensure_event_coalescer_worker() {
        return false;
    }
    let coalescer = event_coalescer();
    let mut pending = coalescer.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if pending.shutdown {
        return false;
    }
    pending.schedule(path, rmflags, Instant::now() + EVENT_COALESCE_WINDOW);
    coalescer.changed.notify_one();
    true
}

fn pending_link_for_rename(path: &Path) -> bool {
    let coalescer = event_coalescer();
    let mut pending = coalescer.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let matched = pending.take_link_for_rename(path);
    if matched {
        coalescer.changed.notify_one();
    }
    matched
}

fn cancel_pending_path(path: &Path) {
    let coalescer = event_coalescer();
    let mut pending = coalescer.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if pending.cancel_path(path) {
        coalescer.changed.notify_one();
    }
}

fn event_coalescer_worker() {
    let coalescer = event_coalescer();
    loop {
        let (events, should_exit) = {
            let mut pending = coalescer.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if pending.shutdown {
                    break (std::mem::take(&mut pending.events), true);
                }

                let now = Instant::now();
                let expired = pending.take_expired(now);
                if !expired.is_empty() {
                    break (expired, false);
                }

                let timeout = pending
                    .events
                    .iter()
                    .map(|event| event.deadline.saturating_duration_since(now))
                    .min();
                if let Some(timeout) = timeout {
                    let result = coalescer.changed.wait_timeout(pending, timeout);
                    pending = result.unwrap_or_else(std::sync::PoisonError::into_inner).0;
                } else {
                    pending = coalescer
                        .changed
                        .wait(pending)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            }
        };

        for event in events {
            post_path_impl(&event.path, event.rmflags, false);
        }
        if should_exit {
            return;
        }
    }
}

fn stop_event_coalescer() {
    let coalescer = event_coalescer();
    {
        let mut pending = coalescer.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        pending.shutdown = true;
        coalescer.changed.notify_all();
    }
    let worker = coalescer
        .worker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(worker) = worker {
        if worker.join().is_err() {
            eprintln!("sr4p-shim: event coalescer worker panicked");
        }
    }
}

fn post_path_impl(path: &Path, rmflags: c_int, force: bool) {
    if is_internal_path(path) || (!force && is_remembered_or_parent(path, rmflags)) {
        return;
    }
    let _bypass = BypassGuard::enter();
    let Some(api) = poster_api() else {
        return;
    };
    let state = lock_state();
    if state.disabled || state.poster == 0 || (state.defer_to_exit && !force) {
        return;
    }
    let poster = state.poster as *mut Sr3Poster;
    let Some(path_c) = path_cstring(path) else {
        return;
    };
    let mut error = [0 as c_char; ERROR_CAPACITY];
    let mut published = 0_usize;
    let operation = if rmflags == 2 {
        REMOVE_DIRECTORY
    } else if rmflags != 0 {
        REMOVE_FILE
    } else {
        ANNOUNCE
    };
    // SAFETY: poster is a live handle protected by the global mutex and both
    // C strings and the count output remain valid until the poster call returns.
    let result = unsafe {
        (api.post_immediate)(
            poster,
            path_c.as_ptr(),
            operation,
            error.as_mut_ptr(),
            error.len(),
            &mut published,
        )
    };
    if result != 0 {
        eprintln!("sr4p-shim: posting {} failed: {}", path.display(), error_string(&error));
    } else if published > 0 {
        let kind = if rmflags != 0 {
            "remove"
        } else {
            match std::fs::symlink_metadata(path) {
                Ok(metadata) if metadata.file_type().is_symlink() => "link",
                Ok(metadata) if metadata.is_dir() => "directory",
                _ => "sha512",
            }
        };
        debug_post_event(kind, published);
    }
}

fn debug_post_event(kind: &str, count: usize) {
    if std::env::var("SR_SHIMDEBUG")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0)
        > 0
    {
        eprintln!("SR4P_SHIM_EVENT kind={kind} count={count}");
    }
}

fn shim_debug(message: &str) {
    if std::env::var("SR_SHIMDEBUG")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0)
        > 0
    {
        eprintln!("SR4P_SHIM_DEBUG {message}");
    }
}

fn post_path(path: &Path, rmflags: c_int) {
    let path = absolute_path(path);
    if is_internal_path(&path) {
        return;
    }

    initialize();
    {
        let state = lock_state();
        if state.disabled || state.poster == 0 {
            return;
        }
    }

    let is_symlink_announcement = if rmflags == ANNOUNCE {
        let _bypass = BypassGuard::enter();
        std::fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.file_type().is_symlink())
    } else {
        false
    };

    if rmflags == REMOVE_FILE || is_symlink_announcement {
        if queue_path_event(path.clone(), rmflags) {
            return;
        }
    } else {
        cancel_pending_path(&path);
    }

    post_path_impl(&path, rmflags, false);
}

fn post_path_force(path: &Path, rmflags: c_int) {
    post_path_impl(&absolute_path(path), rmflags, true);
}

fn post_rename(old_path: &Path, new_path: &Path, is_link: bool, coalesced_link: bool) -> bool {
    initialize();
    let _bypass = BypassGuard::enter();
    let Some(api) = poster_api() else {
        return false;
    };
    let state = lock_state();
    if state.disabled || state.poster == 0 {
        return false;
    }
    let (Some(old_c), Some(new_c)) = (path_cstring(old_path), path_cstring(new_path)) else {
        return false;
    };
    let mut error = [0 as c_char; ERROR_CAPACITY];
    let mut published = 0_usize;
    // SAFETY: the poster handle is live under the state mutex and the paths
    // remain valid C strings for the duration of the call.
    let result = unsafe {
        (api.rename)(
            state.poster as *mut Sr3Poster,
            old_c.as_ptr(),
            new_c.as_ptr(),
            c_int::from(is_link),
            error.as_mut_ptr(),
            error.len(),
            &mut published,
        )
    };
    if result != 0 {
        eprintln!("sr4p-shim: rename/link posting failed: {}", error_string(&error));
        false
    } else if published > 0 {
        if is_link {
            debug_post_event("hlink", published);
        } else if coalesced_link {
            debug_post_event("link+rename", published);
        } else {
            debug_post_event("rename", published);
        }
        true
    } else {
        false
    }
}

fn post_after_success(path: *const c_char, status: c_int, rmflags: c_int) {
    if status != 0 {
        return;
    }
    let Some(path) = c_path(path) else {
        return;
    };
    let _bypass = BypassGuard::enter();
    let metadata = std::fs::symlink_metadata(&path);
    if let Ok(metadata) = metadata {
        let kind = metadata.file_type();
        if !(kind.is_file() || kind.is_dir() || kind.is_symlink()) {
            return;
        }
    } else if rmflags == 0 {
        return;
    }
    post_path(&path, rmflags);
}

fn path_at(dirfd: c_int, path: *const c_char) -> Option<PathBuf> {
    let path = c_path(path)?;
    if path.is_absolute() {
        return Some(path);
    }
    if dirfd == libc::AT_FDCWD {
        return std::env::current_dir().ok().map(|cwd| cwd.join(path));
    }
    let dir = std::fs::read_link(format!("/proc/self/fd/{dirfd}")).ok()?;
    Some(dir.join(path))
}

fn consume_duped(fd: c_int) -> bool {
    let mut state = lock_state();
    if let Some(index) = state.duped_fds.iter().position(|(a, b)| *a == fd || *b == fd) {
        state.duped_fds.remove(index);
        true
    } else {
        false
    }
}

fn record_duped(oldfd: c_int, newfd: c_int) {
    lock_state().duped_fds.push((oldfd, newfd));
}

fn real_path_from_fd(fd: c_int) -> Option<PathBuf> {
    fd_path(fd)
}

macro_rules! real_fn {
    ($getter:ident, $slot:ident, $ty:ty, $symbol:literal) => {
        static $slot: OnceLock<usize> = OnceLock::new();
        fn $getter() -> $ty {
            let address = *$slot.get_or_init(|| {
                let _bypass = BypassGuard::enter();
                let name = concat!($symbol, "\0");
                // SAFETY: name is NUL-terminated and RTLD_NEXT asks the loader
                // for the next implementation after this interposer.
                let symbol = unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr().cast()) };
                if symbol.is_null() {
                    std::process::abort();
                }
                symbol as usize
            });
            // SAFETY: each macro invocation uses the exact libc signature for
            // the named symbol, and the loader returned that symbol's address.
            unsafe { mem::transmute::<usize, $ty>(address) }
        }
    };
}

type CloseFn = unsafe extern "C" fn(c_int) -> c_int;
type FcloseFn = unsafe extern "C" fn(*mut libc::FILE) -> c_int;
type FopenFn = unsafe extern "C" fn(*const c_char, *const c_char) -> *mut libc::FILE;
type TruncateFn = unsafe extern "C" fn(*const c_char, off_t) -> c_int;
type MkdirFn = unsafe extern "C" fn(*const c_char, mode_t) -> c_int;
type MkdiratFn = unsafe extern "C" fn(c_int, *const c_char, mode_t) -> c_int;
type RmdirFn = unsafe extern "C" fn(*const c_char) -> c_int;
type RemoveFn = unsafe extern "C" fn(*const c_char) -> c_int;
type SymlinkFn = unsafe extern "C" fn(*const c_char, *const c_char) -> c_int;
type SymlinkatFn = unsafe extern "C" fn(*const c_char, c_int, *const c_char) -> c_int;
type UnlinkFn = unsafe extern "C" fn(*const c_char) -> c_int;
type UnlinkatFn = unsafe extern "C" fn(c_int, *const c_char, c_int) -> c_int;
type RenameFn = unsafe extern "C" fn(*const c_char, *const c_char) -> c_int;
type RenameatFn = unsafe extern "C" fn(c_int, *const c_char, c_int, *const c_char) -> c_int;
type Renameat2Fn = unsafe extern "C" fn(c_int, *const c_char, c_int, *const c_char, c_uint) -> c_int;
type LinkFn = unsafe extern "C" fn(*const c_char, *const c_char) -> c_int;
type LinkatFn = unsafe extern "C" fn(c_int, *const c_char, c_int, *const c_char, c_int) -> c_int;
type Dup2Fn = unsafe extern "C" fn(c_int, c_int) -> c_int;
type Dup3Fn = unsafe extern "C" fn(c_int, c_int, c_int) -> c_int;
type ForkFn = unsafe extern "C" fn() -> libc::pid_t;
type SendfileFn = unsafe extern "C" fn(c_int, c_int, *mut off_t, size_t) -> ssize_t;

real_fn!(real_close, CLOSE_SLOT, CloseFn, "close");
real_fn!(real_fclose, FCLOSE_SLOT, FcloseFn, "fclose");
real_fn!(real_fopen, FOPEN_SLOT, FopenFn, "fopen");
real_fn!(real_truncate, TRUNCATE_SLOT, TruncateFn, "truncate");
real_fn!(real_mkdir, MKDIR_SLOT, MkdirFn, "mkdir");
real_fn!(real_mkdirat, MKDIRAT_SLOT, MkdiratFn, "mkdirat");
real_fn!(real_rmdir, RMDIR_SLOT, RmdirFn, "rmdir");
real_fn!(real_remove, REMOVE_SLOT, RemoveFn, "remove");
real_fn!(real_symlink, SYMLINK_SLOT, SymlinkFn, "symlink");
real_fn!(real_symlinkat, SYMLINKAT_SLOT, SymlinkatFn, "symlinkat");
real_fn!(real_unlink, UNLINK_SLOT, UnlinkFn, "unlink");
real_fn!(real_unlinkat, UNLINKAT_SLOT, UnlinkatFn, "unlinkat");
real_fn!(real_rename, RENAME_SLOT, RenameFn, "rename");
real_fn!(real_renameat, RENAMEAT_SLOT, RenameatFn, "renameat");
real_fn!(real_renameat2, RENAMEAT2_SLOT, Renameat2Fn, "renameat2");
real_fn!(real_link, LINK_SLOT, LinkFn, "link");
real_fn!(real_linkat, LINKAT_SLOT, LinkatFn, "linkat");
real_fn!(real_dup2, DUP2_SLOT, Dup2Fn, "dup2");
real_fn!(real_dup3, DUP3_SLOT, Dup3Fn, "dup3");
real_fn!(real_fork, FORK_SLOT, ForkFn, "fork");
real_fn!(real_sendfile, SENDFILE_SLOT, SendfileFn, "sendfile");

/// Interposes libc `truncate`.
///
/// # Safety
/// `path` must satisfy the libc `truncate` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn truncate(path: *const c_char, length: off_t) -> c_int {
    if BypassGuard::active() {
        // SAFETY: this wrapper has the libc truncate signature.
        return unsafe { real_truncate()(path, length) };
    }
    setup_exit();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_truncate()(path, length) };
    let saved_errno = errno_value();
    if status == 0 {
        let _bypass = BypassGuard::enter();
        if let Some(path) = c_path(path) {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `mkdir`.
///
/// # Safety
/// `path` must satisfy the libc `mkdir` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn mkdir(path: *const c_char, mode: mode_t) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_mkdir()(path, mode) };
    }
    setup_exit();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_mkdir()(path, mode) };
    let saved_errno = errno_value();
    post_after_success(path, status, 0);
    set_errno(saved_errno);
    status
}

/// Interposes libc `mkdirat`.
///
/// # Safety
/// `path` must satisfy the libc `mkdirat` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn mkdirat(dirfd: c_int, path: *const c_char, mode: mode_t) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_mkdirat()(dirfd, path, mode) };
    }
    setup_exit();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_mkdirat()(dirfd, path, mode) };
    let saved_errno = errno_value();
    if status == 0 {
        let _bypass = BypassGuard::enter();
        if let Some(path) = path_at(dirfd, path) {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `rmdir`.
///
/// # Safety
/// `path` must satisfy the libc `rmdir` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn rmdir(path: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_rmdir()(path) };
    }
    setup_exit();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_rmdir()(path) };
    let saved_errno = errno_value();
    post_after_success(path, status, 2);
    set_errno(saved_errno);
    status
}

/// Interposes libc `remove`.
///
/// # Safety
/// `path` must satisfy the libc `remove` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn remove(path: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_remove()(path) };
    }
    setup_exit();
    initialize();
    let _bypass = BypassGuard::enter();
    let is_dir = c_path(path)
        .and_then(|path| std::fs::symlink_metadata(path).ok())
        .is_some_and(|metadata| metadata.file_type().is_dir());
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_remove()(path) };
    let saved_errno = errno_value();
    if status == 0 {
        if let Some(path) = c_path(path) {
            post_path(&path, if is_dir { 2 } else { 1 });
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `symlink`.
///
/// # Safety
/// Both pointers must satisfy the libc `symlink` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn symlink(target: *const c_char, linkpath: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_symlink()(target, linkpath) };
    }
    setup_exit();
    initialize();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_symlink()(target, linkpath) };
    let saved_errno = errno_value();
    post_after_success(linkpath, status, 0);
    set_errno(saved_errno);
    status
}

/// Interposes libc `symlinkat`.
///
/// # Safety
/// Both pointers must satisfy the libc `symlinkat` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn symlinkat(target: *const c_char, dirfd: c_int, linkpath: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_symlinkat()(target, dirfd, linkpath) };
    }
    setup_exit();
    initialize();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_symlinkat()(target, dirfd, linkpath) };
    let saved_errno = errno_value();
    if status == 0 {
        let _bypass = BypassGuard::enter();
        if let Some(path) = path_at(dirfd, linkpath) {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `unlink`.
///
/// # Safety
/// `path` must satisfy the libc `unlink` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn unlink(path: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_unlink()(path) };
    }
    setup_exit();
    initialize();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_unlink()(path) };
    let saved_errno = errno_value();
    post_after_success(path, status, 1);
    set_errno(saved_errno);
    status
}

/// Interposes libc `unlinkat`.
///
/// # Safety
/// `path` must satisfy the libc `unlinkat` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn unlinkat(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_unlinkat()(dirfd, path, flags) };
    }
    setup_exit();
    initialize();
    let _bypass = BypassGuard::enter();
    let is_dir = path_at(dirfd, path)
        .and_then(|path| std::fs::symlink_metadata(path).ok())
        .is_some_and(|metadata| metadata.file_type().is_dir());
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_unlinkat()(dirfd, path, flags) };
    let saved_errno = errno_value();
    if status == 0 {
        if let Some(path) = path_at(dirfd, path) {
            post_path(&path, if is_dir || flags & libc::AT_REMOVEDIR != 0 { 2 } else { 1 });
        }
    }
    set_errno(saved_errno);
    status
}

fn do_renameat(
    olddirfd: c_int,
    oldpath: *const c_char,
    newdirfd: c_int,
    newpath: *const c_char,
    flags: c_uint,
    is_link: bool,
) -> c_int {
    setup_exit();
    let _bypass = BypassGuard::enter();
    let status = if is_link {
        // SAFETY: paths retain their original bytes; the FFI call only borrows
        // them until the hard-link operation completes.
        unsafe {
            if flags == 0 && olddirfd == libc::AT_FDCWD && newdirfd == libc::AT_FDCWD {
                real_link()(oldpath, newpath)
            } else {
                real_linkat()(olddirfd, oldpath, newdirfd, newpath, flags as c_int)
            }
        }
    } else {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        unsafe { real_renameat2()(olddirfd, oldpath, newdirfd, newpath, flags) }
    };
    let saved_errno = errno_value();
    if status == 0 {
        initialize();
        if let (Some(old_abs), Some(new_abs)) = (path_at(olddirfd, oldpath), path_at(newdirfd, newpath)) {
            let coalesced_link = !is_link && pending_link_for_rename(&old_abs);
            let posted = post_rename(&old_abs, &new_abs, is_link, coalesced_link);
            if coalesced_link && !posted {
                // If the combined rename advertisement could not be published,
                // retain the final symlink state rather than losing the event.
                post_path(&new_abs, ANNOUNCE);
            }
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `rename`.
///
/// # Safety
/// Both pointers must satisfy the libc `rename` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn rename(oldpath: *const c_char, newpath: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_rename()(oldpath, newpath) };
    }
    do_renameat(libc::AT_FDCWD, oldpath, libc::AT_FDCWD, newpath, 0, false)
}

/// Interposes libc `renameat`.
///
/// # Safety
/// Both pointers must satisfy the libc `renameat` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn renameat(olddirfd: c_int, oldpath: *const c_char, newdirfd: c_int, newpath: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_renameat()(olddirfd, oldpath, newdirfd, newpath) };
    }
    do_renameat(olddirfd, oldpath, newdirfd, newpath, 0, false)
}

/// Interposes libc `renameat2`.
///
/// # Safety
/// Both pointers must satisfy the libc `renameat2` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn renameat2(
    olddirfd: c_int,
    oldpath: *const c_char,
    newdirfd: c_int,
    newpath: *const c_char,
    flags: c_uint,
) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_renameat2()(olddirfd, oldpath, newdirfd, newpath, flags) };
    }
    do_renameat(olddirfd, oldpath, newdirfd, newpath, flags, false)
}

/// Interposes libc `link`.
///
/// # Safety
/// Both pointers must satisfy the libc `link` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn link(oldpath: *const c_char, newpath: *const c_char) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_link()(oldpath, newpath) };
    }
    do_renameat(libc::AT_FDCWD, oldpath, libc::AT_FDCWD, newpath, 0, true)
}

/// Interposes libc `linkat`.
///
/// # Safety
/// Both pointers must satisfy the libc `linkat` pathname contract.
#[no_mangle]
pub unsafe extern "C" fn linkat(
    olddirfd: c_int,
    oldpath: *const c_char,
    newdirfd: c_int,
    newpath: *const c_char,
    flags: c_int,
) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_linkat()(olddirfd, oldpath, newdirfd, newpath, flags) };
    }
    do_renameat(olddirfd, oldpath, newdirfd, newpath, flags as c_uint, true)
}

/// Interposes libc `dup2`.
///
/// # Safety
/// The descriptor arguments must satisfy the libc `dup2` contract.
#[no_mangle]
pub unsafe extern "C" fn dup2(oldfd: c_int, newfd: c_int) -> c_int {
    if BypassGuard::active() || oldfd == newfd {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_dup2()(oldfd, newfd) };
    }
    let source_path = {
        let _bypass = BypassGuard::enter();
        // SAFETY: F_GETFL takes no third argument.
        let source_flags = unsafe { libc::fcntl(oldfd, libc::F_GETFL) };
        if source_flags == -1 || source_flags & libc::O_ACCMODE == libc::O_RDONLY {
            None
        } else {
            real_path_from_fd(oldfd)
        }
    };
    let Some(source_path) = source_path else {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_dup2()(oldfd, newfd) };
    };
    // Match the C shim: close an occupied destination through the interposer
    // before replacing it, so its final close can be posted.
    // SAFETY: close is our exported wrapper and receives a valid integer fd.
    let dest_is_open = {
        let _bypass = BypassGuard::enter();
        // SAFETY: F_GETFD takes no third argument.
        unsafe { libc::fcntl(newfd, libc::F_GETFD) != -1 }
    };
    if dest_is_open {
        unsafe { close(newfd) };
    }
    if is_internal_path(&source_path) {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_dup2()(oldfd, newfd) };
    }
    initialize();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_dup2()(oldfd, newfd) };
    let saved_errno = errno_value();
    if status != -1 {
        record_duped(oldfd, newfd);
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `dup3`.
///
/// # Safety
/// The descriptor arguments must satisfy the libc `dup3` contract.
#[no_mangle]
pub unsafe extern "C" fn dup3(oldfd: c_int, newfd: c_int, flags: c_int) -> c_int {
    if BypassGuard::active() || oldfd == newfd {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_dup3()(oldfd, newfd, flags) };
    }
    setup_exit();
    if std::env::var_os("SR_POST_READS").is_some() {
        initialize();
    }
    // Preserve the C shim's destination replacement handling.
    let dest_path = {
        let _bypass = BypassGuard::enter();
        // SAFETY: F_GETFL takes no third argument.
        let dest_flags = unsafe { libc::fcntl(newfd, libc::F_GETFL) };
        if dest_flags == -1 || dest_flags & libc::O_ACCMODE == libc::O_RDONLY {
            None
        } else {
            real_path_from_fd(newfd)
        }
    };
    let Some(dest_path) = dest_path else {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_dup3()(oldfd, newfd, flags) };
    };
    let dest_is_open = {
        let _bypass = BypassGuard::enter();
        // SAFETY: F_GETFD takes no third argument.
        unsafe { libc::fcntl(newfd, libc::F_GETFD) != -1 }
    };
    if dest_is_open {
        unsafe { close(newfd) };
    }
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let status = unsafe { real_dup3()(oldfd, newfd, flags) };
    let saved_errno = errno_value();
    if status != -1 {
        record_duped(oldfd, newfd);
        post_path(&dest_path, 0);
    }
    set_errno(saved_errno);
    status
}

/// Interposes `fork` so a child does not reuse the parent's poster worker handle.
///
/// # Safety
/// This function has the standard libc `fork` requirements and return semantics.
#[no_mangle]
pub unsafe extern "C" fn fork() -> libc::pid_t {
    if BypassGuard::active() {
        // SAFETY: forwards directly to libc when the shim itself is in internal work.
        return unsafe { real_fork()() };
    }
    setup_exit();
    let mut state = lock_state();
    // SAFETY: fork has no arguments.
    let result = unsafe { real_fork()() };
    let saved_errno = errno_value();
    if result == 0 && state.poster != 0 {
        // The worker thread and its receive end do not exist in the child. Drop
        // the copied opaque handle without calling into it; the child will open
        // its own poster session on its next event.
        state.poster = 0;
        state.initialized = false;
        state.cleanup_ran = false;
    }
    drop(state);
    set_errno(saved_errno);
    result
}

/// Interposes libc `sendfile`.
///
/// # Safety
/// `offset` must satisfy the libc `sendfile` contract.
#[no_mangle]
pub unsafe extern "C" fn sendfile(out_fd: c_int, in_fd: c_int, offset: *mut off_t, count: size_t) -> ssize_t {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_sendfile()(out_fd, in_fd, offset, count) };
    }
    setup_exit();
    // SAFETY: forwards the caller's arguments unchanged to libc.
    let result = unsafe { real_sendfile()(out_fd, in_fd, offset, count) };
    let saved_errno = errno_value();
    if result != -1 {
        let path = {
            let _bypass = BypassGuard::enter();
            fd_path(out_fd)
        };
        if let Some(path) = path {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    result
}

fn raw_close_fd(fd: c_int) -> c_int {
    #[cfg(target_arch = "x86_64")]
    let result: c_long = {
        let result: c_long;
        // SAFETY: Linux x86_64 syscall ABI uses rax for the number and rdi for
        // close's sole argument; this bypass path handles dlsym recursion.
        unsafe {
            core::arch::asm!(
                "syscall",
                inlateout("rax") libc::SYS_close as c_long => result,
                in("rdi") fd as c_long,
                lateout("rcx") _,
                lateout("r11") _,
                options(nostack)
            );
        }
        result
    };
    #[cfg(target_arch = "aarch64")]
    let result: c_long = {
        let result: c_long;
        // SAFETY: Linux aarch64 syscall ABI uses x8 for the number and x0 for
        // close's sole argument; this bypass path handles dlsym recursion.
        unsafe {
            core::arch::asm!(
                "svc #0",
                in("x8") libc::SYS_close as c_long,
                inlateout("x0") fd as c_long => result,
                options(nostack)
            );
        }
        result
    };
    if (-4095..0).contains(&result) {
        set_errno((-result) as c_int);
        -1
    } else {
        result as c_int
    }
}

/// Interposes libc `close`.
///
/// # Safety
/// `fd` must satisfy the libc `close` contract.
#[no_mangle]
pub unsafe extern "C" fn close(fd: c_int) -> c_int {
    if BypassGuard::active() {
        if CLOSE_SLOT.get().is_none() {
            return raw_close_fd(fd);
        }
        // SAFETY: forwards the caller's arguments unchanged to libc.
        return unsafe { real_close()(fd) };
    }
    setup_exit();
    if std::env::var_os("SR_POST_READS").is_some() {
        initialize();
    }
    let _bypass = BypassGuard::enter();
    // SAFETY: F_GETFL takes no third argument.
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if fd_flags == -1 || consume_duped(fd) || fd_flags & libc::O_ACCMODE == libc::O_RDONLY {
        // SAFETY: forwards the caller's argument unchanged to libc.
        return unsafe { real_close()(fd) };
    }
    let path = fd_path(fd);
    if std::env::var_os("SR_POST_READS").is_none() {
        if path.as_deref().is_some_and(|path| !is_internal_path(path)) {
            initialize();
        }
    }
    // SAFETY: forwards the caller's argument unchanged to libc.
    let status = unsafe { real_close()(fd) };
    let saved_errno = errno_value();
    if status == 0 {
        if let Some(path) = path {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `fclose`.
///
/// # Safety
/// `stream` must be a live stream which has not already been closed.
#[no_mangle]
pub unsafe extern "C" fn fclose(stream: *mut libc::FILE) -> c_int {
    if BypassGuard::active() {
        // SAFETY: forwards the caller's argument unchanged to libc.
        return unsafe { real_fclose()(stream) };
    }
    setup_exit();
    if std::env::var_os("SR_POST_READS").is_some() {
        initialize();
    }
    let _bypass = BypassGuard::enter();
    // SAFETY: fileno requires a live FILE pointer supplied by the caller.
    let fd = unsafe { libc::fileno(stream) };
    if fd == -1 || consume_duped(fd) {
        // SAFETY: forwards the caller's argument unchanged to libc.
        return unsafe { real_fclose()(stream) };
    }
    // SAFETY: F_GETFL takes no third argument.
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if fd_flags == -1 || fd_flags & libc::O_ACCMODE == libc::O_RDONLY {
        // SAFETY: forwards the caller's argument unchanged to libc.
        return unsafe { real_fclose()(stream) };
    }
    let path = fd_path(fd);
    if std::env::var_os("SR_POST_READS").is_none() {
        if path.as_deref().is_some_and(|path| !is_internal_path(path)) {
            initialize();
        }
    }
    // SAFETY: forwards the caller's live FILE pointer to libc.
    let status = unsafe { real_fclose()(stream) };
    let saved_errno = errno_value();
    if status == 0 {
        if let Some(path) = path {
            post_path(&path, 0);
        }
    }
    set_errno(saved_errno);
    status
}

/// Interposes libc `fopen`.
///
/// # Safety
/// `path` and `mode` must satisfy the libc `fopen` contract.
#[no_mangle]
pub unsafe extern "C" fn fopen(path: *const c_char, mode: *const c_char) -> *mut libc::FILE {
    if !BypassGuard::active() {
        setup_exit();
        if std::env::var_os("SR_POST_READS").is_some() {
            initialize();
        }
    }
    // SAFETY: forwards the caller's arguments unchanged to libc.
    unsafe { real_fopen()(path, mode) }
}

fn errno_value() -> c_int {
    // SAFETY: __errno_location returns this thread's writable errno slot.
    unsafe { *libc::__errno_location() }
}

fn set_errno(value: c_int) {
    // SAFETY: __errno_location returns this thread's writable errno slot.
    unsafe { *libc::__errno_location() = value };
}

fn exit_cleanup() {
    let _bypass = BypassGuard::enter();
    {
        let mut state = lock_state();
        if state.cleanup_ran || state.disabled {
            return;
        }
        state.cleanup_ran = true;
    }
    if std::env::var_os("SR_POST_CONFIG").is_none() {
        return;
    }

    if let Ok(entries) = std::fs::read_dir("/proc/self/fd") {
        for entry in entries.flatten() {
            let Ok(fd) = entry.file_name().to_string_lossy().parse::<c_int>() else {
                continue;
            };
            if fd == 2 {
                continue;
            }
            // SAFETY: F_GETFL takes no third argument.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags == -1 || flags & libc::O_ACCMODE == libc::O_RDONLY {
                continue;
            }
            // SAFETY: fstat writes to a fully initialized, correctly aligned struct.
            let mut stat: libc::stat = unsafe { mem::zeroed() };
            // SAFETY: `stat` is a valid writable output pointer.
            if unsafe { libc::fstat(fd, &mut stat) } == -1 || stat.st_mode & libc::S_IFMT != libc::S_IFREG {
                continue;
            }
            let Some(path) = fd_path(fd) else {
                continue;
            };
            if is_internal_path(&path) || is_parent_file(&path) {
                continue;
            }
            // SAFETY: fsync accepts an open file descriptor.
            unsafe {
                libc::fsync(fd);
            }
            post_path(&path, 0);
        }
    }

    stop_event_coalescer();

    let remembered = {
        let mut state = lock_state();
        mem::take(&mut state.remembered)
    };
    for item in remembered {
        if !lock_state().defer_to_exit && item.clean {
            continue;
        }
        let event = if item.rmflags == 2 {
            2
        } else if item.rmflags != 0 || std::fs::symlink_metadata(&item.path).is_err() {
            1
        } else {
            0
        };
        post_path_force(&item.path, event);
    }

    let mut state = lock_state();
    if state.poster != 0 {
        let Some(api) = poster_api() else {
            return;
        };
        let poster = state.poster as *mut Sr3Poster;
        let mut error = [0 as c_char; ERROR_CAPACITY];
        shim_debug("flushing poster");
        // SAFETY: the poster handle is live and remains protected by the state mutex.
        let flush = unsafe { (api.flush)(poster, error.as_mut_ptr(), error.len()) };
        if flush != 0 {
            eprintln!("sr4p-shim: final flush failed: {}", error_string(&error));
        }
        shim_debug("closing poster");
        // SAFETY: this is the unique owner of the handle and it is closed exactly once.
        unsafe { (api.close)(poster) };
        shim_debug("poster closed");
        state.poster = 0;
    }
}

fn is_parent_file(path: &Path) -> bool {
    let state = lock_state();
    state.skip_parent_open_files && state.parent_files.contains(path)
}

extern "C" fn shim_exit_cleanup() {
    let _ = std::panic::catch_unwind(exit_cleanup);
}

type ExitFn = unsafe extern "C" fn(c_int) -> !;
real_fn!(real_exit, EXIT_SLOT, ExitFn, "exit");

/// Interposes process termination to flush deferred shim posts.
///
/// # Safety
/// `status` is passed to libc `exit`.
#[no_mangle]
pub unsafe extern "C" fn exit(status: c_int) -> ! {
    if !BypassGuard::active() {
        exit_cleanup();
    }
    // SAFETY: libc exit does not return and runs the process's atexit handlers.
    unsafe { real_exit()(status) }
}

real_fn!(real_exit_group, EXIT_GROUP_SLOT, ExitFn, "exit_group");

/// Interposes Linux `exit_group` to flush deferred shim posts.
///
/// # Safety
/// `status` is passed to libc `exit_group`.
#[no_mangle]
pub unsafe extern "C" fn exit_group(status: c_int) -> ! {
    if !BypassGuard::active() {
        exit_cleanup();
    }
    // SAFETY: glibc exports exit_group on supported Linux targets.
    unsafe { real_exit_group()(status) }
}

#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
#[unsafe(naked)]
/// Interposes the variadic libc `syscall` entry point.
///
/// # Safety
/// The variadic arguments must match the Linux syscall selected by `_number`.
#[no_mangle]
pub unsafe extern "C" fn syscall(_number: c_long, _: ...) -> c_long {
    // SAFETY: this naked C-variadic entry point immediately tail-jumps to the
    // assembly implementation, preserving the caller's full register/stack ABI.
    #[cfg(target_arch = "x86_64")]
    core::arch::naked_asm!("jmp sr4p_syscall_entry");
    #[cfg(target_arch = "aarch64")]
    core::arch::naked_asm!("b sr4p_syscall_entry");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
core::arch::global_asm!(
    r#"
    .text
    .globl sr4p_syscall_entry
    .type sr4p_syscall_entry,@function
sr4p_syscall_entry:
    cmpq ${sys_renameat2}, %rdi
    je .Lshim_renameat2
    cmpq ${sys_renameat}, %rdi
    je .Lshim_renameat
    cmpq ${sys_rename}, %rdi
    je .Lshim_rename
    cmpq ${sys_close}, %rdi
    je .Lshim_close
    cmpq ${sys_dup2}, %rdi
    je .Lshim_dup2
    cmpq ${sys_dup3}, %rdi
    je .Lshim_dup3
    cmpq ${sys_link}, %rdi
    je .Lshim_link
    cmpq ${sys_linkat}, %rdi
    je .Lshim_linkat
    cmpq ${sys_mkdir}, %rdi
    je .Lshim_mkdir
    cmpq ${sys_mkdirat}, %rdi
    je .Lshim_mkdirat
    cmpq ${sys_rmdir}, %rdi
    je .Lshim_rmdir
    cmpq ${sys_symlink}, %rdi
    je .Lshim_symlink
    cmpq ${sys_symlinkat}, %rdi
    je .Lshim_symlinkat
    cmpq ${sys_truncate}, %rdi
    je .Lshim_truncate
    cmpq ${sys_unlink}, %rdi
    je .Lshim_unlink
    cmpq ${sys_unlinkat}, %rdi
    je .Lshim_unlinkat

    # Generic Linux syscall pass-through (same errno convention as libc syscall()).
    movq %rdi, %rax
    movq %r8, %r10
    movq %r9, %r8
    movq 8(%rsp), %r9
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    syscall
    cmpq $-4095, %rax
    jae .Lshim_syscall_error
    ret
.Lshim_syscall_error:
    negq %rax
    subq $8, %rsp
    movq %rax, (%rsp)
    call __errno_location@PLT
    movl (%rsp), %ecx
    movl %ecx, (%rax)
    addq $8, %rsp
    movq $-1, %rax
    ret

.Lshim_close:
    movq %rsi, %rdi
    jmp sr4p_shim_syscall_close@PLT
.Lshim_rename:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_rename@PLT
.Lshim_renameat:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    movq %r8, %rcx
    jmp sr4p_shim_syscall_renameat@PLT
.Lshim_renameat2:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    movq %r8, %rcx
    movq %r9, %r8
    jmp sr4p_shim_syscall_renameat2@PLT
.Lshim_dup2:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_dup2@PLT
.Lshim_dup3:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    jmp sr4p_shim_syscall_dup3@PLT
.Lshim_link:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_link@PLT
.Lshim_linkat:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    movq %r8, %rcx
    movq %r9, %r8
    jmp sr4p_shim_syscall_linkat@PLT
.Lshim_mkdir:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_mkdir@PLT
.Lshim_mkdirat:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    jmp sr4p_shim_syscall_mkdirat@PLT
.Lshim_rmdir:
    movq %rsi, %rdi
    jmp sr4p_shim_syscall_rmdir@PLT
.Lshim_symlink:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_symlink@PLT
.Lshim_symlinkat:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    jmp sr4p_shim_syscall_symlinkat@PLT
.Lshim_truncate:
    movq %rsi, %rdi
    movq %rdx, %rsi
    jmp sr4p_shim_syscall_truncate@PLT
.Lshim_unlink:
    movq %rsi, %rdi
    jmp sr4p_shim_syscall_unlink@PLT
.Lshim_unlinkat:
    movq %rsi, %rdi
    movq %rdx, %rsi
    movq %rcx, %rdx
    jmp sr4p_shim_syscall_unlinkat@PLT
    .size sr4p_syscall_entry, .-sr4p_syscall_entry
    "#,
    sys_renameat2 = const libc::SYS_renameat2,
    sys_renameat = const libc::SYS_renameat,
    sys_rename = const libc::SYS_rename,
    sys_close = const libc::SYS_close,
    sys_dup2 = const libc::SYS_dup2,
    sys_dup3 = const libc::SYS_dup3,
    sys_link = const libc::SYS_link,
    sys_linkat = const libc::SYS_linkat,
    sys_mkdir = const libc::SYS_mkdir,
    sys_mkdirat = const libc::SYS_mkdirat,
    sys_rmdir = const libc::SYS_rmdir,
    sys_symlink = const libc::SYS_symlink,
    sys_symlinkat = const libc::SYS_symlinkat,
    sys_truncate = const libc::SYS_truncate,
    sys_unlink = const libc::SYS_unlink,
    sys_unlinkat = const libc::SYS_unlinkat,
    options(att_syntax),
);

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
core::arch::global_asm!(
    r#"
    .text
    .global sr4p_syscall_entry
    .type sr4p_syscall_entry,%function
sr4p_syscall_entry:
    # AArch64 lacks the legacy path syscalls; their libc symbols are still interposed.
    cmp x0, #{sys_renameat2}
    b.eq .Lshim_a64_renameat2
    cmp x0, #{sys_renameat}
    b.eq .Lshim_a64_renameat
    cmp x0, #{sys_close}
    b.eq .Lshim_a64_close
    cmp x0, #{sys_dup3}
    b.eq .Lshim_a64_dup3
    cmp x0, #{sys_linkat}
    b.eq .Lshim_a64_linkat
    cmp x0, #{sys_mkdirat}
    b.eq .Lshim_a64_mkdirat
    cmp x0, #{sys_symlinkat}
    b.eq .Lshim_a64_symlinkat
    cmp x0, #{sys_truncate}
    b.eq .Lshim_a64_truncate
    cmp x0, #{sys_unlinkat}
    b.eq .Lshim_a64_unlinkat

    mov x8, x0
    mov x0, x1
    mov x1, x2
    mov x2, x3
    mov x3, x4
    mov x4, x5
    mov x5, x6
    svc #0
    cmn x0, #4095
    b.cs .Lshim_a64_syscall_error
    ret
.Lshim_a64_syscall_error:
    neg x9, x0
    sub sp, sp, #16
    str x9, [sp]
    // The helper call overwrites x30, so preserve the caller's return address.
    str x30, [sp, #8]
    bl __errno_location
    ldr w1, [sp]
    str w1, [x0]
    ldr x30, [sp, #8]
    add sp, sp, #16
    mov x0, #-1
    ret

.Lshim_a64_close:
    mov x0, x1
    b sr4p_shim_syscall_close
.Lshim_a64_renameat:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    mov x3, x4
    b sr4p_shim_syscall_renameat
.Lshim_a64_renameat2:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    mov x3, x4
    mov x4, x5
    b sr4p_shim_syscall_renameat2
.Lshim_a64_dup3:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    b sr4p_shim_syscall_dup3
.Lshim_a64_linkat:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    mov x3, x4
    mov x4, x5
    b sr4p_shim_syscall_linkat
.Lshim_a64_mkdirat:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    b sr4p_shim_syscall_mkdirat
.Lshim_a64_symlinkat:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    b sr4p_shim_syscall_symlinkat
.Lshim_a64_truncate:
    mov x0, x1
    mov x1, x2
    b sr4p_shim_syscall_truncate
.Lshim_a64_unlinkat:
    mov x0, x1
    mov x1, x2
    mov x2, x3
    b sr4p_shim_syscall_unlinkat
    .size sr4p_syscall_entry, .-sr4p_syscall_entry
    "#,
    sys_renameat2 = const libc::SYS_renameat2,
    sys_renameat = const libc::SYS_renameat,
    sys_close = const libc::SYS_close,
    sys_dup3 = const libc::SYS_dup3,
    sys_linkat = const libc::SYS_linkat,
    sys_mkdirat = const libc::SYS_mkdirat,
    sys_symlinkat = const libc::SYS_symlinkat,
    sys_truncate = const libc::SYS_truncate,
    sys_unlinkat = const libc::SYS_unlinkat,
);

macro_rules! syscall_entry {
    ($name:ident($($arg:ident: $type:ty),*) => $target:ident) => {
        #[no_mangle]
        unsafe extern "C" fn $name($($arg: $type),*) -> c_long {
            // SAFETY: this helper is reached from the Rust assembly syscall entry
            // with arguments rearranged to the exact libc wrapper signature.
            unsafe { $target($($arg),*) as c_long }
        }
    };
}

syscall_entry!(sr4p_shim_syscall_close(fd: c_int) => close);
syscall_entry!(sr4p_shim_syscall_rename(old: *const c_char, new: *const c_char) => rename);
syscall_entry!(sr4p_shim_syscall_renameat(olddir: c_int, old: *const c_char, newdir: c_int, new: *const c_char) => renameat);
syscall_entry!(sr4p_shim_syscall_renameat2(olddir: c_int, old: *const c_char, newdir: c_int, new: *const c_char, flags: c_uint) => renameat2);
syscall_entry!(sr4p_shim_syscall_dup2(old: c_int, new: c_int) => dup2);
syscall_entry!(sr4p_shim_syscall_dup3(old: c_int, new: c_int, flags: c_int) => dup3);
syscall_entry!(sr4p_shim_syscall_link(old: *const c_char, new: *const c_char) => link);
syscall_entry!(sr4p_shim_syscall_linkat(olddir: c_int, old: *const c_char, newdir: c_int, new: *const c_char, flags: c_int) => linkat);
syscall_entry!(sr4p_shim_syscall_mkdir(path: *const c_char, mode: mode_t) => mkdir);
syscall_entry!(sr4p_shim_syscall_mkdirat(dirfd: c_int, path: *const c_char, mode: mode_t) => mkdirat);
syscall_entry!(sr4p_shim_syscall_rmdir(path: *const c_char) => rmdir);
syscall_entry!(sr4p_shim_syscall_symlink(target: *const c_char, link: *const c_char) => symlink);
syscall_entry!(sr4p_shim_syscall_symlinkat(target: *const c_char, dirfd: c_int, link: *const c_char) => symlinkat);
syscall_entry!(sr4p_shim_syscall_truncate(path: *const c_char, length: off_t) => truncate);
syscall_entry!(sr4p_shim_syscall_unlink(path: *const c_char) => unlink);
syscall_entry!(sr4p_shim_syscall_unlinkat(dirfd: c_int, path: *const c_char, flags: c_int) => unlinkat);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_remove_followed_by_link_keeps_only_final_link_event() {
        let now = Instant::now();
        let path = PathBuf::from("/tmp/destination");
        let mut pending = PendingEvents::default();

        pending.schedule(path.clone(), REMOVE_FILE, now + EVENT_COALESCE_WINDOW);
        pending.schedule(path.clone(), ANNOUNCE, now + EVENT_COALESCE_WINDOW);

        assert_eq!(pending.events.len(), 1);
        assert_eq!(pending.events[0].path, path);
        assert_eq!(pending.events[0].rmflags, ANNOUNCE);
    }

    #[test]
    fn pending_event_is_canceled_when_path_is_recreated_as_a_regular_file() {
        let now = Instant::now();
        let path = PathBuf::from("/tmp/destination");
        let mut pending = PendingEvents::default();
        pending.schedule(path.clone(), REMOVE_FILE, now + EVENT_COALESCE_WINDOW);

        assert!(pending.cancel_path(&path));
        assert!(pending.events.is_empty());
    }

    #[test]
    fn pending_link_is_consumed_only_by_rename_from_its_temp_path() {
        let now = Instant::now();
        let temp_link = PathBuf::from("/tmp/temp-link");
        let mut pending = PendingEvents::default();
        pending.schedule(temp_link.clone(), ANNOUNCE, now + EVENT_COALESCE_WINDOW);

        assert!(!pending.take_link_for_rename(Path::new("/tmp/other")));
        assert!(pending.take_link_for_rename(&temp_link));
        assert!(pending.events.is_empty());
    }

    #[test]
    fn pending_events_expire_and_flush_as_single_operations() {
        let now = Instant::now();
        let mut pending = PendingEvents::default();
        pending.schedule(PathBuf::from("/tmp/old"), REMOVE_FILE, now);
        pending.schedule(PathBuf::from("/tmp/new-link"), ANNOUNCE, now + Duration::from_secs(1));

        let expired = pending.take_expired(now);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].rmflags, REMOVE_FILE);
        assert_eq!(pending.events.len(), 1);
    }

    #[test]
    fn poster_config_accepts_root_relative_group_paths_and_stays_under_sr4p_config() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".config/sr4p");
        let post_dir = root.join("post");
        std::fs::create_dir_all(&post_dir).unwrap();
        let config = post_dir.join("shim.conf");
        std::fs::write(&config, "post_broker amqp://anonymous@localhost/").unwrap();
        let grouped_post_dir = root.join("hpc_mirroring/small/post");
        std::fs::create_dir_all(&grouped_post_dir).unwrap();
        let grouped_config = grouped_post_dir.join("shim.conf");
        std::fs::write(&grouped_config, "post_broker amqp://anonymous@localhost/").unwrap();

        assert_eq!(
            resolve_poster_config_under(&root, OsStr::new("shim.conf")).unwrap(),
            std::fs::canonicalize(config).unwrap()
        );
        assert_eq!(
            resolve_poster_config_under(&root, OsStr::new("hpc_mirroring/small/post/shim.conf")).unwrap(),
            std::fs::canonicalize(grouped_config).unwrap()
        );
        assert!(resolve_poster_config_under(&root, OsStr::new("../shim.conf")).is_err());
        assert!(resolve_poster_config_under(&root, OsStr::new("/etc/shim.conf")).is_err());
        assert!(resolve_poster_config_under(&root, OsStr::new("missing.conf")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn poster_config_rejects_symlinks_escaping_the_config_root() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join(".config/sr4p");
        let post_dir = root.join("post");
        std::fs::create_dir_all(&post_dir).unwrap();
        let outside = temp.path().join("outside.conf");
        std::fs::write(&outside, "not a poster config").unwrap();
        std::os::unix::fs::symlink(&outside, post_dir.join("escape.conf")).unwrap();

        assert!(resolve_poster_config_under(&root, OsStr::new("escape.conf")).is_err());
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn generic_syscall_error_returns_and_sets_errno() {
        // SAFETY: the invalid syscall number takes the generic syscall error
        // path and writes errno through the current thread's errno location.
        unsafe {
            *libc::__errno_location() = 0;
            assert_eq!(syscall(-1), -1);
            assert_eq!(*libc::__errno_location(), libc::ENOSYS);
        }
    }
}
