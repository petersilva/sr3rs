//
// Shared, transport and configuration core used by the full application and
// the posting-only library.
//

#[macro_export]
macro_rules! sr4p_log {
    (target: $target:expr, $level:expr, $($arg:tt)+) => {{
        ::log::log!(target: $target, $level, $($arg)+)
    }};
    ($level:expr, $($arg:tt)+) => {{
        struct Helper;
        let full_path = std::any::type_name::<Helper>();
        let target = full_path.strip_suffix("::Helper").unwrap_or(full_path);
        ::log::log!(target: target, $level, $($arg)+)
    }};
}

#[macro_export]
macro_rules! info {
    (target: $target:expr, $($arg:tt)+) => {
        $crate::sr4p_log!(target: $target, ::log::Level::Info, $($arg)+)
    };
    ($($arg:tt)+) => {
        $crate::sr4p_log!(::log::Level::Info, $($arg)+)
    };
}

#[macro_export]
macro_rules! warn {
    (target: $target:expr, $($arg:tt)+) => {
        $crate::sr4p_log!(target: $target, ::log::Level::Warn, $($arg)+)
    };
    ($($arg:tt)+) => {
        $crate::sr4p_log!(::log::Level::Warn, $($arg)+)
    };
}

#[macro_export]
macro_rules! error {
    (target: $target:expr, $($arg:tt)+) => {
        $crate::sr4p_log!(target: $target, ::log::Level::Error, $($arg)+)
    };
    ($($arg:tt)+) => {
        $crate::sr4p_log!(::log::Level::Error, $($arg)+)
    };
}

#[macro_export]
macro_rules! debug {
    (target: $target:expr, $($arg:tt)+) => {
        $crate::sr4p_log!(target: $target, ::log::Level::Debug, $($arg)+)
    };
    ($($arg:tt)+) => {
        $crate::sr4p_log!(::log::Level::Debug, $($arg)+)
    };
}

#[macro_export]
macro_rules! trace {
    (target: $target:expr, $($arg:tt)+) => {
        $crate::sr4p_log!(target: $target, ::log::Level::Trace, $($arg)+)
    };
    ($($arg:tt)+) => {
        $crate::sr4p_log!(::log::Level::Trace, $($arg)+)
    };
}

pub mod block;
#[cfg(not(target_arch = "wasm32"))]
pub mod broker;
#[cfg(not(target_arch = "wasm32"))]
pub mod config;
pub mod filemetadata;
#[cfg(not(target_arch = "wasm32"))]
pub mod filter;
pub mod identity;
pub mod message;
#[cfg(all(not(target_arch = "wasm32"), feature = "moth"))]
pub mod moth;
pub mod postformat;
#[cfg(all(not(target_arch = "wasm32"), feature = "moth"))]
pub mod posting;
#[cfg(not(target_arch = "wasm32"))]
pub mod runtime_state;

#[cfg(not(target_arch = "wasm32"))]
pub use config::Config;
pub use message::Message;
