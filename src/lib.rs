//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

pub use sr4p_core::block;
#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::broker;
#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::config;
pub use sr4p_core::filemetadata;
#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::filter;
pub use sr4p_core::identity;
pub use sr4p_core::message;

#[cfg(not(target_arch = "wasm32"))]
pub mod flow;

#[cfg(not(target_arch = "wasm32"))]
pub mod transfer;

#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::moth;

pub use sr4p_core::postformat;
#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::posting;
#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::runtime_state;
pub use sr4p_ui as ui;
#[cfg(not(target_arch = "wasm32"))]
pub mod utils;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod config_flow_tests;

#[cfg(not(target_arch = "wasm32"))]
pub use sr4p_core::Config;
pub use sr4p_core::Message;
