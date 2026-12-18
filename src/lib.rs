//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

pub use sr3rs_core::block;
#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::broker;
#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::config;
pub use sr3rs_core::filemetadata;
#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::filter;
pub use sr3rs_core::identity;
pub use sr3rs_core::message;

#[cfg(not(target_arch = "wasm32"))]
pub mod flow;

#[cfg(not(target_arch = "wasm32"))]
pub mod transfer;

#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::moth;

pub use sr3rs_core::postformat;
#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::posting;
#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::runtime_state;
pub use sr3rs_ui as ui;
#[cfg(not(target_arch = "wasm32"))]
pub mod utils;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod config_flow_tests;

#[cfg(not(target_arch = "wasm32"))]
pub use sr3rs_core::Config;
pub use sr3rs_core::Message;
