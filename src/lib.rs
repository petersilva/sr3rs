//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

pub mod block;
#[cfg(not(target_arch = "wasm32"))]
pub mod broker;
#[cfg(not(target_arch = "wasm32"))]
pub mod config;
#[cfg(not(target_arch = "wasm32"))]
pub mod filter;
pub mod message;

#[cfg(not(target_arch = "wasm32"))]
pub mod flow;

#[cfg(not(target_arch = "wasm32"))]
pub mod transfer;

#[cfg(not(target_arch = "wasm32"))]
pub mod moth;

pub mod filemetadata;
pub mod identity;
pub mod postformat;
#[cfg(not(target_arch = "wasm32"))]
pub mod posting;
pub mod ui;
#[cfg(not(target_arch = "wasm32"))]
pub mod utils;

#[cfg(not(target_arch = "wasm32"))]
pub use config::Config;
pub use message::Message;
