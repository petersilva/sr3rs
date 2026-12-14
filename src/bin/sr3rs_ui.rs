//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use eframe::egui;
use sr3rs::ui::{MyApp, NativeBackend, IoBackend};
use clap::Parser;
use std::path::PathBuf;
use sr3rs::config::paths;

use std::sync::Arc;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Override the default configuration directory
    #[arg(long = "configDir", alias = "config_dir")]
    config_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> eframe::Result<()> {
    let cli = Cli::parse();
    
    let icon = load_icon();

    if let Some(config_dir) = cli.config_dir {
        paths::set_config_dir_override(config_dir);
    }

    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1024.0, 768.0])
            .with_icon(icon)
            .with_app_id("sr3rs_ui")
            .with_drag_and_drop(true),
        persist_window: true,
        ..Default::default()
    };
    
    let backend = Arc::new(NativeBackend);
    let config_infos = backend.load_configs().await;
    let positions = backend.load_positions().await;

    let window_title = if paths::is_config_dir_overridden() {
        format!("sr3rs UI - {}", paths::get_user_config_dir().display())
    } else {
        "sr3rs UI".to_string()
    };

    eframe::run_native(
        &window_title,
        native_options,
        Box::new(move |cc| {
            cc.egui_ctx.set_visuals(egui::Visuals::light());
            let mut app = MyApp::new(backend);
            app.build_graph(config_infos, positions);
            Box::new(app)
        }),
    )
}


fn load_icon() -> egui::IconData {
    let image = image::load_from_memory(include_bytes!("../../assets/icon.png"))
        .expect("failed to load icon")
        .into_rgba8();

    let (width, height) = image.dimensions();

    egui::IconData {
        rgba: image.into_raw(),
        width,
        height,
    }
}
