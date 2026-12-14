//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use eframe::egui;
use sr3rs::ui::{IoBackend, MyApp, NativeBackend, SshBackend};
use clap::Parser;
use std::path::PathBuf;
use sr3rs::config::paths;

use std::sync::Arc;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Local config directory, or ssh://[user@]host[:port][/absolute/path] for remote configs
    #[arg(long = "configDir", alias = "config_dir")]
    config_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> eframe::Result<()> {
    let cli = Cli::parse();
    let config_dir = cli
        .config_dir
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    let icon = load_icon();

    if let Some(config_dir) = &cli.config_dir {
        paths::set_config_dir_override(config_dir.clone());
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
    
    let backend: Arc<dyn IoBackend + Send + Sync> = if let Some(remote_config_dir) =
        config_dir.as_deref().filter(|path| path.starts_with("ssh://"))
    {
        match SshBackend::from_config_dir(remote_config_dir) {
            Ok(backend) => Arc::new(backend),
            Err(error) => {
                eprintln!("Invalid remote configDir: {}", error);
                return Ok(());
            }
        }
    } else {
        Arc::new(NativeBackend)
    };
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
