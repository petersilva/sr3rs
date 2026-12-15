//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use clap::Parser;
use eframe::egui;
use sr3rs::config::paths;
use sr3rs::ui::{IoBackend, MyApp, NativeBackend, Sr3Backend, SshBackend};
use std::path::PathBuf;

use std::sync::Arc;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Local config directory, or ssh://[user@]host[:port][/absolute/path] for remote configs
    #[arg(long = "configDir", alias = "config_dir")]
    config_dir: Option<PathBuf>,

    /// Manage Python sr3 configurations instead of sr3rs configurations
    #[arg(long)]
    sr3: bool,
}

#[tokio::main]
async fn main() -> eframe::Result<()> {
    let cli = Cli::parse();
    let config_path = cli
        .config_dir
        .clone()
        .or_else(|| cli.sr3.then(python_sr3_config_dir));
    let config_dir = config_path
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    let icon = load_icon();

    if cli.sr3
        && config_dir
            .as_deref()
            .is_some_and(|path| path.starts_with("ssh://"))
    {
        eprintln!("--sr3 currently supports local Python sr3 configurations only");
        return Ok(());
    }

    if let Some(config_dir) = &config_path {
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

    let backend: Arc<dyn IoBackend + Send + Sync> = if cli.sr3 {
        Arc::new(Sr3Backend::new(paths::get_user_config_dir()))
    } else if let Some(remote_config_dir) = config_dir
        .as_deref()
        .filter(|path| path.starts_with("ssh://"))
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

    let window_title = if cli.sr3 {
        format!(
            "sr3rs UI (Python sr3) - {}",
            paths::get_user_config_dir().display()
        )
    } else if paths::is_config_dir_overridden() {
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

fn python_sr3_config_dir() -> PathBuf {
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .unwrap_or_else(|| PathBuf::from(".config"));
    config_home.join("sr3")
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
